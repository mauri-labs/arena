import { randomHex, recoveryKeys, repairLinks } from "./grid-repair.js";
import { gridReturnSession } from "./grid-return.js";
import { gridJournal } from "./grid-journal.js";
import { gridSurvival } from "./grid-survival.js";
import { duelClock } from "./duel-clock.js";
import { encodeGridTail } from "./grid-tail.js";
// Private grid. A player sequences direct races at 60 Hz. Arena admits seats and
// may replay a returning ticket. Advisory risk signals never drive physics.
import { gridStar } from "./grid-star.js";
import { CASCADE_MESH, cascadeGridMesh } from "./cascade-grid.js";
import { PROTOBUF, WireCodec } from "./match-v1.js";

export const GRID_SCHEMA = {
  Input: { steer: [1, "sint32"], gas: [2, "sint32"], brake: [3, "uint32"], hand: [4, "uint32"] },
  View: { axes: [1, "sint32[]"] },
  Result: {},
};

export const ABSENT_AXES = Object.freeze([0, 0, 0, 640]);

const HIGH_WATER = 16384, MAX_IN = 65536, MAX_OUT = 16384;
const I32_MIN = -2147483648, I32_MAX = 2147483647;

function sameSchema(got) {
  if (!got) return false;
  for (const name of ["Input", "View", "Result"]) {
    const a = GRID_SCHEMA[name], b = got[name];
    if (!b || Object.keys(a).length !== Object.keys(b).length) return false;
    for (const [k, spec] of Object.entries(a))
      if (!b[k] || b[k][0] !== spec[0] || b[k][1] !== spec[1]) return false;
  }
  return Object.keys(got).every((k) => k === "Input" || k === "View" || k === "Result");
}

function axis(v, lo, hi) {
  return Number.isSafeInteger(v) && v >= lo && v <= hi;
}

export function validInput(p) {
  return !!p && typeof p === "object" && axis(p.steer, -1000, 1000) && axis(p.gas, -1000, 1000) &&
    axis(p.brake, 0, 1000) && axis(p.hand, 0, 1000) &&
    Object.keys(p).every((k) => k === "steer" || k === "gas" || k === "brake" || k === "hand");
}

function copyInput(p) {
  return { steer: p.steer, gas: p.gas, brake: p.brake, hand: p.hand };
}

function sameInput(a, b) {
  return a && b && a.steer === b.steer && a.gas === b.gas && a.brake === b.brake && a.hand === b.hand;
}

function bytesOf(data) {
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (data instanceof Uint8Array) return data;
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  return null;
}

function cleanUrl(wsUrl) {
  const url = new URL(wsUrl);
  if (url.username || url.password || url.search || url.hash) throw TypeError("Credentials in URL");
  if (url.protocol === "https:") url.protocol = "wss:";
  else if (url.protocol === "http:") url.protocol = "ws:";
  if (url.protocol !== "ws:" && url.protocol !== "wss:") throw TypeError("Invalid grid URL");
  return url.href;
}

function stunOnlyUrl(url) {
  return typeof url === "string" && /^(stun|stuns):.+/i.test(url);
}

function stunOnlyServers(servers) {
  if (!Array.isArray(servers)) return false;
  for (const server of servers) {
    if (!server || typeof server !== "object" || Array.isArray(server)) return false;
    if (server.username != null || server.credential != null) return false;
    const urls = server.urls;
    if (typeof urls === "string") {
      if (!stunOnlyUrl(urls)) return false;
    } else if (Array.isArray(urls) && urls.length) {
      for (const url of urls) if (!stunOnlyUrl(url)) return false;
    } else return false;
  }
  return true;
}

function validCount(n) {
  return Number.isSafeInteger(n) && n >= 3 && n <= 8;
}

function validSeat(n, count) {
  return Number.isSafeInteger(n) && n >= 0 && n < count;
}

function validAxes(axes, count) {
  if (!Array.isArray(axes) || axes.length !== 4 * count) return false;
  for (let i = 0; i < axes.length; i++) {
    const v = axes[i];
    if (!axis(v,i%4<2?-1000:0,1000)) return false;
  }
  return true;
}

export function pairOwner(i, j, tick, count) {
  if (i > j) [i, j] = [j, i];
  return (i + j + Math.floor(tick / 120)) % count;
}

function ownedPair(seat, other, tick, count) {
  if (!validSeat(other, count)) return null;
  let found = null;
  for (let i = 0; i < count; i++) {
    for (let j = i + 1; j < count; j++) {
      if (pairOwner(i, j, tick, count) !== seat) continue;
      if (i !== other && j !== other) continue;
      if (found) return null;
      found = [i, j];
    }
  }
  return found;
}

const RISK = /^risk:([0-9]+):([0-9]+)$/;

function parseRisk(signal) {
  const match = typeof signal === "string" ? RISK.exec(signal) : null;
  if (!match) return null;
  const other = Number(match[1]), ms = Number(match[2]);
  if (String(other) !== match[1] || String(ms) !== match[2]) return null;
  if (!Number.isSafeInteger(other) || !Number.isSafeInteger(ms) || ms < 0) return null;
  return { other, ms };
}

function validRiskMs(ms) {
  return Number.isSafeInteger(ms) && ms >= 0;
}

export function connectGrid({
  wsUrl, ticket, matchId, release, count, onSeat, onStep, onRisk, onClose,
  standalone=false, measureCost, cursor=0, direct=false, iceServers=[], relayOnly=false, onRoute, onDesync, onHost, onAutonomous, scheduler, recovery, allowBranches=false,
  socketFactory,
} = {}) {
  if (typeof matchId !== "string" || !matchId || typeof release !== "string" || !release ||
      typeof ticket !== "string" || !ticket || !validCount(count))
    throw TypeError("Invalid grid admission");
  if (socketFactory != null && typeof socketFactory !== "function")
    throw TypeError("Invalid socket factory");
  if (standalone && (cursor || recovery || !direct || relayOnly || !stunOnlyServers(iceServers)))
    throw TypeError("Standalone links require a fresh, direct grid");
  const href = cleanUrl(wsUrl);
  let sample, sampleTimeout, cost, measuring=false;
  function finishSample(value) {
    if (!measuring || ended) return;
    measuring=false;
    clearTimeout(sampleTimeout);
    if (Number.isSafeInteger(value) && value>0 && value<=10000) cost=value;
    maybeReady();
  }
  const codec = new WireCodec();
  let socket, deadline, ended = false, loaded = false, sentReady = false, bound = false;
  let seat, frontier = 0, tick = 0, seq = 0, nextSeq = 1, applied = 0, acked = 0;
  let local, sentLocal, replaying = false, riskTick = 0;
  const sentRisk = new Set();
  if (!Number.isSafeInteger(cursor) || cursor<0 || cursor>108000) throw TypeError("Invalid cursor");
  let consent = direct === true && typeof globalThis.RTCPeerConnection==="function";
  let star, linked=false, usePeer=false, frozen=false, generation=0, owner, mask, batchAt;
  let cascadeMesh, cascadeCapable=false, cascadeAttempted=false, cascadeSealed=false;
  const bootstrapInputs=new Map();
  let held=[], remoteSeq=[], inputSeq=0, lastNotification;
  const history=new Map(), digests=new Map(), early=[];
  let survival, autonomous=false, disconnected=false;
  const enabled=consent && typeof recovery?.sources==="function" && !!globalThis.crypto?.subtle;
  const saved=enabled && recoveryKeys(recovery.saved,count);
  const keys=saved ? saved.keys : Array(count).fill("");
  const journal=enabled ? (recovery.journal ?? gridJournal(count)) : undefined;
  let repair, returning, expiry, joinDeadline;
  const recoveryId=matchId+"/return";
  function validRecovery() {
    return enabled && consent && recovery.until>Date.now() && !ended;
  }
  function save() {
    if (validRecovery()) recovery.save?.(seat+":"+keys.join(","));
  }
  function sendEdge(i,bytes,latest=false) {
    if (repair?.ready(i)) return repair.send(i,bytes,latest);
    return star?.send(i,bytes,latest);
  }
  function missing(from) {
    repair?.drop(from);
    star?.drop(from);
    returning?.drop(from);
  }
  function startRecovery() {
    if (!validRecovery() || repair || !keys.some(Boolean)) return;
    expiry=setTimeout(()=>{
      repair?.stopDiscovery();
      recovery.save?.("");
      if (!mask) finish();
    },Math.min(1800000,recovery.until-Date.now()));
    returning=gridReturnSession({
      seat,count,journal,digests,schedule:scheduler?.schedule,cancel:scheduler?.cancel,
      state:()=>({tick,mask,owner,generation,frozen,ready:sentReady}),
      send:(i,signal)=>sendEdge(i,codec.encode({type:"signal",matchId:recoveryId,signal})),
      reset() {
        clock.stop();
        survival?.close();
        survival=undefined;
        if(tick && !recovery.reset?.()) return false;
        tick=seq=applied=acked=frontier=0;
        history.clear();
        digests.clear();
        journal.clear();
        mask=0;
        owner=undefined;
        usePeer=false;
        replaying=true;
        early.length=0;
        return true;
      },
      append(axes) {
        applyState({tick:tick+1,seq:tick+1,view:{axes}});
        return !ended;
      },
      commit(next,host,gen) {
        clearTimeout(joinDeadline);
        mask=next;
        owner=host;
        generation=gen;
        linked=true;
        replaying=false;
        activate({seat:host,seq:gen,tick});
      },
      failed:abort
    });
    repair=repairLinks({room:matchId,release,count,seat,keys,sources:recovery.sources,
      iceServers,relayOnly,has:i=>!!(mask&(1<<i)),onReady:i=>returning.ready(i),
      forward(packet,target) {
        if (packet.length>11500 || !mask) return;
        const bytes=codec.encode({type:"signal",matchId:recoveryId,signal:"via:"+packet});
        for(const i of targets()) if(target===undefined || target===i) sendEdge(i,bytes);
      },
      onDrop(i) {
        returning.drop(i);
        if(mask&(1<<i)) survival?.dropped(i);
      },
      onFrame:peerFrame
    });
    for(const i of targets()) returning.ready(i);
  }
  function coldReturn() {
    if (!saved || !validRecovery() || seat!==undefined || bound || cursor) return false;
    clearTimeout(deadline);
    if(socket) {
      socket.onopen=socket.onmessage=socket.onclose=null;
      try {socket.close();} catch {}
      socket=undefined;
    }
    codec.schema=GRID_SCHEMA;
    bound=true;
    disconnected=autonomous=true;
    mask=0;
    replaying=true;
    seat=saved.seat;
    if (onSeat?.(seat,count,ticket)===false) {finish();return true;}
    onAutonomous?.();
    joinDeadline=setTimeout(()=>{if (!tick) finish();},30000);
    startRecovery();
    maybeReady();
    return true;
  }
  function disconnect() {
    if (ended || disconnected) return;
    if (!survival || !usePeer || !consent) { if(!coldReturn()) finish(); return; }
    disconnected=true;
    survival.disconnected();
  }
  function peerSignal(to,signal) {
    return sendEdge(to,codec.encode({type:"signal",matchId:matchId+"/"+generation,signal}));
  }
  function activateSurvival() {
    survival?.close();
    survival=gridSurvival({
      mask,owner,seat,count,tick:()=>tick,history,digests,offline:autonomous,allowBranches,
      schedule:scheduler?.schedule,cancel:scheduler?.cancel,
      send:peerSignal,
      freeze(){ frozen=true; clock.stop(); },
      notifyLoss(){ if(!disconnected) control("lost:"+generation); },
      detach(){
        autonomous=disconnected=true;
        if(socket) {
          socket.onmessage=socket.onclose=null;
          try {socket.close();} catch {}
          socket=undefined;
        }
        onAutonomous?.();
        startRecovery();
      },
      failed(){ onDesync?.(tick); finish(); },
      isolated:finish,
      advance(survivors,result) {
        for(let i=0;i<count;i++) if((mask&~survivors)&(1<<i)) missing(i);
        while(tick<result.tick && !ended) {
          applyState({tick:tick+1,seq:tick+1,view:{axes:result.rows.get(tick+1)}});
        }
        if(ended) return;
        mask=survivors;
        owner=result.owner;
        generation++;
        activate({seat:owner,seq:generation,tick});
      }
    });
  }
  const clock=duelClock(publish,scheduler);
  const targets=()=>Array.from({length:count},(_,i)=>i).filter(i=>i!==seat && (mask&(1<<i)));
  const control=(signal,n)=>send({type:"signal",signal,...(n===undefined ? {} : {tick:n})});
  function closeEdges() {
    survival?.close();
    survival=undefined;
    const old=star;
    star=undefined;
    const oldCascade=cascadeMesh;
    cascadeMesh=undefined;
    linked=false;
    early.length=0;
    old?.close();
    oldCascade?.close();
  }
  function stopPeer() {
    clock.stop();
    closeEdges();
    usePeer=false;
  }
  function interrupt(reason) {
    if (ended || !generation || frozen) return;
    if (autonomous) return finish();
    frozen=usePeer;
    clock.stop();
    closeEdges();
    if (lastNotification!==generation || reason==="relay") {
      lastNotification=generation;
      control(reason==="relay" ? reason : reason+":"+generation);
    }
  }
  function relay() {
    if (!consent) return;
    if (enabled) recovery.save?.("");
    keys.fill("");
    consent=false;
    if (autonomous) return finish();
    if (!generation || frozen) control("relay");
    else interrupt("relay");
  }
  function tail(first) {
    const rows=[];
    if (tick-first>90) throw Error("Missing checkpoint");
    for (let i=first+1;i<=tick;i++) rows.push(history.get(i));
    return encodeGridTail(rows,count);
  }
  function transmit(targets,packet,latest=false) {
    if (cascadeMesh && usePeer && !frozen) {
      const bytes=codec.encode({...packet,matchId});
      for (const i of targets) if (!cascadeMesh.send(i,bytes,latest)) return false;
      return true;
    }
    if ((!star && !repair) || frozen) return false;
    const bytes=codec.encode({...packet,matchId:matchId+"/"+generation});
    for (const i of targets) if (!sendEdge(i,bytes,latest)) {
      if (!latest) survival ? survival.dropped(i) : interrupt("lost");
      return false;
    }
    return true;
  }
  function publish() {
    if (ended || !usePeer || (!star && !repair && !cascadeMesh) || frozen || seat!==owner) return false;
    if (tick-applied>=90 || tick>=108000) { interrupt("yield"); return false; }
    const row={type:"state",seq:tick+1,tick:tick+1,view:{axes:held.slice()}};
    applyState(row);
    if (ended) return false;
    if (!transmit(targets(),row)) return false;
    if (tick===batchAt+30 && !disconnected) {
      if (!control("batch:"+generation+":"+tail(batchAt),tick)) return false;
      batchAt=tick;
    }
    return true;
  }
  function peerFrame(from,bytes,latest) {
    if (ended || (!star && !repair)) return;
    // Never bind the Arena codec to a schema from an untrusted participant.
    const wire=new WireCodec();
    wire.schema=GRID_SCHEMA;
    let msg;
    try { msg=wire.decode(bytes); } catch { if (mask&(1<<from)) interrupt("lost"); return; }
    if (returning && !latest && validRecovery()) {
      if(msg.matchId===recoveryId && msg.type==="signal") {
        if (msg.signal?.startsWith("via:") && (mask&(1<<from))) {
          repair.viaPeer(msg.signal.slice(4));
        } else returning.receive(from,msg.signal);
        return;
      }
    }
    if (!(mask&(1<<from))) return;
    if (!usePeer) {
      if (early.length>=90) return interrupt("lost");
      early.push([from,bytes,latest]);
      return;
    }
    if (msg.matchId!==matchId+"/"+generation) {
      if (frozen && msg.matchId===matchId+"/"+(generation+1) && !latest && early.length<90)
        early.push([from,bytes,latest]);
      return;
    }
    if (!latest && msg.type==="signal") {
      if (msg.signal?.startsWith("key:")) {
        if (!autonomous && validRecovery() && from<seat && /^key:[a-f0-9]{64}$/.test(msg.signal)) {
          keys[from]=msg.signal.slice(4);
          save();
        }
        return;
      }
      return survival?.receive(from,msg.signal);
    }
    if (frozen || (seat!==owner && from!==owner)) return;
    if (latest) {
      if (msg.type!=="signal" || !parseRisk(msg.signal) || !validSeat(msg.seat,count) ||
          (seat===owner ? msg.seat!==from : from!==owner) ||
          !Number.isSafeInteger(msg.tick) || Math.abs(msg.tick-tick)>90 ||
          !ownedPair(msg.seat,parseRisk(msg.signal).other,msg.tick,count)) return;
      if (seat===owner) transmit(targets().filter(i=>i!==from),msg,true);
      return applyRisk(msg);
    }
    if (seat===owner) {
      if (msg.type!=="input" || msg.seq!==remoteSeq[from]+1 || !validInput(msg.payload)) return interrupt("lost");
      remoteSeq[from]=msg.seq;
      hold(from,msg.payload);
    } else {
      if (from!==owner || msg.type!=="state" || msg.tick!==tick+1 || msg.seq!==msg.tick ||
          !validAxes(msg.view?.axes,count) || tick-applied>=90) return interrupt("lost");
      applyState(msg);
    }
  }
  function hold(index,input) {
    held.splice(4*index,4,input.steer,input.gas,input.brake,input.hand);
  }
  function closeAdmission() {
    const previous=socket;
    socket=undefined;
    if (!previous) return;
    previous.onmessage=previous.onclose=null;
    try { previous.close(); } catch {}
  }
  function cascadeSignal(message) {
    const signal=message.signal.slice(CASCADE_MESH.length);
    if (cascadeAttempted && !cascadeCapable) return;
    if (!standalone || !sentReady || !cascadeCapable) return abort();
    if (signal==="input" && seat===0) {
      const {seat:from,seq,view}=message;
      const [steer,gas,brake,hand]=view?.axes ?? [];
      const input={steer,gas,brake,hand};
      if (!validSeat(from,count) || from===0 || !validInput(input) || !Number.isSafeInteger(seq) || seq<1)
        return abort();
      if (!usePeer) bootstrapInputs.set(from,{seq,input});
      else if (generation===1 && seq>remoteSeq[from]) {
        remoteSeq[from]=seq;
        hold(from,input);
      }
      return;
    }
    if (signal==="abort") {
      cascadeMesh?.signal(signal,message.seat);
      cascadeMesh=undefined;
      cascadeCapable=false;
      return flushInput();
    }
    if (signal!=="start:lan" && signal!=="start:wan") return cascadeMesh?.signal(signal,message.seat);
    if (cascadeAttempted || usePeer || tick || !consent) return abort();
    cascadeAttempted=true;
    const mesh=cascadeGridMesh({seat,count,iceServers:signal==="start:lan" ? [] : iceServers,
      now:scheduler?.now,schedule:scheduler?.schedule,cancel:scheduler?.cancel,
      bootstrap: text=>control(text),
      encode: packet=>codec.encode(packet),
      decode(bytes) {
        const wire=new WireCodec();
        wire.schema=GRID_SCHEMA;
        return wire.decode(bytes);
      },
      snapshot:()=>({tick,history,digests}),
      freeze() { frozen=true; clock.stop(); },
      activate(next) {
        if (next.tick<tick) return abort();
        while(tick<next.tick && !ended) {
          applyState({tick:tick+1,seq:tick+1,view:{axes:next.rows.get(tick+1)}});
        }
        if (ended) return;
        if (!autonomous) {
          if (seat===0 && !control(CASCADE_MESH+"committing")) return abort();
          autonomous=disconnected=true;
          onAutonomous?.();
        }
        generation=next.generation;
        owner=next.owner;
        mask=next.members;
        usePeer=true;
        frozen=false;
        inputSeq=0;
        remoteSeq=Array(count).fill(0);
        held=history.get(tick)?.slice() ?? Array(4*count).fill(0);
        if (seat===0 && generation===1) {
          for (const [from,{seq,input}] of bootstrapInputs) {
            remoteSeq[from]=seq;
            hold(from,input);
          }
        }
        bootstrapInputs.clear();
        sentLocal=undefined;
        onHost?.({seat:owner,generation,tick});
        onRoute?.("direct");
        flushInput();
        if (seat===0 && generation>1 && !cascadeSealed) closeAdmission();
        if (owner===seat && (generation>1 || cascadeSealed) && !frozen) clock.start();
      },
      sealed() {
        cascadeSealed=true;
        closeAdmission();
        if (seat===owner && !frozen) clock.start();
      },
      frame(from,packet,latest) {
        if (ended || !usePeer || frozen || !(mask&(1<<from)) ||
            (packet.matchId!=null && packet.matchId!==matchId)) return;
        if (latest) {
          const parsed=parseRisk(packet.signal);
          if (packet.type!=="signal" || !parsed || !validSeat(packet.seat,count) ||
              (seat===owner ? packet.seat!==from : from!==owner) ||
              !Number.isSafeInteger(packet.tick) || Math.abs(packet.tick-tick)>90 ||
              !ownedPair(packet.seat,parsed.other,packet.tick,count)) return;
          if (seat===owner) transmit(targets().filter(i=>i!==from),packet,true);
          return applyRisk(packet);
        }
        if (seat===owner && packet.type==="input") {
          if (!Number.isSafeInteger(packet.seq) || packet.seq<1 || !validInput(packet.payload)) return abort();
          if (generation===1 && seat===0) {
            // A native guest's initial inputs can be in flight on the
            // admission edge. Its newer held controls supersede them.
            if (packet.seq<=remoteSeq[from]) return;
          } else if (packet.seq!==remoteSeq[from]+1) return abort();
          remoteSeq[from]=packet.seq;
          hold(from,packet.payload);
        } else if (seat!==owner && from===owner && packet.type==="state") {
          if (tick-applied>=90 || packet.tick>108000) return abort();
          applyState(packet);
        }
      },
      failed(active) {
        if (cascadeMesh!==mesh) return;
        if (active) { onDesync?.(tick); return abort(); }
        cascadeMesh=undefined;
        cascadeCapable=false;
        if (control(CASCADE_MESH+"abort")) flushInput();
      },
    });
    cascadeMesh=mesh;
    mesh.start();
  }
  function startStar(message,activeMask) {
    if (!consent || star || !sentReady || !validSeat(message.seat,count) ||
        !Number.isSafeInteger(message.seq) || message.seq<=generation) return abort();
    owner=message.seat;
    generation=message.seq;
    mask=activeMask;
    const id=generation;
    const current=gridStar({seat,count,owner,activeMask,iceServers,relayOnly,mesh:true,
      onDrop(from) {
        if(star!==current) return;
        if(survival) survival.dropped(from);
        else interrupt("lost");
      },
      sendSignal:(to,text)=>text==="rtc:ice:" || control("edge:"+id+":"+to+":"+text),
      onOpen() { if (star===current) { linked=true; control("linked:"+id); } },
      onClose() { if (star===current) interrupt("lost"); },
      onFrame:peerFrame
    });
    star=current;
    current.start();
  }
  function activate(message) {
    if (message.seq!==generation || message.seat!==owner || message.tick!==tick) return abort();
    if ((!star && !repair) || !linked) return interrupt("lost");
    // Every edge is open and the bootstrap host has committed the roster.
    // Drop the admission socket before the first step. No authority remains
    // on the TLS listener and no later host needs the original address.
    if (standalone && !autonomous) {
      autonomous=disconnected=true;
      closeAdmission();
      onAutonomous?.();
    }
    usePeer=true;
    frozen=false;
    batchAt=tick;
    inputSeq=0;
    remoteSeq=Array(count).fill(0);
    held=history.get(tick)?.slice() ?? Array(4*count).fill(0);
    for(let i=0;i<count;i++) if (!(mask&(1<<i))) held.splice(i*4,4,...ABSENT_AXES);
    sentLocal=undefined;
    activateSurvival();
    if (!autonomous && validRecovery()) {
      for(const i of targets()) if (seat<i) {
        keys[i]=randomHex(32);
        peerSignal(i,"key:"+keys[i]);
      }
      if(keys.some(Boolean)) save();
    }
    returning?.changed();
    repair?.announce();
    onHost?.({seat:owner,generation,tick});
    onRoute?.("direct");
    flushInput();
    for (const args of early.splice(0)) peerFrame(...args);
    if (seat===owner && !frozen) clock.start();
  }

  function finish() {
    if (ended) return;
    ended = true;
    clearTimeout(sampleTimeout);
    clearTimeout(expiry);
    clearTimeout(joinDeadline);
    returning?.close();
    repair?.close();
    stopPeer();
    if (deadline !== undefined) clearTimeout(deadline);
    deadline = undefined;
    const ws = socket;
    socket = undefined;
    if (ws) {
      ws.onopen = ws.onmessage = ws.onclose = null;
      if (ws.readyState < 2) try { ws.close(); } catch {}
    }
    try { onClose?.(); } catch {}
  }

  function abort() { finish(); }

  function send(message) {
    if (ended) return false;
    if (disconnected) return true;
    if (!socket || socket.readyState !== 1) {disconnect(); return disconnected;}
    if (socket.bufferedAmount > HIGH_WATER) {disconnect(); return disconnected;}
    let bytes;
    try { bytes = codec.encode(message); } catch { return abort(), false; }
    if (!bytes.length || bytes.length > MAX_OUT || socket.bufferedAmount + bytes.length > HIGH_WATER)
      return abort(), false;
    try { socket.send(bytes); } catch { disconnect(); return disconnected; }
    return true;
  }

  function live() {
    return sentReady && seat !== undefined && !replaying && tick >= frontier;
  }

  function flushInput() {
    if (ended || (autonomous && !mask) || !live() || !local || sameInput(local, sentLocal)) return;
    if (frozen) return;
    if (usePeer) {
      if (seat===owner) hold(seat,local);
      else if (!transmit([owner],{type:"input",seq:++inputSeq,payload:local})) return;
      sentLocal=copyInput(local);
      return;
    }
    // A cascade can cut over to a different reliable stream before tick one.
    // Keep controls local until the commit or the first bootstrap state.
    if (cascadeCapable && !tick) return;
    const packet = { type: "input", seq: nextSeq, payload: local };
    if (!send(packet)) return;
    sentLocal = copyInput(local);
    nextSeq++;
  }

  function maybeReady() {
    if (ended || measuring || sentReady || !loaded || seat === undefined || !bound) return;
    if (autonomous) {
      sentReady=true;
      returning?.choose();
      return;
    }
    if (!socket || socket.readyState !== 1) return;
    sentReady = send(cursor ? {type:"signal",signal:consent?"resume-peer":"resume",tick:cursor} :
      {type:"signal",signal:consent ? "peer":"ready",...(cost ? {seq:cost} : {}),
        ...(cascadeCapable && consent ? {tick:2} : {})});
    if (sentReady) flushInput();
  }

  function catchUp() {
    if (replaying && !(autonomous && !mask) && applied >= frontier) {
      replaying = false;
      flushInput();
    }
  }

  function applySeat(message) {
    if (seat !== undefined || !validSeat(message.seat, count) || message.tick !== count ||
        !Number.isSafeInteger(message.seq) || message.seq < 0)
      return abort();
    seat = message.seat;
    frontier = message.seq;
    if (cursor>frontier+90) return abort();
    tick=seq=applied=cursor;
    acked=cursor-cursor%30;
    replaying = frontier > cursor;
    if (deadline !== undefined) clearTimeout(deadline);
    deadline = undefined;
    try {
      if (onSeat?.(seat, count, message.signal.slice(5)) === false) return abort();
    } catch { return abort(); }
    maybeReady();
  }

  function applyState(message) {
    if (seat === undefined || !sentReady) return abort();
    if (!Number.isSafeInteger(message.seq) || !Number.isSafeInteger(message.tick) ||
        message.seq !== seq + 1 || message.tick !== tick + 1 || message.seq !== message.tick)
      return abort();
    const axes = message.view?.axes;
    if (!validAxes(axes, count)) return abort();
    if (journal && message.tick>journal.last && !journal.append(message.tick,axes)) return abort();
    seq = message.seq;
    tick = message.tick;
    history.set(tick,axes.slice());
    if (!frozen && tick%30===0) survival?.progress();
    history.delete(tick-96);
    const step = { tick, axes: axes.slice() };
    let ok;
    try { ok = onStep?.(step); } catch { return abort(); }
    if (ok === false) return abort();
    catchUp();
  }

  function applyRisk(message) {
    const parsed = parseRisk(message.signal);
    if (!parsed || seat === undefined) return abort();
    const { other, ms } = parsed;
    const pair = ownedPair(message.seat, other, message.tick, count);
    if (!validSeat(message.seat, count) ||
        !Number.isSafeInteger(message.tick) || message.tick < 6 || message.tick % 6 ||
        !pair || ms>10000) return abort();
    // Hints can race the direct data channel or refer to another pair.
    if (message.tick > tick+6 || tick-message.tick>90 || replaying ||
        (seat !== pair[0] && seat !== pair[1])) return;
    try { onRisk?.({ seat: message.seat, otherSeat: other, ms, tick: message.tick }); }
    catch { abort(); }
  }

  function onMessage(event) {
    if (ended) return;
    const raw = bytesOf(event.data);
    if (!raw || !raw.length || raw.length > MAX_IN) return abort();
    let message;
    try { message = codec.decode(raw); } catch { return abort(); }
    if (autonomous && !(cascadeMesh && seat===0 && generation===1 &&
        message.type==="signal" && message.signal===CASCADE_MESH+"input")) return;
    if (!bound) {
      if (message.type !== "schema" || message.matchId !== matchId || message.release !== release ||
          !sameSchema(message.wireSchema)) return abort();
      bound = true;
      maybeReady();
      return;
    }
    if (message.matchId != null && message.matchId !== matchId) return abort();
    if (message.type === "signal") {
      if (standalone && message.signal==="seat") {
        cascadeCapable=message.seq===1 && consent;
        if (typeof measureCost==="function" && consent && seat===undefined) {
          measuring=true;
          sample=performance.now();
          sampleTimeout=setTimeout(finishSample,1400);
          if (!control("sample")) return;
        }
        return applySeat({...message,seq:0});
      }
      if (message.signal?.startsWith(CASCADE_MESH)) return cascadeSignal(message);
      if (standalone && message.signal==="sample") {
        if (measuring && sample!==undefined) {
          const rtt=performance.now()-sample;
          sample=undefined;
          Promise.resolve().then(()=>measureCost(rtt)).then(finishSample,()=>finishSample());
        }
        return;
      }
      if (!standalone && /^seat:[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(message.signal)) return applySeat(message);
      if (message.signal?.startsWith("star:")) return startStar(message,Number(message.signal.slice(5)));
      if (message.signal==="freeze") {
        if (message.seq!==generation || !Number.isSafeInteger(message.tick)) return abort();
        frozen=true;
        if (survival && allowBranches) for (const i of targets()) peerSignal(i,"fenced");
        stopPeer();
        try {control("tail:"+generation+":"+tail(message.tick),tick);} catch {abort();}
        return;
      }
      if (message.signal === "desync") {
        onDesync?.(message.tick);
        return abort();
      }
      if (message.signal === "relay") {
        cascadeCapable=false;
        if (enabled) recovery.save?.("");
        keys.fill("");
        stopPeer();
        frozen=false;
        sentLocal=undefined;
        onRoute?.("relay");
        flushInput();
        return;
      }
      if (message.signal === "direct") return activate(message);
      if (message.signal?.startsWith("edge:")) {
        const m=/^edge:([0-9]+):([0-7]):(rtc:.+)$/s.exec(message.signal);
        if (!m) return abort();
        if (Number(m[1])===generation) star?.receive(Number(m[2]),m[3]);
        return;
      }
      if (typeof message.signal === "string" && message.signal.startsWith("risk:"))
        return applyRisk(message);
      return abort();
    }
    if (message.type === "state") {
      if (usePeer || frozen) return abort();
      if (cascadeCapable) {
        cascadeCapable=false;
        cascadeMesh?.close();
        cascadeMesh=undefined;
        applyState(message);
        return flushInput();
      }
      return applyState(message);
    }
    abort();
  }

  try {
    socket = typeof socketFactory === "function"
      ? socketFactory(href, [PROTOBUF])
      : new WebSocket(href, [PROTOBUF]);
    if (!socket) throw TypeError("Invalid socket");
  } catch {
    if(!coldReturn()) finish();
    return api();
  }
  deadline = setTimeout(()=>{if(!coldReturn()) abort();}, saved ? 4000 : 10000);
  socket.binaryType = "arraybuffer";
  socket.onopen = () => {
    if (ended || socket.protocol !== PROTOBUF) return abort();
    if (!send({ type: "auth", ticket, protocol: 1 })) return;
    maybeReady();
  };
  socket.onmessage = onMessage;
  socket.onclose = disconnect;
  if (socket.readyState === 1) socket.onopen();
  else if (socket.readyState >= 2) disconnect();

  function api() {
    return {
      relay,
      yieldHost() {
        if (!usePeer || frozen || autonomous || owner!==seat) return false;
        interrupt("yield");
        return true;
      },
      digest(tickNumber,hash) {
        if (!ended && tickNumber>0 && tickNumber<=tick && tickNumber%30===0 && (hash|0)===hash) {
          digests.set(tickNumber,hash);
          returning?.played(applied);
          if(digests.size>5) digests.delete(digests.keys().next().value);
          return send({type:"signal",signal:"digest:"+hash,tick:tickNumber});
        }
        return false;
      },
      input(payload) {
        if (ended || !validInput(payload)) {
          if (!ended && payload != null) abort();
          return false;
        }
        local = copyInput(payload);
        if (replaying || !live()) return true;
        flushInput();
        return !ended;
      },
      ready() {
        if (ended) return;
        loaded = true;
        maybeReady();
      },
      played(n) {
        if (ended || !Number.isSafeInteger(n) || n <= applied || n > tick) return false;
        applied = n;
        returning?.played(n);
        catchUp();
        while (acked + 30 <= applied) {
          const next = acked + 30;
          if (usePeer && !frozen) {
            for(const i of targets()) if (!cascadeMesh && (allowBranches || i===owner) && !peerSignal(i,"seen"))
              survival?.dropped(i);
          }
          if (!send({ type: "signal", signal: "ack", tick: next })) return false;
          acked = next;
        }
        return !ended;
      },
      risk(otherSeat, ms, n) {
        if (ended || !live() || !Number.isSafeInteger(n) || n !== tick || n < 6 || n % 6 ||
            !validRiskMs(ms))
          return false;
        const pair = ownedPair(seat, otherSeat, n, count);
        if (!pair) return false;
        if (riskTick !== n) {
          sentRisk.clear();
          riskTick = n;
        }
        const key = pair[0] + ":" + pair[1];
        if (sentRisk.has(key)) return false;
        const msg={type:"signal",signal:"risk:"+otherSeat+":"+ms,tick:n};
        if (frozen || (usePeer ? !transmit(seat===owner ? targets() : [owner],{...msg,seat},true) : !send(msg))) return false;
        sentRisk.add(key);
        return !ended;
      },
      close() { finish(); },
    };
  }
  return api();
}

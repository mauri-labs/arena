// Only an Arena-authorized DataChannel may bootstrap a pair secret. Neither
// the LAN directory nor the WebSocket directory ever receives a seat grant.
import { discoverPeers } from "./grid-discovery.js";
import { peerEnvelope } from "./peer-envelope.js";
import { gridStar } from "./grid-star.js";

export function randomHex(size) {
  return Array.from(crypto.getRandomValues(new Uint8Array(size)),
    n => n.toString(16).padStart(2,"0")).join("");
}

export function recoveryKeys(saved, count) {
  if (typeof saved !== "string" || saved.length > 530 || !/^[0-7]:/.test(saved)) return;
  const seat = Number(saved[0]), keys = saved.slice(2).split(",");
  if (keys.length === count && keys[seat] === "" && keys.some(Boolean) &&
      keys.every(k => !k || /^[0-9a-f]{64}$/.test(k))) return {seat,keys};
}

// Room-scoped discovery is only used for missing links. Fresh challenges bind
// each SDP exchange to both live processes, even after a cold device restart.
export function repairLinks({room,release,count,seat,keys,sources,iceServers,relayOnly,
  has,onReady,onDrop,onFrame,forward}) {
  let directory, stopped=false, pending=0, incoming=0;
  const edges=new Map(), challenges=new Map();
  let outbound=Promise.resolve(), box;
  function send(to,text) {
    if (stopped || pending>=256) return false;
    pending++;
    outbound=outbound.then(async()=>{
      if (!stopped) {
        const packet=await box.seal(to,text);
        directory?.send(packet);
        forward(packet);
      }
    }).catch(()=>{}).finally(()=>pending--);
    return true;
  }
  function announce() {
    if (!directory || stopped) return;
    for(let i=0;i<count;i++) if(keys[i] && !has(i) && !edges.has(i)) {
      if (!challenges.has(i)) challenges.set(i,randomHex(16));
      send(i,"hello:"+challenges.get(i));
    }
  }
  function drop(i) {
    const edge=edges.get(i);
    edges.delete(i);
    challenges.delete(i);
    edge?.link.close();
  }
  function connect(from,nonce,remote) {
    const entry={nonce,remote,ready:false};
    function lost() {
      if (stopped || edges.get(from)!==entry) return;
      drop(from);
      if (entry.ready) onDrop(from);
    }
    const link=gridStar({count,seat,owner:seat,activeMask:(1<<seat)|(1<<from),
      iceServers,relayOnly,mesh:true,
      sendSignal(to,text) {
        return text==="rtc:ice:" || send(to,"edge:"+remote+":"+nonce+":"+text);
      },
      onOpen() {
        if (stopped || edges.get(from)!==entry) return;
        entry.ready=true;
        onReady(from);
      },
      onDrop:lost,onClose:lost,
      onFrame(i,bytes,latest) {
        if (!stopped && edges.get(i)===entry) onFrame(i,bytes,latest);
      }
    });
    edges.set(from,entry);
    entry.link=link;
    link.start();
  }
  function receive({from,text}) {
    if (stopped || has(from)) return;
    const edge=edges.get(from);
    if (edge?.ready) return;
    const hello=/^hello:([0-9a-f]{32})$/.exec(text);
    if (hello) {
      if (!challenges.has(from)) challenges.set(from,randomHex(16));
      send(from,"answer:"+hello[1]+":"+challenges.get(from));
      return;
    }
    const nonce=challenges.get(from);
    if (!nonce) return;
    const answer=/^answer:([0-9a-f]{32}):([0-9a-f]{32})$/.exec(text);
    if (answer && answer[1]===nonce && !edge) {
      // Starting from either side is sufficient, even if one hello was lost.
      send(from,"confirm:"+answer[2]+":"+nonce);
      connect(from,nonce,answer[2]);
      return;
    }
    const confirm=/^confirm:([0-9a-f]{32}):([0-9a-f]{32})$/.exec(text);
    if (confirm && confirm[1]===nonce && !edge) return connect(from,nonce,confirm[2]);
    if (!edge) return;
    const prefix="edge:"+nonce+":"+edge.remote+":";
    if (text.startsWith(prefix+"rtc:")) edge.link.receive(from,text.slice(prefix.length));
  }
  peerEnvelope({room,release,count,seat,keys}).then(envelope=>{
    if(stopped) return;
    box=envelope;
    directory=discoverPeers({sources:sources(envelope.topic),onAvailable:()=>queueMicrotask(announce),
      onMessage:packet=>route(packet,false)});

  }).catch(()=>{});
  // A member that sees both a directory and a surviving channel can
  // bridge them. Relay only once, never back to another bridge.
  let relayStart=0, relayed=0;
  function route(packet,viaPeer) {
    if (stopped || !directory || incoming>=256) return;
    const m=/^pe1\.([0-7])\.([0-7])\./.exec(packet);
    if(!m || +m[1]===seat) return;
    const target=+m[2];
    if(target!==seat) {
      const now=performance.now();
      if(now-relayStart>1000) {relayed=0;relayStart=now;}
      if(packet.length>11500 || ++relayed>96) return;
      if(viaPeer && !has(target)) directory.send(packet);
      else if(!viaPeer && has(target) && !has(+m[1])) forward(packet,target);
      return;
    }
    incoming++;
    box.open(packet).then(msg=>{if(msg) receive(msg);}).catch(()=>{}).finally(()=>incoming--);
  }
  return {
    viaPeer:packet=>route(packet,true),
    announce,drop,stopDiscovery() {directory?.close(); directory=undefined;},
    ready:i=>!!edges.get(i)?.ready,
    send:(i,bytes,latest)=>edges.get(i)?.link.send(i,bytes,latest)===true,
    close() {
      stopped=true;
      directory?.close();
      directory=undefined;
      for(const i of edges.keys()) drop(i);
    }
  };
}

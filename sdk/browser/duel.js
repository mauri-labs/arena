// Private, unrated duels. Arena admits both seats and fences each generation.
// After the peer barrier, only the elected player publishes ordered steps.
// Local continuation cannot publish results or reconnect to the old authority.
import { InputTimeline } from "./prediction-inputs.js";
import { measureHostCost } from "./host-quality.js";
import { PredictionLead } from "./prediction-lead.js";
import { duelClock } from "./duel-clock.js";
import { PROTOBUF, WireCodec } from "./match-v1.js";

import { duelRoute } from "./duel-route.js";

export const DUEL_SCHEMA = {
  Input: { steer: [1, "sint32"], gas: [2, "sint32"], brake: [3, "uint32"], hand: [4, "uint32"] },
  View: { a: [1, "Input"], b: [2, "Input"] },
  Result: {},
};
const NEUTRAL = Object.freeze({ steer: 0, gas: 0, brake: 0, hand: 0 });
const PERIOD = 1000 / 60, WINDOW = 8, HIGH_WATER = 16384, MAX_IN = 65536, MAX_OUT = 16384;

function sameSchema(got) {
  if (!got) return false;
  for (const name of ["Input", "View", "Result"]) {
    const a = DUEL_SCHEMA[name], b = got[name];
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
  if (url.protocol !== "ws:" && url.protocol !== "wss:") throw TypeError("Invalid duel URL");
  return url.href;
}

export function connectDuel({ wsUrl, matchId, release, ticket, onSeat, onHost, onStep, onClose,
  autoHost = false, direct = false, offlineContinuation = false, iceServers = [], relayOnly = false, onRoute, onDeparted, onWork, onPeerInput, onDesync,
  scheduler, resumeKey, onResumeKey } = {}) {
  if (typeof matchId !== "string" || !matchId || typeof release !== "string" || !release ||
      typeof ticket !== "string" || !ticket) throw TypeError("Invalid duel admission");
  const href = cleanUrl(wsUrl);
  const codec = new WireCodec();
  const now = typeof scheduler?.now === "function" ? scheduler.now : () => performance.now();
  const schedule = typeof scheduler?.schedule === "function" ? scheduler.schedule : setTimeout;
  const cancel = typeof scheduler?.cancel === "function" ? scheduler.cancel : clearTimeout;
  let socket, timer, deadline, complete = false, ended = false, loaded = false, sentReady = false, bound = false;
  let admissionAt, cost, measuring = false;
  let seat, generation = 0, tick = 0, nextSeq = 1, localSet = false;
  let local = copyInput(NEUTRAL), sentLocal, hosting = false, published = 0;
  let epoch = 0, due = 0, slot = 0;
  const held = [copyInput(NEUTRAL), copyInput(NEUTRAL)];
  const cursor = [0, 0];
  let route, departed, confirmed, owner, passing;
  let delegated = false, connected = false, solo = false;
  let timeline, lead, relayTick = 0, taking = false, resampling = false;
  let accepted = [0, 0], lastPair = [NEUTRAL, NEUTRAL], retry;
  const localDigests = new Map(), remoteDigests = new Map();
  let sampledAt = -1;
  const pending = new Map(), beforeBarrier = [];
  const history = new Map(), early = [];
  const directClock = duelClock(localStep, { now, schedule, cancel });
  const allowSolo = offlineContinuation === true && typeof onDeparted === "function";
  let consent = direct === true && typeof globalThis.RTCPeerConnection === "function";
  let resumeOffered = false, resumeSeen = false, pendingResume;

  function startRoute() {
    if (!consent || route || ended || !generation || departed !== undefined) return;
    route = duelRoute({
      matchId, seat, iceServers, relayOnly,
      signal(value) {
        if (ended || !socket || socket.readyState !== 1) return false;
        // Optional ICE bursts cannot consume the gameplay send budget.
        if (value !== "relay" && socket.bufferedAmount > 2048) return false;
        return send({type:"signal",signal:value});
      },
      onRoute(open) {
        connected = open;
        if (ended || solo) return;
        if (open) {
          send({type:"signal",signal:"linked"});
          offerResume();
          flushResume();
        } else {
          pendingResume = undefined;
          if (delegated) {
            directClock.stop();
            expireIn(2500, lost);
          }
        }
      },
      onStep: receivePeer,
      onInput: receiveCommand,
      onDigest(msg) {
        if (delegated && msg.seq === generation && Math.abs(msg.tick-tick) <= 120)
          compareDigest(remoteDigests, localDigests, msg.tick, msg.value);
      },
      onWork(msg) {
        if (msg.tick <= tick + 120 && msg.tick + 120 >= tick) onWork?.(msg);
      },
      onResumeKey: takeResume,
    });
    route.start();
  }
  function directReady() {
    return delegated && connected && !ended && !solo;
  }
  function offerResume() {
    if (resumeOffered || !directReady() || seat !== 1) return;
    if (typeof resumeKey !== "string" || !/^[0-9a-f]{64}$/.test(resumeKey)) return;
    resumeOffered = true;
    route?.send({ type: "resume", key: resumeKey });
  }
  function flushResume() {
    if (pendingResume === undefined || !directReady() || seat !== 0) return;
    const key = pendingResume;
    pendingResume = undefined;
    try { onResumeKey?.(key); } catch {}
  }
  function takeResume(key) {
    if (ended || solo || !connected || seat !== 0 || typeof onResumeKey !== "function") return;
    if (resumeSeen) return route?.close();
    resumeSeen = true;
    if (!delegated) {
      pendingResume = key;
      return;
    }
    try { onResumeKey(key); } catch {}
  }

  // A diagnostic checksum can detect incompatible simulation. It never
  // authorizes a state correction or a score supplied by the peer.
  function compareDigest(ours, theirs, n, value) {
    if (theirs.has(n)) {
      const other = theirs.get(n);
      theirs.delete(n);
      if (other !== value) {
        try { onDesync?.({generation,tick:n}); } finally { finish(); }
      }
      return;
    }
    ours.set(n,value);
    if (ours.size > 8) ours.delete(ours.keys().next().value);
  }
  function resetPrediction() {
    sampledAt = -1;
    localDigests.clear();
    remoteDigests.clear();
    timeline = new InputTimeline({players:2, generation});
    lead = new PredictionLead();
    accepted = [0, 0];
    pending.clear();
    sentLocal = retry = undefined;
    nextSeq = 1;
    for (const msg of beforeBarrier.splice(0)) receiveCommand(msg);
  }
  function receiveCommand(msg) {
    if (!connected || msg.generation < generation) return;
    if (!delegated || (msg.generation === generation + 1 && passing !== undefined)) {
      if (beforeBarrier.length >= 64) return route.close();
      beforeBarrier.push(msg);
      return;
    }
    // A late pre-transfer input belongs to the old writer's suffix only.
    if (owner !== seat || msg.generation !== generation || !timeline.push(msg, tick))
      return route.close();
    if (msg.type === "input") onPeerInput?.({seat:msg.seat,seq:msg.seq});
  }

  // No score, server replay upload or shared writer after this boundary.
  function lost() {
    if (ended || solo) return;
    if (!allowSolo || !generation || !tick || complete) return finish();
    solo = true;
    delegated = connected = consent = false;
    directClock.stop();
    stopTimer();
    stopDeadline();
    pendingResume = undefined;
    route?.close(false);
    detach();
    history.clear();
    early.length = 0;
    const other = 1 - seat;
    try {
      if (departed === undefined && onDeparted({seat:other,tick}) === false) return abort();
      departed = other;
      held[other] = {steer:0,gas:0,brake:1000,hand:0};
      if (owner !== seat) generation++;
      owner = seat;
      hosting = true;
      onHost?.({seat, generation, tick});
      onRoute?.("solo");
      directClock.start();
    } catch { abort(); }
  }
  function deliver(n, a, b, ack) {
    lastPair = [a,b];
    tick = n;
    if (onStep?.({tick, a:copyInput(a), b:copyInput(b), generation, ack,
        lead: ack && !hosting ? lead.steps : 1}) === false) return abort();
    if (delegated) flushInput();
  }
  function remember(step) {
    history.set(step.tick, step);
    history.delete(step.tick - 240);
  }
  function localStep() {
    if (ended || !hosting || (!solo && (!delegated || !connected))) return false;
    try {
      if (solo) {
        const pair = held.slice();
        pair[seat] = local;
        deliver(tick+1, pair[0], pair[1]);
        return;
      }
      const {inputs,ack} = timeline.consume(tick+1);
      const step = {type:"step", seq:generation, tick:tick+1, ack,
        a:inputs[0] ?? lastPair[0], b:inputs[1] ?? lastPair[1]};
      if (!route.send(step)) return false;
      remember(step);
      deliver(step.tick,step.a,step.b,ack);
    } catch { abort(); }
  }
  function checkpoint(signal, n) {
    return send({type:"signal", signal, seq:generation, tick:n});
  }
  function maybeTake() {
    if (owner !== seat && !taking && passing === tick) {
      taking = true;
      checkpoint("take",tick);
    }
  }
  function receivePeer(step) {
    if (ended || solo || !connected) return;
    // The reliable DataChannel can outrun the ordered WS control event.
    if (!delegated || (step.seq === generation + 1 && passing !== undefined)) {
      if (early.length >= 120) return route.close();
      early.push(step);
      return;
    }
    if (step.seat !== owner || step.seq !== generation || step.tick !== tick + 1 ||
        (passing !== undefined && step.tick > passing) ||
        step.ack.some((n,i) => n < accepted[i] || n > accepted[i]+1))
      return route.close();
    const id = step.ack[seat], changed = id !== accepted[seat];
    const command = pending.get(id);
    if (changed && (!command || command.target > step.tick)) return route.close();
    const pair = [step.a,step.b];
    if (!sameInput(changed ? command.payload : lastPair[seat], pair[seat]) ||
        (step.ack[owner] === accepted[owner] && !sameInput(lastPair[owner],pair[owner])))
      return route.close();
    if (changed) {
      pending.delete(id);
      lead.accepted(id,step.tick);
    }
    if (step.ack[owner] !== accepted[owner]) onPeerInput?.({seat:owner,seq:step.ack[owner]});
    accepted = step.ack;
    if (retry && retry.seq > id) route.send({...retry,type:"fast"});
    retry = undefined;
    remember(step);
    deliver(step.tick,step.a,step.b,step.ack);
    if (ended) return;
    expireIn(2000, () => route.close());
    if (tick % 30 === 0) checkpoint("checkpoint", tick);
    maybeTake();
  }
  function startPeer() {
    stopTimer();
    directClock.stop();
    stopDeadline();
    hosting = owner === seat;
    if (!connected) return expireIn(2500, lost);
    if (hosting) {
      expireIn(4000, lost);
      directClock.start();
    }
    else expireIn(2000, () => route.close());
    for (const step of early.splice(0)) receivePeer(step);
  }
  function usePeer(msg) {
    if (!generation || delegated || msg.seq !== generation || msg.tick !== tick) return abort();
    if (!consent && connected) return abort();
    delegated = true;
    resetPrediction();
    published = tick;
    relayTick = tick;
    flushInput();
    if (connected) onRoute?.("direct");
    startPeer();
    offerResume();
    flushResume();
  }
  function replay() {
    // Re-send only the uncheckpointed suffix, in a bounded window.
    while (hosting && published < tick && published - relayTick < WINDOW) {
      const step = history.get(published+1);
      if (!step) return lost();
      if (!send({type:"state",seq:generation,tick:step.tick,view:{a:step.a,b:step.b}})) return;
      published++;
    }
    if (hosting && relayTick === tick && timer === undefined) {
      // A resumed relay starts with an empty input history. Wait for
      // both authenticated samples instead of injecting a release.
      if (resampling && cursor.some(seq => !seq)) return;
      resampling = false;
      epoch = now();
      due = epoch + PERIOD;
      slot = 1;
      armHost();
    }
  }
  function useRelay(msg) {
    consent = false;
    connected = false;
    early.length = 0;
    pendingResume = undefined;
    route?.close(false);
    if (!delegated) return;
    if (msg.seq !== generation || !Number.isSafeInteger(msg.tick) || msg.tick < 0 ||
        msg.tick > tick || tick - msg.tick > 240) return lost();
    directClock.stop();
    delegated = false;
    passing = undefined;
    taking = false;
    confirmed = sentLocal = retry = undefined;
    pending.clear();
    beforeBarrier.length = 0;
    nextSeq = 1;
    cursor.fill(0);
    resampling = owner === seat;
    localSet = true; // also send the initial neutral position if untouched
    published = relayTick = msg.tick;
    hosting = owner === seat;
    expireIn(4000,lost);
    if (hosting && !checkpoint("resume",tick)) return;
    onRoute?.("relay");
    onHost?.({seat:owner,generation,tick});
    flushInput();
    replay();
  }
  function stopTimer() {
    if (timer !== undefined) cancel(timer);
    timer = undefined;
  }
  function stopDeadline() {
    if (deadline !== undefined) cancel(deadline);
    deadline = undefined;
  }
  // A lost final event must also stop a silent guest. Only admission,
  // assignment and committed frames can extend the one-shot deadline.
  function expireIn(ms, action = allowSolo ? lost : finish) {
    stopDeadline();
    deadline = schedule(action, ms);
  }
  function finish() {
    if (ended) return;
    ended = true;
    pendingResume = undefined;
    route?.close(false);
    stopDeadline();
    stopTimer();
    hosting = false;
    directClock.stop();
    detach();
    try { onClose?.(); } catch {}
  }
  function detach() {
    const ws = socket;
    socket = undefined;
    if (ws) {
      ws.onopen = ws.onmessage = ws.onclose = null;
      if (ws.readyState < 2) try { ws.close(); } catch {}
    }
  }
  function abort() { finish(); }
  function send(message) {
    if (ended || !socket || socket.readyState !== 1) return false;
    if (socket.bufferedAmount > HIGH_WATER) return abort(), false;
    let bytes;
    try { bytes = codec.encode(message); } catch { return abort(), false; }
    if (!bytes.length || bytes.length > MAX_OUT || socket.bufferedAmount + bytes.length > HIGH_WATER)
      return abort(), false;
    try { socket.send(bytes); } catch { return abort(), false; }
    return true;
  }
  function flushInput() {
    if (ended || !generation || !localSet || !sentReady || seat === undefined) return;
    if (sameInput(local, sentLocal)) return;
    if (solo) return;
    const packet = {type:"input", seq:nextSeq, payload:local};
    if (delegated) {
      if (!connected) return;
      // Coalesce motion within a single tick, but keep on/off and reversal
      // edges (a ten millisecond tap must survive its release).
      if (sampledAt === tick && sentLocal && Object.keys(local).every(
          key => Math.sign(local[key]) === Math.sign(sentLocal[key]))) return;
      sampledAt = tick;
      packet.generation = generation;
      // The target is the earliest legal slot. Never hold a fresh command
      // on the host just because the visual prediction horizon grew.
      packet.target = tick + 1;
      if (owner === seat) {
        if (!timeline.push({...packet,seat}, tick)) return route.close();
      } else {
        if (pending.size >= 32) return route.close();
        pending.set(packet.seq,packet);
        if (packet.seq > 1) lead.sent(packet.seq,tick);
        route.send({...packet,type:"fast"});
        if (!route.send(packet)) return;
        retry = packet;
      }
    } else if (!send(packet)) return;
    sentLocal = copyInput(local);
    nextSeq++;
  }
  function maybeReady() {
    if (ended || sentReady || !loaded || seat === undefined || !bound) return;
    if (!socket || socket.readyState !== 1) return;
    if (autoHost && !measuring) {
      measuring = true;
      // Measure once during admission, with a deadline. No recurring probes.
      const ready = (value) => {
        if (ended || sentReady || !socket || socket.readyState !== 1) return;
        const msg = {type:"signal",signal:consent ? "ready-direct" : "ready"};
        if (Number.isInteger(value) && value >= 1 && value <= 10000) msg.tick = value;
        sentReady = send(msg);
      };
      measureHostCost(cost).then(ready, () => ready());
    } else if (!autoHost) {
      sentReady = send({ type: "signal", signal: consent ? "ready-direct" : "ready" });
    }
  }
  function ahead() { return published - tick; }
  function armHost() {
    stopTimer();
    if (ended || solo || delegated || !hosting || ahead() >= WINDOW) return;
    timer = schedule(hostTick, Math.max(0, due - now()));
  }
  function skipMissed(t) {
    // Retain a single delayed slot under moderate scheduler jitter.
    // Never burst after a long pause or when the send window is full.
    if (due <= t && t - due < PERIOD && ahead() < WINDOW - 1) {
      due = t + 1;
      return;
    }
    if (due <= t) {
      slot = Math.floor((t - epoch) / PERIOD) + 1;
      due = epoch + slot * PERIOD;
    }
  }
  function hostTick() {
    timer = undefined;
    if (ended || !hosting) return;
    try {
      const t = now();
      if (t < due) return armHost();
      if (ahead() >= WINDOW) return;
      const next = published + 1;
      if (!send({type:"state", seq:generation, tick:next, view:{a:held[0],b:held[1]}})) return;
      published = next;
      slot++;
      due = epoch + slot * PERIOD;
      skipMissed(now());
      armHost();
    } catch { abort(); }
  }
  function applyHost(message) {
    const gen = message.seq, committed = message.tick;
    owner = message.seat;
    if (!Number.isSafeInteger(gen) || gen < 1 || (owner !== 0 && owner !== 1) ||
        !Number.isSafeInteger(committed) || committed < 0 || committed !== tick)
      return abort();
    if (generation === 0) {
      if (gen !== 1 || committed !== 0) return abort();
    } else if (gen !== generation + 1) return abort();
    stopTimer();
    hosting = false;
    published = tick;
    if (delegated && (passing !== tick || !generation || taking !== (owner === seat))) return abort();
    generation = gen;
    if (delegated) resetPrediction();
    passing = undefined;
    taking = false;
    confirmed = undefined;
    expireIn(8000);
    flushInput();
    if (ended) return;
    try { onHost?.({ seat: owner, generation: gen, tick: committed }); } catch { return abort(); }
    if (ended) return;
    if (delegated) {
      relayTick = tick;
      return startPeer();
    }
    if (owner === seat) {
      hosting = true;
      epoch = now();
      slot = 1;
      due = epoch + PERIOD;
      armHost();
    }
  }
  function applyInput(message) {
    const s = message.seat, seq = message.seq, payload = message.payload;
    if ((s !== 0 && s !== 1) || !Number.isSafeInteger(seq) || seq !== cursor[s] + 1 || !validInput(payload))
      return abort();
    if (delegated) return abort();
    cursor[s] = seq;
    held[s] = copyInput(payload);
    if (resampling && relayTick === tick && cursor.every(Boolean)) replay();
  }
  function applyState(message) {
    if (delegated || !generation || message.seq !== generation || message.tick !== relayTick + 1)
      return abort();
    const view = message.view;
    if (!view || !validInput(view.a) || !validInput(view.b)) return abort();
    confirmed = view;
    relayTick = message.tick;
    if (relayTick <= tick) {
      const prior = history.get(relayTick);
      if (!prior || !sameInput(prior.a,view.a) || !sameInput(prior.b,view.b)) return abort();
      return replay();
    }
    tick = message.tick;
    lastPair = [view.a,view.b];
    expireIn(8000);
    const step = { tick, a: copyInput(view.a), b: copyInput(view.b), generation };
    let ok;
    try { ok = onStep?.(step); } catch { return abort(); }
    if (ok === false) return abort();
    if (hosting && timer === undefined) armHost();
  }
  function onMessage(event) {
    if (ended) return;
    const raw = bytesOf(event.data);
    if (!raw || !raw.length || raw.length > MAX_IN) return abort();
    let message;
    try { message = codec.decode(raw); } catch { return abort(); }
    if (!bound) {
      if (message.type !== "schema" || message.matchId !== matchId || message.release !== release ||
          !sameSchema(message.wireSchema)) return abort();
      bound = true;
      maybeReady();
      return;
    }
    if (message.matchId != null && message.matchId !== matchId) return abort();
    if (message.type === "signal") {
      if (message.signal === "seat") {
        if (seat !== undefined || (message.seat !== 0 && message.seat !== 1)) return abort();
        seat = message.seat;
        cost = now() - admissionAt;
        expireIn(600000);
        try { onSeat?.(seat); } catch { return abort(); }
        maybeReady();
        return;
      }
      if (message.signal === "same") {
        if (!confirmed) return abort();
        return applyState({...message,view:confirmed});
      }
      if (message.signal === "direct") return startRoute();
      if (message.signal === "peer") return usePeer(message);
      if (message.signal === "checkpoint") {
        if (!delegated || owner !== seat || message.seq !== generation ||
            !Number.isSafeInteger(message.tick) || message.tick > tick || message.tick <= relayTick) return abort();
        relayTick = message.tick;
        if (hosting && connected) expireIn(4000,lost);
        return;
      }
      if (message.signal === "solo" && generation && message.seat === 1-seat) return lost();
      if (message.signal === "relay") return useRelay(message);
      if (message.signal === "pass") {
        if (!delegated || message.seq !== generation || !Number.isSafeInteger(message.tick) ||
            message.tick < tick || message.tick > tick + 240) return abort();
        passing = message.tick;
        maybeTake();
        return;
      }
      if (typeof message.signal === "string" && message.signal.startsWith("rtc:"))
        return route?.receive(message.signal);
      if (message.signal === "departed") {
        if (!generation || message.tick !== tick || departed !== undefined ||
            message.seat !== 1 - seat) return abort();
        if (allowSolo && tick) return lost();
        departed = message.seat;
        confirmed = undefined;
        consent = false;
        route?.close(false);
        held[departed] = {steer:0,gas:0,brake:1000,hand:0};
        try { if (onDeparted?.({seat:departed,tick}) === false) abort(); }
        catch { abort(); }
        return;
      }
      if (message.signal === "host") {
        if (seat === undefined || !sentReady || message.seat === departed) return abort();
        return applyHost(message);
      }
      return abort();
    }
    if (message.type === "input") {
      if (seat === undefined || !generation) return abort();
      return applyInput(message);
    }
    if (message.type === "state") return applyState(message);
    abort();
  }

  try {
    socket = new WebSocket(href, [PROTOBUF]);
  } catch {
    finish();
    return api();
  }
  expireIn(10000);
  socket.binaryType = "arraybuffer";
  socket.onopen = () => {
    if (ended || socket.protocol !== PROTOBUF) return abort();
    admissionAt = now();
    if (!send({ type: "auth", ticket, protocol: 1 })) return;
    maybeReady();
  };
  socket.onmessage = onMessage;
  socket.onclose = lost;

  function api() {
    return {
      ready() {
        if (ended) return;
        loaded = true;
        maybeReady();
      },
      input(payload) {
        if (complete) return false;
        if (ended || !validInput(payload)) {
          if (!ended && payload != null) abort();
          return false;
        }
        local = copyInput(payload);
        localSet = true;
        if (!sentReady || seat === undefined) return true;
        flushInput();
        return !ended;
      },
      finished() {
        if (ended || complete || !generation) return false;
        // Keep sequencing until the other simulation has drained its queue.
        complete = true;
        if (solo) { directClock.stop(); return true; }
        return send({type: "signal", signal: "finished"});
      },
      relay() {
        if (ended || !consent) return;
        if (!delegated) consent = false;
        if (route) route.close();
        else if (sentReady) send({type:"signal",signal:"relay"});
      },
      digest(n, value) {
        if (!delegated || !connected || !Number.isSafeInteger(n) || n<=0 || n%30 ||
            n>tick || tick-n>120 || !Number.isInteger(value) || (value|0)!==value) return false;
        if (!route.send({type:"digest",seq:generation,tick:n,value})) return false;
        compareDigest(localDigests,remoteDigests,n,value);
        return !ended;
      },
      sendWork({tick, value}) {
        return delegated && connected && route?.send({type:"work",tick,value}) === true;
      },
      // Only the sequencer can supply a returning peer’s controls. The old
      // Arena session stays detached, including during a private replay.
      soloInput(payload) {
        if (!solo || ended || complete || !hosting || departed !== 1-seat || !validInput(payload)) return false;
        held[departed] = copyInput(payload);
        return true;
      },
      yieldHost() {
        if (ended || !hosting || departed !== undefined) return false;
        hosting = false;
        if (delegated) {
          directClock.stop();
          passing = tick;
          expireIn(3000, () => route.close());
          return checkpoint("pass",tick);
        }
        published = tick;
        stopTimer();
        return send({ type: "signal", signal: "yield" });
      },
      close() { finish(); },
    };
  }
  return api();
}

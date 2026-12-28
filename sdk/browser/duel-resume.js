// Private recovery, outside the old Arena generation. The survivor keeps
// sequencing throughout. A new client must replay from the agreed start.
import { pairDuel } from "./duel-pair.js";
import { resumeCodec } from "./duel-resume-codec.js";

const WINDOW = 96, GROUP = 32;
const STOP = {steer:0, gas:0, brake:1000, hand:0};

export function resumeDuel({url, code, direct, journal, generation, hostSeat = 1,
  iceServers, relayOnly, onStep, onAppliedInput, onTransition, onState, pair = pairDuel}) {
  const host = !!journal;
  if (direct !== true || (hostSeat !== 0 && hostSeat !== 1) || (host && (!journal.valid ||
      !journal.length || !Number.isSafeInteger(generation) || generation < 1)))
    throw Error("Unavailable recovery");
  const returnSeat = 1 - hostSeat;
  let peer, closed = false, opened = false, live = false, seq = host ? generation : 0;
  let activated = 0, signalAt = 0;
  let sent = 0, ack = 0, received = 0, inputSeq = 0, timer, latest, pending;
  const queued = [];
  const codec = resumeCodec();
  function expire() {
    clearTimeout(timer);
    timer = setTimeout(close, 4000);
  }
  function close() {
    if (closed) return;
    closed = true;
    clearTimeout(timer);
    queued.length = 0;
    peer?.close();
    if (live && host) {
      onAppliedInput(STOP);
      onTransition(returnSeat, false, journal.length);
    }
    onState("closed");
  }
  function send(msg) {
    try { if (peer.send(codec.encode(msg))) return true; } catch {}
    close();
    return false;
  }
  function pump() {
    if (closed || !host || !opened) return;
    if (!journal.valid) return close();
    while (sent < journal.length && sent - ack < WINDOW) {
      const end = Math.min(sent + GROUP, journal.length, ack + WINDOW);
      const steps = [];
      for (let tick = sent + 1; tick <= end; tick++) steps.push(journal.get(tick));
      if (!send({type:"batch",seq,tick:sent+1,steps})) return;
      sent = end;
      if (signalAt && end >= signalAt) {
        if (!send({type:"ack",seq,tick:signalAt})) return;
        signalAt = 0;
      }
    }
  }
  function input(payload) {
    if (closed || host) return false;
    latest = payload;
    return !live || send({type:"input",seq:++inputSeq,payload});
  }
  function onFrame(bytes) {
    if (closed || !opened) return;
    try {
      const msg = codec.decode(bytes);
      if (host) {
        if (msg.type === "input") {
          if (!live || msg.seq !== ++inputSeq) return close();
          if (queued.length >= GROUP) return close();
          queued.push(msg.payload);
          return;
        }
        if (msg.type !== "ack" || msg.seq !== seq || msg.tick <= ack || msg.tick > sent)
          return close();
        ack = msg.tick;
        expire();
        if (!live && journal.length - ack <= 4) {
          // Commit the return on the following live step, never mid-replay.
          pending = true;
        }
        pump();
        return;
      }
      if (msg.type === "ack") {
        if (activated || msg.seq !== seq || msg.tick !== received || !pending) return close();
        activated = msg.tick;
        activate();
        return;
      }
      if (msg.type !== "batch" || (seq && msg.seq !== seq) ||
          msg.tick !== received+1 || received+msg.steps.length-ack > WINDOW) return close();
      seq = msg.seq;
      expire();
      for (const {a,b,transition} of msg.steps) {
        if (transition) {
          if (!onTransition(transition.seat,transition.returned,received)) return close();
          if (transition.seat === returnSeat) pending = transition.returned;
        }
        if (!onStep({tick:++received,a,b})) return close();
      }
    } catch { close(); }
  }
  function activate() {
    if (live || !activated || ack < activated) return;
    live = true;
    onState("live",seq);
    if (latest) input(latest);
  }
  peer = pair({url,code,iceServers,relayOnly,seat:host ? 1 : 0,onClose:close,onFrame,onOpen() {
    if (closed) return;
    opened = true;
    expire();
    onState("replay");
    pump();
  }});
  return {
    close, input,
    // Called after appending the canonical pair, before consuming it.
    step() {
      if (!host || closed || !opened) return;
      if (pending && !live) {
        pending = false;
        if (!onTransition(returnSeat,true,journal.length)) return close();
        signalAt = journal.length + 1;
        live = true;
        onState("live",seq);
      }
      pump();
      if (!closed && live && queued.length && !onAppliedInput(queued.shift())) close();
    },
    // Only acknowledge steps consumed by physics, not bytes in a browser queue.
    played(tick) {
      if (host || closed || !opened || tick <= ack || tick > received) return;
      ack = tick;
      if (!send({type:"ack",seq,tick})) return;
      activate();
    }
  };
}

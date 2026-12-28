// Private rejoin pairing for a consented two-seat duel. Wire seat 0 is the
// returning initiator; wire seat 1 is the surviving answerer. Signaling is
// Protobuf over WebSocket. After the DataChannel opens, the socket closes
// independently of the peer.
import { createDuelPeer } from "./duel-peer.js";
import { PROTOBUF, WireCodec } from "./match-v1.js";

const PAIR_SCHEMA = Object.freeze({
  Input: Object.freeze({}),
  View: Object.freeze({}),
  Result: Object.freeze({}),
});
const MAX_IN = 16384;
const MAX_OUT = 16384;
const HIGH_WATER = 16384;
const MAX_FRAME_BYTES = 1024;
const MAX_PENDING_FRAMES = 64;
const PAIR_WAIT_MS = 120000;
const PAIR_WAIT_MIN_MS = 1000;
const PEER_WAIT_MS = 5000;
const CODE = /^[0-9a-f]{64}$/;

function schemaCopy() {
  return {
    Input: { ...PAIR_SCHEMA.Input },
    View: { ...PAIR_SCHEMA.View },
    Result: { ...PAIR_SCHEMA.Result },
  };
}

function pin(codec) {
  codec.schema = schemaCopy();
  codec.matchId = undefined;
  codec.round = undefined;
  return codec;
}

function sameSchema(got) {
  if (!got || typeof got !== "object") return false;
  const names = Object.keys(got);
  if (names.length !== 3) return false;
  for (const name of ["Input", "View", "Result"]) {
    const record = got[name];
    if (!record || typeof record !== "object" || Array.isArray(record)) return false;
    if (Object.keys(record).length !== 0) return false;
  }
  return true;
}

function asBytes(data) {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  return null;
}

function copyBytes(view) {
  const out = new Uint8Array(view.byteLength);
  out.set(view);
  return out;
}

export function pairDuel({ url, seat, code, waitMs = PAIR_WAIT_MS, iceServers, relayOnly,
  onOpen, onFrame, onClose } = {}) {
  if (typeof url !== "string" || !url) throw TypeError("Invalid pair URL");
  if (seat !== 0 && seat !== 1) throw TypeError("Invalid seat");
  if (typeof code !== "string" || code.length !== 64 || !CODE.test(code))
    throw TypeError("Invalid pair code");
  if (!Number.isSafeInteger(waitMs) || waitMs < PAIR_WAIT_MIN_MS || waitMs > PAIR_WAIT_MS)
    throw TypeError("Invalid waitMs");
  if (iceServers !== undefined && !Array.isArray(iceServers))
    throw TypeError("Invalid iceServers");
  if (relayOnly !== undefined && typeof relayOnly !== "boolean")
    throw TypeError("Invalid relayOnly");
  const servers = iceServers === undefined ? undefined : iceServers.slice();

  const codec = pin(new WireCodec());
  let socket;
  let peer;
  let timer;
  let ended = false;
  let notified = false;
  let paired = false;
  let started = false;
  let opened = false;
  let live = false;
  let sawSchema = false;
  const queued = [];
  const pending = [];
  let receiveChain = Promise.resolve();

  function notifyClose() {
    if (notified) return;
    notified = true;
    try { onClose?.(); } catch {}
  }

  function clearTimer() {
    if (timer !== undefined) {
      clearTimeout(timer);
      timer = undefined;
    }
  }

  function expireIn(ms) {
    clearTimer();
    timer = setTimeout(finish, ms);
  }

  function detach() {
    const ws = socket;
    socket = undefined;
    if (!ws) return;
    ws.onopen = ws.onmessage = ws.onclose = ws.onerror = null;
    if (ws.readyState < 2) try { ws.close(); } catch {}
  }

  function finish() {
    if (ended) return;
    ended = true;
    queued.length = 0;
    pending.length = 0;
    clearTimer();
    try { peer?.close(); } catch {}
    peer = undefined;
    detach();
    notifyClose();
  }

  function sendSignal(text) {
    if (ended || !socket || socket.readyState !== 1) return false;
    if (socket.bufferedAmount > HIGH_WATER) return finish(), false;
    let bytes;
    try { bytes = codec.encode({ type: "signal", signal: text }); }
    catch { return finish(), false; }
    pin(codec);
    if (!bytes.length || bytes.length > MAX_OUT || socket.bufferedAmount + bytes.length > HIGH_WATER)
      return finish(), false;
    try { socket.send(bytes); } catch { return finish(), false; }
    return true;
  }

  function deliverRtc(text) {
    if (ended || !peer) return;
    receiveChain = receiveChain.then(() => {
      if (ended || !peer) return;
      return peer.receive(text);
    }).catch(() => finish());
  }

  function deliverFrame(bytes) {
    try { onFrame?.(bytes); } catch { finish(); }
  }

  function startPeer() {
    if (ended || peer) return;
    try {
      peer = createDuelPeer({
        seat,
        iceServers: servers,
        relayOnly,
        authorize: () => !ended && paired,
        signal(text) {
          if (ended) return;
          if (opened) return;
          if (typeof text !== "string" || !text.startsWith("rtc:")) {
            finish();
            throw Error("invalid signal");
          }
          if (!sendSignal(text)) {
            finish();
            throw Error("signal closed");
          }
        },
        onOpen() {
          if (ended || opened) return;
          opened = true;
          clearTimer();
          try { onOpen?.(); } catch { return finish(); }
          if (ended) return;
          for (const frame of pending.splice(0)) {
            deliverFrame(frame);
            if (ended) return;
          }
          live = true;
          detach();
        },
        onFrame(bytes, isLatest) {
          if (ended) return;
          if (isLatest === true) return finish();
          const view = asBytes(bytes);
          if (!view || view.byteLength > MAX_FRAME_BYTES) return finish();
          const copy = copyBytes(view);
          if (!live) {
            if (pending.length >= MAX_PENDING_FRAMES) return finish();
            pending.push(copy);
            return;
          }
          deliverFrame(copy);
        },
        onClose() {
          finish();
        },
      });
      expireIn(PEER_WAIT_MS);
      peer.start().then(() => {
        if (ended || !peer) return;
        started = true;
        for (const text of queued.splice(0)) deliverRtc(text);
      }).catch(() => finish());
    } catch {
      finish();
    }
  }

  function onMessage(event) {
    if (ended) return;
    const raw = asBytes(event.data);
    if (!raw || !raw.length || raw.length > MAX_IN) return finish();
    let message;
    try { message = codec.decode(raw); } catch { return finish(); }
    pin(codec);
    if (message.matchId != null) return finish();
    if (message.type === "schema") {
      if (sawSchema || !sameSchema(message.wireSchema)) return finish();
      sawSchema = true;
      return;
    }
    if (message.type !== "signal" || typeof message.signal !== "string") return finish();
    if (message.signal === "paired") {
      if (paired) return finish();
      paired = true;
      startPeer();
      return;
    }
    if (message.signal.startsWith("rtc:")) {
      if (!paired) return finish();
      if (!started) {
        if (queued.length >= 64) return finish();
        queued.push(message.signal);
        return;
      }
      return deliverRtc(message.signal);
    }
    finish();
  }

  try {
    socket = new WebSocket(url, "arena.protobuf.v1");
  } catch {
    finish();
    return { send() { return false; }, close() {} };
  }
  expireIn(waitMs);
  socket.binaryType = "arraybuffer";
  socket.onopen = () => {
    if (ended) return;
    if (socket.protocol !== PROTOBUF) return finish();
    if (!sendSignal("pair:" + code)) finish();
  };
  socket.onmessage = onMessage;
  socket.onerror = () => {
    if (ended || opened) return;
    finish();
  };
  socket.onclose = () => {
    if (ended || opened) return;
    finish();
  };

  return {
    send(bytes) {
      if (ended || !opened || !peer) return false;
      const view = asBytes(bytes);
      if (!view || view.byteLength > MAX_FRAME_BYTES) return false;
      return peer.send(view) === true;
    },
    close() { finish(); },
  };
}

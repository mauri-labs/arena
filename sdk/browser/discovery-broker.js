// Bounded signaling-only discovery broker. Relays opaque watch/peer/msg
// signals and never stores history, logs payloads or polls for work.

const PROTOBUF = "arena.protobuf.v1";
const PHONE_ORIGIN = "http://127.0.0.1:4288";
const SCHEMA = Object.freeze({
  Input: Object.freeze({}),
  View: Object.freeze({}),
  Result: Object.freeze({}),
});
const TOPIC = /^[0-9a-f]{64}$/;
const PRINTABLE = /^[\x20-\x7e]*$/;
const MAX_TEXT = 24576;
const MAX_SIGNAL = 4 + MAX_TEXT;
const MAX_IN = 32768;
const MAX_OUT = 32768;
const HIGH_WATER = 65536;
const MAX_TOPIC = 12;
const MAX_SOCKETS = 64;
const PREAUTH_MS = 5000;
const EXPIRY_MS = 30 * 60 * 1000;
const RATE_WINDOW_MS = 1000;
const RATE_MAX = 64;
const OPEN = 1;

function schemaCopy() {
  return {
    Input: { ...SCHEMA.Input },
    View: { ...SCHEMA.View },
    Result: { ...SCHEMA.Result },
  };
}

function pin(codec) {
  codec.schema = schemaCopy();
  codec.matchId = undefined;
  codec.round = undefined;
  return codec;
}

function asBytes(data) {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  return null;
}

function header(req, name) {
  const headers = req && req.headers;
  if (!headers) return null;
  if (typeof headers.get === "function") {
    const value = headers.get(name);
    return value == null || value === "" ? null : String(value);
  }
  const want = name.toLowerCase();
  for (const key of Object.keys(headers)) {
    if (key.toLowerCase() === want) {
      const value = headers[key];
      return value == null || value === "" ? null : String(value);
    }
  }
  return null;
}

function originOf(value) {
  if (typeof value !== "string" || !value) throw TypeError("Invalid origin");
  let url;
  try {
    url = new URL(value);
  } catch {
    throw TypeError("Invalid origin");
  }
  if (url.username || url.password || url.search || url.hash) throw TypeError("Invalid origin");
  if (url.protocol !== "http:" && url.protocol !== "https:") throw TypeError("Invalid origin");
  if (url.origin !== value) throw TypeError("Invalid origin");
  return value;
}

function pathOf(value) {
  if (typeof value !== "string" || value.length < 1 || value.length > 256) {
    throw TypeError("Invalid path");
  }
  if (value[0] !== "/" || value.includes("?") || value.includes("#") || value.includes("\\")) {
    throw TypeError("Invalid path");
  }
  return value;
}

function requestUrl(req, origin) {
  if (!req || typeof req.url !== "string" || !req.url) return null;
  try {
    return new URL(req.url);
  } catch {
    try {
      return new URL(req.url, origin);
    } catch {
      return null;
    }
  }
}

function offeredProtocol(value) {
  if (typeof value !== "string" || !value) return false;
  const parts = value.split(",");
  for (const part of parts) {
    if (part.trim() === PROTOBUF) return true;
  }
  return false;
}

function rejectUpgrade() {
  if (typeof Response === "function") return new Response(null, { status: 400 });
  return false;
}

function printableMsg(signal) {
  if (typeof signal !== "string" || signal.length < 4 || signal.length > MAX_SIGNAL) return false;
  if (signal.slice(0, 4) !== "msg:") return false;
  const text = signal.slice(4);
  if (text.length > MAX_TEXT) return false;
  return PRINTABLE.test(text);
}

function bufferedOf(ws) {
  if (ws && typeof ws.getBufferedAmount === "function") {
    const value = Number(ws.getBufferedAmount());
    return Number.isFinite(value) ? value : 0;
  }
  return Number(ws && ws.bufferedAmount) || 0;
}

function arm(timer) {
  if (timer && typeof timer.unref === "function") timer.unref();
  return timer;
}

export function discoveryBroker({ origin, path, WireCodec, onWaiting } = {}) {
  const allowed = originOf(origin);
  const exactPath = pathOf(path);
  if (typeof WireCodec !== "function") throw TypeError("Invalid WireCodec");
  if (onWaiting != null && typeof onWaiting !== "function") throw TypeError("Invalid onWaiting");

  const sockets = new Map();
  const topics = new Map();
  let reserved = 0;

  function occupied() {
    return sockets.size + reserved;
  }

  function membersOf(topic) {
    let members = topics.get(topic);
    if (!members) {
      members = new Set();
      topics.set(topic, members);
    }
    return members;
  }

  function leave(state) {
    if (!state.topic) return;
    const members = topics.get(state.topic);
    if (members) {
      members.delete(state.ws);
      if (!members.size) topics.delete(state.topic);
    }
    state.topic = null;
  }

  function drop(ws, code = 1008) {
    const state = sockets.get(ws);
    if (state) {
      if (state.closed) return;
      state.closed = true;
      if (state.preauth !== undefined) {
        clearTimeout(state.preauth);
        state.preauth = undefined;
      }
      if (state.expiry !== undefined) {
        clearTimeout(state.expiry);
        state.expiry = undefined;
      }
      leave(state);
      sockets.delete(ws);
    }
    try {
      if (ws && ws.readyState < 2) ws.close(code);
    } catch {}
  }

  function sendBytes(ws, bytes) {
    if (!ws || ws.readyState !== OPEN) return false;
    if (!bytes || !bytes.length || bytes.length > MAX_OUT) return false;
    const buffered = bufferedOf(ws);
    if (buffered > HIGH_WATER || buffered + bytes.length > HIGH_WATER) return false;
    try {
      const sent = ws.send(bytes);
      if (sent === false || sent === -1) return false;
    } catch {
      return false;
    }
    return true;
  }

  function sendSignal(state, signal) {
    let bytes;
    try {
      bytes = state.codec.encode({ type: "signal", signal });
    } catch {
      pin(state.codec);
      return false;
    }
    pin(state.codec);
    return sendBytes(state.ws, bytes);
  }

  function sendSchema(state) {
    let bytes;
    try {
      bytes = state.codec.encode({ type: "schema", wireSchema: schemaCopy() });
    } catch {
      pin(state.codec);
      return false;
    }
    pin(state.codec);
    return sendBytes(state.ws, bytes);
  }

  function rateOk(state) {
    const now = Date.now();
    if (now - state.windowAt >= RATE_WINDOW_MS) {
      state.windowAt = now;
      state.windowCount = 0;
    }
    state.windowCount += 1;
    return state.windowCount <= RATE_MAX;
  }

  function watch(state, topic) {
    if (state.topic) return drop(state.ws);
    const members = topics.get(topic);
    if (members && members.size >= MAX_TOPIC) return drop(state.ws, 1013);
    const group = membersOf(topic);
    if (group.size >= MAX_TOPIC) return drop(state.ws, 1013);
    group.add(state.ws);
    state.topic = topic;
    if (state.preauth !== undefined) {
      clearTimeout(state.preauth);
      state.preauth = undefined;
    }
    if (!sendSignal(state, "ready")) return drop(state.ws);
    for (const other of group) {
      if (other === state.ws) continue;
      const peer = sockets.get(other);
      if (!peer || peer.closed) continue;
      if (!sendSignal(peer, "peer")) drop(other);
    }
    try {
      onWaiting?.();
    } catch {}
  }

  function relay(state, signal) {
    if (!state.topic) return drop(state.ws);
    const group = topics.get(state.topic);
    if (!group) return drop(state.ws);
    for (const other of group) {
      if (other === state.ws) continue;
      const peer = sockets.get(other);
      if (!peer || peer.closed) continue;
      if (!sendSignal(peer, signal)) drop(other);
    }
  }

  function upgrade(req, server) {
    if (!server || typeof server.upgrade !== "function") return rejectUpgrade();
    if (occupied() >= MAX_SOCKETS) return rejectUpgrade();
    const url = requestUrl(req, allowed);
    if (!url || url.username || url.password || url.search || url.hash) return rejectUpgrade();
    if (url.pathname !== exactPath) return rejectUpgrade();
    const gotOrigin = header(req, "origin");
    if (gotOrigin !== allowed && gotOrigin !== PHONE_ORIGIN) return rejectUpgrade();
    if (!offeredProtocol(header(req, "sec-websocket-protocol"))) return rejectUpgrade();
    let ok = false;
    try {
      ok = server.upgrade(req, {
        data: { discovery: true },
        headers: { "Sec-WebSocket-Protocol": PROTOBUF },
      });
    } catch {
      return rejectUpgrade();
    }
    if (!ok) return rejectUpgrade();
    reserved += 1;
    return undefined;
  }

  function open(ws) {
    if (!ws) return;
    if (!ws.data || typeof ws.data !== "object") ws.data = {};
    ws.data.discovery = true;
    if (reserved > 0) reserved -= 1;
    if (sockets.has(ws) || sockets.size >= MAX_SOCKETS) return drop(ws, 1013);
    let codec;
    try {
      codec = pin(new WireCodec());
    } catch {
      return drop(ws);
    }
    const state = {
      ws,
      codec,
      topic: null,
      closed: false,
      preauth: undefined,
      expiry: undefined,
      windowAt: Date.now(),
      windowCount: 0,
    };
    sockets.set(ws, state);
    state.preauth = arm(setTimeout(() => {
      if (!state.closed && !state.topic) drop(ws, 1008);
    }, PREAUTH_MS));
    state.expiry = arm(setTimeout(() => {
      if (!state.closed) drop(ws, 1000);
    }, EXPIRY_MS));
    if (!sendSchema(state)) drop(ws);
  }

  function message(ws, data) {
    const state = sockets.get(ws);
    if (!state || state.closed) return drop(ws);
    if (!rateOk(state)) return drop(ws, 1008);
    const raw = asBytes(data);
    if (!raw || !raw.length || raw.length > MAX_IN) return drop(ws, raw && raw.length > MAX_IN ? 1009 : 1008);
    let frame;
    try {
      frame = state.codec.decode(raw);
    } catch {
      pin(state.codec);
      return drop(ws);
    }
    pin(state.codec);
    if (!frame || frame.type !== "signal" || typeof frame.signal !== "string") return drop(ws);
    if (frame.matchId != null) return drop(ws);
    const signal = frame.signal;
    if (!state.topic) {
      if (signal.length !== 70 || signal.slice(0, 6) !== "watch:") return drop(ws);
      const topic = signal.slice(6);
      if (!TOPIC.test(topic)) return drop(ws);
      return watch(state, topic);
    }
    if (!printableMsg(signal)) {
      const tooBig = typeof signal === "string" && signal.startsWith("msg:") && signal.length > MAX_SIGNAL;
      return drop(ws, tooBig ? 1009 : 1008);
    }
    relay(state, signal);
  }

  function close(ws) {
    const state = sockets.get(ws);
    if (!state) return;
    state.closed = true;
    if (state.preauth !== undefined) {
      clearTimeout(state.preauth);
      state.preauth = undefined;
    }
    if (state.expiry !== undefined) {
      clearTimeout(state.expiry);
      state.expiry = undefined;
    }
    leave(state);
    sockets.delete(ws);
  }

  return {
    upgrade,
    websocket: { open, message, close },
  };
}

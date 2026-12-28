// Generic peer discovery. Sources notify availability; this adapter never polls.
import { PROTOBUF, WireCodec } from "./match-v1.js";

const MAX_TEXT = 24576;
const MAX_IN = 32768;
const TOPIC = /^[0-9a-f]{64}$/;
const SCHEMA = Object.freeze({
  Input: Object.freeze({}),
  View: Object.freeze({}),
  Result: Object.freeze({}),
});

function validText(text) {
  if (typeof text !== "string" || text.length > MAX_TEXT) return false;
  for (let i = 0; i < text.length; i++) {
    if (text.charCodeAt(i) > 0x7f) return false;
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

function sameSchema(got) {
  if (!got || typeof got !== "object") return false;
  if (Object.keys(got).length !== 3) return false;
  for (const name of ["Input", "View", "Result"]) {
    const record = got[name];
    if (!record || typeof record !== "object" || Array.isArray(record)) return false;
    if (Object.keys(record).length !== 0) return false;
  }
  return true;
}

function cleanUrl(url) {
  const parsed = new URL(url);
  if (parsed.username || parsed.password || parsed.search || parsed.hash) {
    throw TypeError("Credentials in URL");
  }
  if (parsed.protocol === "https:") parsed.protocol = "wss:";
  else if (parsed.protocol === "http:") parsed.protocol = "ws:";
  if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") {
    throw TypeError("Invalid discovery URL");
  }
  return parsed.href;
}

function isolate(fn, arg) {
  if (typeof fn !== "function") return;
  try { fn(arg); } catch {}
}

export function discoverPeers({ sources, onMessage, onAvailable } = {}) {
  if (!Array.isArray(sources)) throw TypeError("Invalid discovery sources");
  const peers = [];
  let closed = false;

  function close() {
    if (closed) return;
    closed = true;
    for (const peer of peers) {
      peer.live = false;
      try { peer.handle?.close(); } catch {}
      peer.handle = undefined;
    }
  }

  function send(text) {
    if (closed || !validText(text)) return false;
    for (const peer of peers) {
      if (!peer.live || typeof peer.handle?.send !== "function") continue;
      try { peer.handle.send(text); } catch {}
    }
    return true;
  }

  for (const source of sources) {
    const peer = { live: false, handle: undefined };
    peers.push(peer);
    if (typeof source !== "function") continue;
    try {
      peer.handle = source({
        message(text) {
          if (closed || !validText(text)) return;
          isolate(onMessage, text);
        },
        available() {
          if (closed) return;
          peer.live = true;
          isolate(onAvailable);
        },
        closed() {
          if (closed) return;
          peer.live = false;
        },
      });
    } catch {
      peer.handle = undefined;
    }
  }

  return { send, close };
}

export function webSocketSource({ url, topic, events = globalThis } = {}) {
  if (typeof url !== "string" || !url) throw TypeError("Invalid discovery URL");
  if (typeof topic !== "string" || topic.length !== 64 || !TOPIC.test(topic)) {
    throw TypeError("Invalid discovery topic");
  }
  const href = cleanUrl(url);

  return function source({ message, available, closed } = {}) {
    const codec = pin(new WireCodec());
    let socket;
    let ended = false;
    let down = true;
    let joined = false;
    let sawSchema = false;
    let epoch = 0;

    function listen(type, fn, add) {
      try {
        if (add) events?.addEventListener?.(type, fn);
        else events?.removeEventListener?.(type, fn);
      } catch {}
    }

    function detach() {
      const ws = socket;
      socket = undefined;
      if (!ws) return;
      ws.onopen = ws.onmessage = ws.onclose = ws.onerror = null;
      if (ws.readyState < 2) try { ws.close(); } catch {}
    }

    function drop() {
      if (ended || down) return;
      down = true;
      joined = false;
      epoch++;
      detach();
      pin(codec);
      isolate(closed);
    }

    function sendSignal(text) {
      if (ended || !socket || socket.readyState !== 1) return false;
      let bytes;
      try { bytes = codec.encode({ type: "signal", signal: text }); }
      catch { pin(codec); return false; }
      pin(codec);
      if (!bytes.length || bytes.length > MAX_IN) return false;
      try { socket.send(bytes); } catch { return false; }
      return true;
    }

    function onOpen(gen, ws) {
      if (ended || gen !== epoch || socket !== ws) return;
      if (ws.protocol !== PROTOBUF) return drop();
      if (!sendSignal("watch:" + topic)) drop();
    }

    function onMessage(gen, event) {
      if (ended || gen !== epoch) return;
      const raw = asBytes(event?.data);
      if (!raw || !raw.length || raw.length > MAX_IN) return drop();
      let frame;
      try { frame = codec.decode(raw); }
      catch { pin(codec); return drop(); }
      pin(codec);
      if (!frame || frame.matchId != null) return drop();
      if (frame.type === "schema") {
        if (sawSchema || !sameSchema(frame.wireSchema)) return drop();
        sawSchema = true;
        return;
      }
      if (frame.type !== "signal" || typeof frame.signal !== "string") return drop();
      if (frame.signal === "ready" || frame.signal === "peer") {
        joined = true;
        return isolate(available);
      }
      if (frame.signal.startsWith("msg:")) {
        const text = frame.signal.slice(4);
        if (validText(text)) isolate(message, text);
      }
    }

    function connect() {
      if (ended || socket) return;
      const gen = ++epoch;
      pin(codec);
      sawSchema = false;
      joined = false;
      let ws;
      try { ws = new WebSocket(href, [PROTOBUF]); }
      catch { return isolate(closed); }
      socket = ws;
      down = false;
      ws.binaryType = "arraybuffer";
      ws.onopen = () => onOpen(gen, ws);
      ws.onmessage = (event) => onMessage(gen, event);
      ws.onclose = () => { if (!ended && gen === epoch) drop(); };
      ws.onerror = () => { if (!ended && gen === epoch && ws.readyState !== 1) drop(); };
      if (ws.readyState === 1) onOpen(gen, ws);
      else if (ws.readyState >= 2) drop();
    }

    function retry() {
      if (ended || socket) return;
      connect();
    }

    listen("online", retry, true);
    listen("mauri-discovery", retry, true);
    connect();

    return {
      send(text) {
        if (ended || !joined || !validText(text)) return false;
        if (sendSignal("msg:" + text)) return true;
        drop();
        return false;
      },
      close() {
        if (ended) return;
        ended = true;
        down = true;
        joined = false;
        listen("online", retry, false);
        listen("mauri-discovery", retry, false);
        epoch++;
        detach();
        pin(codec);
        isolate(closed);
      },
    };
  };
}

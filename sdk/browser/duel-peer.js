// Opt-in WebRTC adapter for mutually consenting private duels. Signaling is a
// Protobuf signal string. The caller owns the socket, seat binding and consent.
import { createPeerLink } from "./peer-link.js";

const MAX_SIGNAL_BYTES = 12000;
const MAX_FRAME_BYTES = 1024;
const MAX_SIGNALS = 64;
const ICE_KEYS = ["candidate", "sdpMid", "sdpMLineIndex", "usernameFragment"];
const encoder = new TextEncoder();

function utf8Bytes(text) {
  return encoder.encode(text).byteLength;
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

function rejectJson(text) {
  const trimmed = text.trim();
  if (!trimmed || trimmed[0] === "{" || trimmed[0] === "[") throw Error("invalid signal");
  try {
    JSON.parse(text);
    throw Error("invalid signal");
  } catch (error) {
    if (error && error.message === "invalid signal") throw error;
  }
}

function encodeIce(candidate) {
  if (candidate == null) return "rtc:ice:";
  if (typeof candidate !== "object") throw Error("invalid signal");
  if (typeof candidate.candidate !== "string" || !candidate.candidate)
    throw Error("invalid signal");
  const parts = [];
  for (const key of ICE_KEYS) {
    const value = candidate[key];
    if (value == null) continue;
    parts.push(key + "=" + encodeURIComponent(String(value)));
  }
  return "rtc:ice:" + parts.join("&");
}

function decodeIce(body) {
  if (body === "") return { candidate: null };
  rejectJson(body);
  const candidate = {};
  const seen = new Set();
  for (const part of body.split("&")) {
    const eq = part.indexOf("=");
    if (eq <= 0) throw Error("invalid signal");
    const key = part.slice(0, eq);
    if (!ICE_KEYS.includes(key) || seen.has(key)) throw Error("invalid signal");
    seen.add(key);
    let value;
    try {
      value = decodeURIComponent(part.slice(eq + 1));
    } catch {
      throw Error("invalid signal");
    }
    if (key === "sdpMLineIndex") {
      if (!/^[0-9]+$/.test(value)) throw Error("invalid signal");
      const index = Number(value);
      if (!Number.isInteger(index) || index < 0 || index > 65535) throw Error("invalid signal");
      candidate.sdpMLineIndex = index;
    } else {
      candidate[key] = value;
    }
  }
  if (!seen.has("candidate") || !candidate.candidate) throw Error("invalid signal");
  return { candidate };
}

function encodePayload(payload) {
  if (payload && payload.description) {
    const type = payload.description.type;
    const sdp = payload.description.sdp;
    if ((type !== "offer" && type !== "answer") || typeof sdp !== "string" || !sdp)
      throw Error("invalid signal");
    return "rtc:" + type + ":" + sdp;
  }
  if (payload && "candidate" in payload) return encodeIce(payload.candidate);
  throw Error("invalid signal");
}

function parseSignal(text) {
  if (typeof text !== "string" || !text) throw Error("invalid signal");
  rejectJson(text);
  if (utf8Bytes(text) > MAX_SIGNAL_BYTES) throw Error("invalid signal");
  if (text.startsWith("rtc:offer:")) {
    const sdp = text.slice(10);
    if (!sdp) throw Error("invalid signal");
    return { description: { type: "offer", sdp } };
  }
  if (text.startsWith("rtc:answer:")) {
    const sdp = text.slice(11);
    if (!sdp) throw Error("invalid signal");
    return { description: { type: "answer", sdp } };
  }
  if (text.startsWith("rtc:ice:")) return decodeIce(text.slice(8));
  throw Error("invalid signal");
}

export function createDuelPeer({
  seat,
  signal,
  authorize,
  onOpen,
  onFrame,
  onClose,
  iceServers = [],
  relayOnly = false,
  mesh = false,
} = {}) {
  let ended = false;
  let notified = false;
  let inbound = 0;
  let outbound = 0;
  const servers = Array.isArray(iceServers) ? iceServers.slice() : [];

  function notifyClose() {
    if (notified) return;
    notified = true;
    ended = true;
    try { onClose?.(); } catch {}
  }

  function fail() {
    ended = true;
    try { link.close(); } catch {}
    notifyClose();
  }

  const link = createPeerLink({
    initiator: seat === 0,
    iceServers: servers,
    relayOnly,
    authorize,
    signal(payload) {
      if (ended) return;
      if (outbound >= MAX_SIGNALS) {
        fail();
        throw Error("signal overflow");
      }
      let text;
      try {
        text = encodePayload(payload);
      } catch (error) {
        fail();
        throw error;
      }
      if (utf8Bytes(text) > MAX_SIGNAL_BYTES) {
        fail();
        throw Error("invalid signal");
      }
      outbound++;
      if (typeof signal !== "function") {
        fail();
        throw Error("signal required");
      }
      return signal(text);
    },
    onOpen() {
      if (ended) return;
      try { onOpen?.(); } catch { fail(); }
    },
    onFrame(bytes, isLatest) {
      if (ended) return;
      const view = asBytes(bytes);
      if (!view || view.byteLength > (mesh && !isLatest ? 12288 : MAX_FRAME_BYTES)) {
        fail();
        return;
      }
      try { onFrame?.(copyBytes(view), isLatest === true); } catch { fail(); }
    },
    onClose() {
      ended = true;
      notifyClose();
    },
  });

  async function start() {
    if (ended) throw Error("closed");
    if (seat !== 0 && seat !== 1) {
      fail();
      throw Error("invalid seat");
    }
    if (typeof signal !== "function") {
      fail();
      throw Error("signal required");
    }
    try {
      await link.start();
    } catch (error) {
      fail();
      throw error;
    }
  }

  async function receive(text) {
    if (ended) throw Error("closed");
    try {
      if (inbound >= MAX_SIGNALS) throw Error("signal overflow");
      inbound++;
      await link.receive(parseSignal(text));
    } catch (error) {
      fail();
      throw error;
    }
  }

  function send(bytes, latest = false) {
    if (ended) return false;
    const view = asBytes(bytes);
    if (!view || view.byteLength > (mesh && !latest ? 12288 : MAX_FRAME_BYTES)) return false;
    return link.send(view, latest === true);
  }

  function close() {
    fail();
  }

  return { start, receive, send, close };
}

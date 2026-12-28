// Direct WebRTC star for a consented private group of 2..8 seats.
// The caller starts only after the server grants unanimous consent.
// Optional activeMask is a bitset of live seats and defaults to every seat.
// Default star: the owner dials every other active seat as RTC seat 0.
// Leaves talk only to the owner as RTC seat 1.
// Optional mesh:true builds one edge per other active seat regardless of
// owner. The lower index dials as RTC seat 0. Frames stay opaque binary Protobuf.
import { createDuelPeer } from "./duel-peer.js";

const MIN_COUNT = 2;
const MAX_COUNT = 8;
const OPEN_MS = 8000;
const MAX_SIGNAL_BYTES = 12000;
const MAX_SIGNALS = 64;
const MAX_FRAME_BYTES = 1024;
const MAX_MESH_FRAME_BYTES = 12 * 1024;
const MAX_FRAMES = 200;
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

function validCount(n) {
  return Number.isSafeInteger(n) && n >= MIN_COUNT && n <= MAX_COUNT;
}

function validSeat(n, count) {
  return Number.isSafeInteger(n) && n >= 0 && n < count;
}

function allSeats(count) {
  return (1 << count) - 1;
}

function seatBit(n) {
  return 1 << n;
}

function activeSeat(mask, n) {
  return (mask & seatBit(n)) !== 0;
}

function validMask(mask, count, seat, owner) {
  if (!Number.isSafeInteger(mask) || mask <= 0) return false;
  const full = allSeats(count);
  if (mask > full || (mask & full) !== mask) return false;
  if (!activeSeat(mask, seat) || !activeSeat(mask, owner)) return false;
  let live = 0;
  for (let i = 0; i < count; i++) if (activeSeat(mask, i)) live++;
  return live >= MIN_COUNT;
}

function rtcText(text) {
  return typeof text === "string" && text.startsWith("rtc:") &&
    text[0] !== "{" && text[0] !== "[" && utf8Bytes(text) <= MAX_SIGNAL_BYTES;
}

export function gridStar({
  seat,
  count,
  owner,
  activeMask,
  iceServers,
  relayOnly,
  sendSignal,
  onFrame,
  onOpen,
  onClose,
  onDrop,
  createPeer = createDuelPeer,
  mesh,
} = {}) {
  if (!validCount(count) || !validSeat(seat, count) || !validSeat(owner, count))
    throw TypeError("Invalid star admission");
  const mask = activeMask === undefined ? allSeats(count) : activeMask;
  if (!validMask(mask, count, seat, owner))
    throw TypeError("Invalid star admission");
  if (typeof sendSignal !== "function") throw TypeError("Invalid star signaling");
  if (typeof createPeer !== "function") throw TypeError("Invalid star peer");

  const servers = Array.isArray(iceServers) ? iceServers.slice() : [];
  const relay = relayOnly === true;
  const meshed = mesh === true;
  const localOwner = seat === owner;
  const dests = [];
  if (meshed) {
    for (let i = 0; i < count; i++) if (i !== seat && activeSeat(mask, i)) dests.push(i);
  } else if (localOwner) {
    for (let i = 0; i < count; i++) if (i !== seat && activeSeat(mask, i)) dests.push(i);
  } else if (activeSeat(mask, owner) && owner !== seat) dests.push(owner);
  if (dests.length < 1) throw TypeError("Invalid star admission");

  const edges = new Map();
  let started = false;
  let opened = false;
  let ended = false;
  let notified = false;
  let timer;
  let epoch = 0;

  function frameLimit(latest) {
    if (meshed && latest !== true) return MAX_MESH_FRAME_BYTES;
    return MAX_FRAME_BYTES;
  }

  function neighbors(from) {
    return validSeat(from, count) && activeSeat(mask, from) && from !== seat &&
      (meshed || localOwner || from === owner);
  }

  function droppedEdge(from) {
    const edge = edges.get(from);
    return !!edge && edge.dropped;
  }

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

  function fence(dest) {
    const edge = edges.get(dest);
    if (!edge || edge.dropped) return false;
    edge.dropped = true;
    edge.open = false;
    edge.live = false;
    edge.queued.length = 0;
    const peer = edge.peer;
    edge.peer = null;
    try { peer?.close(); } catch {}
    return true;
  }

  function fail() {
    if (ended) return;
    ended = true;
    opened = false;
    epoch++;
    clearTimer();
    for (const edge of edges.values()) {
      edge.queued.length = 0;
      edge.dropped = true;
      try { edge.peer?.close(); } catch {}
      edge.peer = null;
    }
    edges.clear();
    notifyClose();
  }

  function isolate(dest, notify) {
    if (ended) return;
    if (!fence(dest)) return;
    if (notify) {
      try { onDrop?.(dest); } catch {}
    }
  }

  function maybeOpen() {
    if (ended || opened) return;
    for (const dest of dests) {
      const edge = edges.get(dest);
      if (!edge || !edge.open) return;
    }
    opened = true;
    clearTimer();
    try { onOpen?.(); } catch { fail(); }
  }

  function takeFrame(edge) {
    const now = performance.now();
    if (!edge.windowStart || now - edge.windowStart >= 1000) {
      edge.frames = 0;
      edge.windowStart = now;
    }
    if (++edge.frames > MAX_FRAMES) {
      fail();
      return false;
    }
    return true;
  }

  function deliverFrame(from, bytes, latest) {
    if (ended) return;
    const view = asBytes(bytes);
    if (!view || view.byteLength > frameLimit(latest === true)) {
      fail();
      return;
    }
    if (!opened) return;
    const edge = edges.get(from);
    if (!edge || !edge.open || edge.dropped) return;
    if (!takeFrame(edge)) return;
    try { onFrame?.(from, copyBytes(view), latest === true); } catch { fail(); }
  }

  function emit(to, text) {
    if (ended) return;
    const edge = edges.get(to);
    if (edge && edge.dropped) return;
    if (!rtcText(text)) {
      fail();
      throw Error("invalid signal");
    }
    if (!edge) {
      fail();
      throw Error("invalid signal");
    }
    if (edge.outbound >= MAX_SIGNALS) {
      fail();
      throw Error("signal overflow");
    }
    edge.outbound++;
    let ok;
    try { ok = sendSignal(to, text); }
    catch (error) {
      fail();
      throw error;
    }
    if (ok === false) {
      fail();
      throw Error("signal closed");
    }
    if (ok && typeof ok.then === "function") ok.then(undefined, fail);
  }

  function attach(dest) {
    const token = epoch;
    const edge = {
      peer: null,
      open: false,
      live: false,
      dropped: false,
      inbound: 0,
      outbound: 0,
      queued: [],
      chain: Promise.resolve(),
      frames: 0,
      windowStart: 0,
    };
    edges.set(dest, edge);
    const rtcSeat = meshed ? (seat < dest ? 0 : 1) : (localOwner ? 0 : 1);
    const peer = createPeer({
      seat: rtcSeat,
      iceServers: servers.slice(),
      relayOnly: relay,
      mesh: meshed,
      authorize: () => !ended && epoch === token && !edge.dropped,
      signal(text) {
        if (ended || epoch !== token || edge.dropped) return;
        emit(dest, text);
      },
      onOpen() {
        if (ended || epoch !== token || edge.dropped) return;
        edge.open = true;
        maybeOpen();
      },
      onFrame(bytes, latest) {
        if (ended || epoch !== token || edge.dropped) return;
        deliverFrame(dest, bytes, latest);
      },
      onClose() {
        if (ended || epoch !== token || edge.dropped) return;
        if (meshed && opened) {
          isolate(dest, true);
          return;
        }
        fail();
      },
    });
    if (!peer || typeof peer.start !== "function" || typeof peer.receive !== "function" ||
        typeof peer.send !== "function" || typeof peer.close !== "function") {
      fail();
      throw Error("invalid peer");
    }
    edge.peer = peer;
  }

  function begin(dest) {
    const token = epoch;
    const edge = edges.get(dest);
    const peer = edge.peer;
    let pending;
    try { pending = peer.start(); }
    catch (error) {
      fail();
      throw error;
    }
    Promise.resolve(pending).then(() => {
      if (ended || epoch !== token || edge.dropped || edge.peer !== peer) return;
      edge.live = true;
      const queued = edge.queued.splice(0);
      for (const text of queued) dispatch(dest, text);
    }).catch(() => {
      if (epoch !== token || edge.dropped) return;
      if (meshed && opened) isolate(dest, true);
      else fail();
    });
  }

  function dispatch(from, text) {
    const edge = edges.get(from);
    if (!edge || edge.dropped) return;
    if (!edge.peer) {
      fail();
      return;
    }
    edge.chain = edge.chain.then(() => {
      if (ended || edge.dropped || !edge.peer) return;
      return edge.peer.receive(text);
    }).catch(() => {
      if (ended || edge.dropped) return;
      if (meshed && opened) isolate(from, true);
      else fail();
    });
  }

  function enqueue(from, text) {
    const edge = edges.get(from);
    if (!edge || edge.dropped) return;
    if (!edge.peer) {
      fail();
      return;
    }
    if (edge.inbound >= MAX_SIGNALS) {
      fail();
      return;
    }
    edge.inbound++;
    if (!edge.live) {
      edge.queued.push(text);
      return;
    }
    dispatch(from, text);
  }

  function start() {
    if (ended || started) {
      fail();
      return;
    }
    started = true;
    const token = epoch;
    timer = setTimeout(() => {
      if (!ended && epoch === token && !opened) fail();
    }, OPEN_MS);
    try {
      for (const dest of dests) attach(dest);
      for (const dest of dests) begin(dest);
    } catch {
      fail();
      return;
    }
    if (ended || opened) clearTimer();
  }

  function receive(from, text) {
    if (ended) return;
    if (droppedEdge(from)) return;
    if (!started || !neighbors(from) || !rtcText(text)) {
      fail();
      return;
    }
    enqueue(from, text);
  }

  function send(to, bytes, latest = false) {
    if (ended || !opened || !neighbors(to) || droppedEdge(to)) return false;
    const edge = edges.get(to);
    if (!edge || !edge.peer || !edge.open) return false;
    const view = asBytes(bytes);
    if (!view || view.byteLength > frameLimit(latest === true)) return false;
    try {
      return edge.peer.send(copyBytes(view), latest === true) === true;
    } catch {
      if (meshed && opened) isolate(to, true);
      else fail();
      return false;
    }
  }

  function drop(target) {
    if (ended || !validSeat(target, count)) return;
    if (!edges.has(target)) return;
    isolate(target, false);
  }

  function close() {
    fail();
  }

  return { start, receive, send, close, drop };
}

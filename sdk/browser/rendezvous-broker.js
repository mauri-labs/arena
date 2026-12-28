// Framework-free rendezvous broker. Relays opaque match frames and signaling
// inside ephemeral rooms. The caller owns every transport. No logs, no polling.

const MIN_COUNT = 2;
const MAX_COUNT = 8;
const MAX_SOCKETS = 16;
const AUTH_MS = 8000;
const PREGAME_MS = 5 * 60 * 1000;
const LIFE_MS = 35 * 60 * 1000;
const MAX_PAYLOAD = 16384;
const MAX_AUTH = 2 + 1 + 1 + 36;
const RATE_WINDOW_MS = 1000;
const GUEST_RATE = 160;
const HOST_RATE = 1000;
const PREAUTH_RATE = 4;
const MAX_PENDING = 16;
const UUID_V4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

const KIND_CREATE = 1;
const KIND_JOIN = 2;
const KIND_ACCEPT = 3;
const KIND_MATCH = 4;
const KIND_SIGNAL = 5;
const KIND_LEAVE = 6;
const KIND_SEAL = 7;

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

function arm(timer) {
  if (timer && typeof timer.unref === "function") timer.unref();
  return timer;
}

function asciiPayload(bytes) {
  if (!bytes || bytes.length < 3) return null;
  let text = "";
  for (let i = 2; i < bytes.length; i++) {
    const code = bytes[i];
    if (code < 0x20 || code > 0x7e) return null;
    text += String.fromCharCode(code);
  }
  return text;
}

function parseAuth(bytes) {
  if (!bytes || bytes.length !== MAX_AUTH) return null;
  const text = asciiPayload(bytes);
  if (!text || text.length !== 38 || text[1] !== ".") return null;
  const count = text.charCodeAt(0) - 48;
  if (count < MIN_COUNT || count > MAX_COUNT) return null;
  const ticket = text.slice(2);
  if (!UUID_V4.test(ticket)) return null;
  return { count, ticket };
}

function frameOf(kind, slot, payload) {
  const extra = payload ? payload.byteLength : 0;
  const out = new Uint8Array(2 + extra);
  out[0] = kind;
  out[1] = slot;
  if (extra) out.set(payload, 2);
  return out;
}

export function rendezvousBroker({ onEnd } = {}) {
  if (onEnd != null && typeof onEnd !== "function") throw TypeError("Invalid onEnd");

  const sockets = new Set();
  const rooms = new Map();
  let stopped = false;

  function notifyEnd(room) {
    if (!room || room.endedNotified) return;
    room.endedNotified = true;
    try {
      onEnd?.();
    } catch {}
  }

  function clearTimer(holder, key) {
    if (holder[key] !== undefined) {
      clearTimeout(holder[key]);
      holder[key] = undefined;
    }
  }

  function dropConn(conn, invokeClose) {
    if (!conn || !conn.alive) return;
    conn.alive = false;
    clearTimer(conn, "authTimer");
    sockets.delete(conn);
    conn.pending.length = 0;
    conn.busy = false;
    if (invokeClose) {
      try {
        conn.close();
      } catch {}
    }
  }

  function sendFrame(conn, bytes) {
    if (!conn || !conn.alive) return false;
    let ok = false;
    try {
      ok = conn.send(copyBytes(bytes)) !== false;
    } catch {
      ok = false;
    }
    return ok;
  }

  function occupied(room, slot) {
    return !!(room && room.seats[slot] && room.seats[slot].alive);
  }

  function freeSlot(room) {
    for (let slot = 1; slot < room.count; slot++) {
      if (!occupied(room, slot)) return slot;
    }
    return 0;
  }

  function endRoom(room) {
    if (!room || room.ended) return;
    room.ended = true;
    clearTimer(room, "pregameTimer");
    clearTimer(room, "lifeTimer");
    if (rooms.get(room.ticket) === room) rooms.delete(room.ticket);
    const members = [];
    if (room.host) members.push(room.host);
    for (let slot = 1; slot < room.seats.length; slot++) {
      if (room.seats[slot]) members.push(room.seats[slot]);
    }
    room.host = null;
    room.seats.fill(null);
    for (const conn of members) {
      conn.room = null;
      dropConn(conn, true);
    }
    notifyEnd(room);
  }

  function notifyHostLeave(room, slot) {
    if (!room || room.ended || !room.host || !room.host.alive) return;
    if (!sendFrame(room.host, frameOf(KIND_LEAVE, slot))) endRoom(room);
  }

  function dropGuest(conn, notify) {
    const room = conn.room;
    const slot = conn.slot;
    conn.room = null;
    if (room && slot > 0 && room.seats[slot] === conn) room.seats[slot] = null;
    dropConn(conn, true);
    if (notify && room && !room.ended) notifyHostLeave(room, slot);
  }

  function failConn(conn) {
    if (!conn || !conn.alive) return;
    if (conn.role === "host") {
      endRoom(conn.room);
      return;
    }
    if (conn.role === "guest") {
      dropGuest(conn, true);
      return;
    }
    dropConn(conn, true);
  }

  function rateLimit(conn) {
    return conn.role === "host" ? HOST_RATE : conn.role === "guest" ? GUEST_RATE : PREAUTH_RATE;
  }

  function resetRate(conn) {
    conn.windowAt = Date.now();
    conn.windowCount = 0;
  }

  function noteFrame(conn) {
    const now = Date.now();
    if (now - conn.windowAt >= RATE_WINDOW_MS) {
      conn.windowAt = now;
      conn.windowCount = 0;
    }
    conn.windowCount += 1;
    return conn.windowCount <= rateLimit(conn);
  }

  function acceptCreator(conn, auth) {
    if (rooms.has(auth.ticket)) return failConn(conn);
    const room = {
      ticket: auth.ticket,
      count: auth.count,
      host: conn,
      seats: Array(auth.count).fill(null),
      sealed: false,
      ended: false,
      endedNotified: false,
      pregameTimer: undefined,
      lifeTimer: undefined,
    };
    room.seats[0] = conn;
    rooms.set(auth.ticket, room);
    conn.role = "host";
    conn.slot = 0;
    conn.room = room;
    clearTimer(conn, "authTimer");
    resetRate(conn);
    room.pregameTimer = arm(setTimeout(() => {
      room.pregameTimer = undefined;
      if (!room.ended && !room.sealed) endRoom(room);
    }, PREGAME_MS));
    room.lifeTimer = arm(setTimeout(() => {
      room.lifeTimer = undefined;
      if (!room.ended) endRoom(room);
    }, LIFE_MS));
    if (!sendFrame(conn, frameOf(KIND_ACCEPT, 0))) endRoom(room);
  }

  function acceptGuest(conn, auth) {
    const room = rooms.get(auth.ticket);
    if (!room || room.ended || room.sealed || auth.count !== room.count) return failConn(conn);
    if (!room.host || !room.host.alive) return failConn(conn);
    const slot = freeSlot(room);
    if (!slot) return failConn(conn);
    conn.role = "guest";
    conn.slot = slot;
    conn.room = room;
    room.seats[slot] = conn;
    clearTimer(conn, "authTimer");
    resetRate(conn);
    const ack = frameOf(KIND_ACCEPT, slot);
    if (!sendFrame(room.host, ack)) {
      endRoom(room);
      return;
    }
    if (!conn.alive || room.ended) return;
    if (!sendFrame(conn, ack)) dropGuest(conn, true);
  }

  function guestSlotOk(conn, slot) {
    return slot === 0 || slot === conn.slot;
  }

  function destGuest(room, slot) {
    if (slot < 1 || slot >= room.count) return null;
    const guest = room.seats[slot];
    return guest && guest.alive ? guest : null;
  }

  function forward(conn, kind, slot, payload) {
    const room = conn.room;
    if (!room || room.ended) return failConn(conn);
    if (conn.role === "host") {
      if (slot < 1 || slot >= room.count) return failConn(conn);
      const guest = destGuest(room, slot);
      if (!guest) return;
      if (!sendFrame(guest, frameOf(kind, slot, payload))) dropGuest(guest, true);
      return;
    }
    if (conn.role !== "guest" || !guestSlotOk(conn, slot)) return failConn(conn);
    if (!room.host || !room.host.alive) return failConn(conn);
    if (!sendFrame(room.host, frameOf(kind, conn.slot, payload))) endRoom(room);
  }

  function leave(conn, slot) {
    const room = conn.room;
    if (!room || room.ended) return failConn(conn);
    if (conn.role === "host") {
      if (slot < 1 || slot >= room.count) return failConn(conn);
      const guest = destGuest(room, slot);
      if (!guest) return;
      sendFrame(guest, frameOf(KIND_LEAVE, slot));
      dropGuest(guest, false);
      return;
    }
    if (conn.role !== "guest" || !guestSlotOk(conn, slot)) return failConn(conn);
    dropGuest(conn, true);
  }

  function seal(conn, slot, payloadLen) {
    if (conn.role !== "host" || slot !== 0 || payloadLen !== 0) return failConn(conn);
    const room = conn.room;
    if (!room || room.ended) return failConn(conn);
    if (room.sealed) return;
    room.sealed = true;
    clearTimer(room, "pregameTimer");
  }

  function handleAuth(conn, bytes) {
    const kind = bytes[0];
    const slot = bytes[1];
    if (slot !== 0 || (kind !== KIND_CREATE && kind !== KIND_JOIN)) return failConn(conn);
    const auth = parseAuth(bytes);
    if (!auth) return failConn(conn);
    if (kind === KIND_CREATE) return acceptCreator(conn, auth);
    return acceptGuest(conn, auth);
  }

  function handleLive(conn, bytes) {
    if (bytes.length < 2) return failConn(conn);
    const kind = bytes[0];
    const slot = bytes[1];
    const payloadLen = bytes.length - 2;
    if (kind === KIND_MATCH || kind === KIND_SIGNAL) {
      if (payloadLen > MAX_PAYLOAD) return failConn(conn);
      return forward(conn, kind, slot, bytes.subarray(2));
    }
    if (kind === KIND_LEAVE) {
      if (payloadLen !== 0) return failConn(conn);
      return leave(conn, slot);
    }
    if (kind === KIND_SEAL) return seal(conn, slot, payloadLen);
    return failConn(conn);
  }

  function handle(conn, raw) {
    if (stopped || !conn.alive) return;
    if (!noteFrame(conn)) return failConn(conn);
    const view = asBytes(raw);
    if (!view || !view.length) return failConn(conn);
    const bytes = copyBytes(view);
    if (!conn.role) return handleAuth(conn, bytes);
    if (bytes.length > 2 + MAX_PAYLOAD) return failConn(conn);
    return handleLive(conn, bytes);
  }

  function attach({ send, close } = {}) {
    if (typeof send !== "function" || typeof close !== "function") {
      throw TypeError("Invalid attach");
    }
    const conn = {
      send,
      close,
      alive: true,
      role: null,
      slot: -1,
      room: null,
      authTimer: undefined,
      windowAt: Date.now(),
      windowCount: 0,
      pending: [],
      busy: false,
    };
    const api = {
      receive(bytes) {
        if (stopped || !conn.alive) return;
        if (conn.busy) {
          if (conn.pending.length >= MAX_PENDING) return failConn(conn);
          const view = asBytes(bytes);
          conn.pending.push(view ? copyBytes(view) : bytes);
          return;
        }
        conn.busy = true;
        try {
          handle(conn, bytes);
          while (conn.pending.length && conn.alive && !stopped) handle(conn, conn.pending.shift());
        } catch {
          failConn(conn);
        } finally {
          conn.busy = false;
          conn.pending.length = 0;
        }
      },
      detach() {
        if (!conn.alive) return;
        if (conn.role === "host") {
          const room = conn.room;
          conn.room = null;
          dropConn(conn, false);
          if (room) endRoom(room);
          return;
        }
        if (conn.role === "guest") {
          const room = conn.room;
          const slot = conn.slot;
          conn.room = null;
          if (room && slot > 0 && room.seats[slot] === conn) room.seats[slot] = null;
          dropConn(conn, false);
          if (room && !room.ended) notifyHostLeave(room, slot);
          return;
        }
        dropConn(conn, false);
      },
    };
    if (stopped || sockets.size >= MAX_SOCKETS) {
      conn.alive = false;
      try {
        close();
      } catch {}
      return api;
    }
    sockets.add(conn);
    conn.authTimer = arm(setTimeout(() => {
      conn.authTimer = undefined;
      if (!conn.alive || conn.role) return;
      dropConn(conn, true);
    }, AUTH_MS));
    return api;
  }

  function stop() {
    if (stopped) return;
    stopped = true;
    const open = [...rooms.values()];
    for (const room of open) endRoom(room);
    for (const conn of [...sockets]) dropConn(conn, true);
  }

  return { attach, stop };
}

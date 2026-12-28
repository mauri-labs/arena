// Unrated peer-host sequencer. The caller owns every transport. This module
// authenticates tickets, sequences 60 Hz steps, and performs no network IO.

import { duelClock } from "./duel-clock.js";
import { WireCodec } from "./match-v1.js";
import { GRID_SCHEMA, validInput } from "./grid.js";

const MIN_COUNT = 2, MAX_COUNT = 8;
const AUTH_MS = 5000, START_MS = 300000;
const MAX_IN = 16384, MAX_OUT = 16384;
const MAX_FRAMES = 120, FRAME_WINDOW_MS = 1000;
const MAX_PENDING = 16, MAX_ATTACH = 16;
const MAX_TICKET = 256, MAX_ID = 128, MAX_TICK = 108000;

function validId(value) {
  return typeof value === "string" && value.length > 0 && value.length <= MAX_ID &&
    !/[\u0000-\u001f\u007f]/.test(value);
}

function validTicket(value) {
  return typeof value === "string" && value.length > 0 && value.length <= MAX_TICKET;
}

function validCount(n) {
  return Number.isSafeInteger(n) && n >= MIN_COUNT && n <= MAX_COUNT;
}

function asBytes(data) {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  return null;
}

function copyPacket(data) {
  const bytes = asBytes(data);
  return bytes ? bytes.slice() : data;
}

function schemaCopy() {
  const copy = {};
  for (const [name, record] of Object.entries(GRID_SCHEMA)) {
    copy[name] = {};
    for (const [key, spec] of Object.entries(record)) copy[name][key] = [spec[0], spec[1]];
  }
  return copy;
}

function copyAxes(held, count) {
  return held.slice(0, 4 * count);
}

export function peerRoom({ count, release, room, tickets, sharedTicket, onStart, onEnd } = {}) {
  if (!validCount(count) || !validId(release) || !validId(room) || !Array.isArray(tickets) ||
      tickets.length !== count || (onEnd != null && typeof onEnd !== "function"))
    throw TypeError("Invalid peer room");
  const grants = tickets.map((ticket) => {
    if (!validTicket(ticket)) throw TypeError("Invalid peer room");
    return ticket;
  });
  if (sharedTicket !== undefined && (!validTicket(sharedTicket) || grants.includes(sharedTicket))) throw TypeError("Invalid shared grant");
  if (new Set(grants).size !== count) throw TypeError("Invalid peer room");

  const seats = Array(count).fill(null);
  const held = Array(4 * count).fill(0);
  const live = new Set();
  let ended = false, started = false, tick = 0;
  let startTimer, lease, owner = 0, since, lastStep;
  // The admission endpoint stays fixed. Only the elected clock can sequence
  // commands. Per-seat version queues fence stale or fabricated inputs.
  const changes = Array.from({ length: count }, () => []);
  function leaseClock() {
    clearTimeout(lease);
    lease = setTimeout(reclaim, 700);
  }
  function announce() {
    for (const conn of seats) {
      if (!transmit(conn, {type:"signal",signal:"owner",seat:owner,tick})) return finish();
    }
  }
  function reclaim() {
    if (ended || !owner) return;
    owner = 0;
    clearTimeout(lease);
    announce();
    if (!ended) clock.start();
  }
  function forward(seat) {
    const axes = held.slice(seat * 4, seat * 4 + 4);
    const version = seats[seat].seq;
    const queue = changes[seat];
    if (queue.length >= 96) return reclaim();
    queue.push({ version, axes });
    if (!transmit(seats[owner], {type:"signal", signal:"controls",seat,seq:version,view:{axes}})) reclaim();
  }
  function delegated(message) {
    const versions = message.view?.axes;
    const now = performance.now();
    if (message.tick !== tick + 1 || !Array.isArray(versions) || versions.length !== count ||
        message.tick > (now - since) * 0.060 + 5 || now - lastStep > 700) return reclaim();
    const axes = [];
    for (let i = 0; i < count; i++) {
      const queue = changes[i];
      const index = queue.findIndex(v => v.version === versions[i]);
      if (index < 0) return reclaim();
      queue.splice(0, index);
      axes.push(...queue[0].axes);
    }
    lastStep = now;
    leaseClock();
    publish(axes);
  }

  const clock = duelClock(publish);

  function armStart() {
    if (ended || started || startTimer !== undefined) return;
    startTimer = setTimeout(() => {
      startTimer = undefined;
      if (!ended && !started) finish();
    }, START_MS);
  }

  function clearStart() {
    if (startTimer !== undefined) {
      clearTimeout(startTimer);
      startTimer = undefined;
    }
  }

  function transmit(conn, message) {
    if (ended || !conn.alive) return false;
    let bytes;
    try { bytes = conn.codec.encode(message); } catch { return false; }
    if (!bytes.length || bytes.length > MAX_OUT) return false;
    let ok;
    try { ok = conn.send(bytes); } catch { return false; }
    return ok !== false;
  }

  function drop(conn, closeSocket) {
    if (!conn.alive) return;
    conn.alive = false;
    if (conn.authTimer !== undefined) {
      clearTimeout(conn.authTimer);
      conn.authTimer = undefined;
    }
    if (conn.spamTimer !== undefined) {
      clearTimeout(conn.spamTimer);
      conn.spamTimer = undefined;
    }
    conn.pending.length = 0;
    live.delete(conn);
    if (conn.seat !== undefined && seats[conn.seat] === conn) seats[conn.seat] = null;
    if (closeSocket) try { conn.close(); } catch {}
  }

  function finish() {
    if (ended) return;
    ended = true;
    clock.stop();
    clearTimeout(lease);
    clearStart();
    for (const conn of [...live]) drop(conn, true);
    try { onEnd?.(); } catch {}
  }

  function reject(conn) {
    drop(conn, true);
  }

  function admit(conn, seat) {
    conn.admitted = true;
    conn.seat = seat;
    seats[seat] = conn;
    if (conn.authTimer !== undefined) {
      clearTimeout(conn.authTimer);
      conn.authTimer = undefined;
    }
    if (!transmit(conn, { type: "schema", matchId: room, release, wireSchema: schemaCopy() }) ||
        !transmit(conn, { type: "signal", matchId: room, signal: "seat", seat, tick: count })) {
      finish();
    }
  }

  function maybeStart() {
    if (ended || started) return;
    for (let i = 0; i < count; i++) {
      if (!seats[i] || !seats[i].ready) return;
    }
    started = true;
    clearStart();
    try { onStart?.(); } catch { return finish(); }
    if (seats[0].cost) {
      for (let i = 1; i < count; i++) {
        const candidate = seats[i].cost;
        if (candidate && candidate + 3 < seats[owner].cost && candidate < seats[owner].cost * 0.85) owner = i;
      }
      announce();
      if (ended) return;
    }
    if (!owner) return clock.start();
    since = lastStep = performance.now();
    leaseClock();
    for (let i = 0; i < count && owner; i++) forward(i);
  }

  function noteFrame(conn) {
    conn.frames++;
    if (conn.frames === 1) {
      conn.spamTimer = setTimeout(() => {
        conn.spamTimer = undefined;
        conn.frames = 0;
      }, FRAME_WINDOW_MS);
    }
    return conn.frames <= MAX_FRAMES + (owner && conn.seat === owner ? 75 : 0);
  }

  function applyInput(conn, message) {
    if (!conn.ready) return;
    const seq = message.seq;
    if (!Number.isSafeInteger(seq) || seq !== conn.seq + 1 || !validInput(message.payload)) return;
    conn.seq = seq;
    const p = message.payload;
    held.splice(4 * conn.seat, 4, p.steer, p.gas, p.brake, p.hand);
    if (owner) forward(conn.seat);
  }

  function handle(conn, raw) {
    if (ended || !conn.alive) return;
    const bytes = asBytes(raw);
    if (!bytes || !bytes.length || bytes.length > MAX_IN) {
      if (conn.admitted) finish();
      else reject(conn);
      return;
    }
    if (!noteFrame(conn)) {
      if (conn.admitted) finish();
      else reject(conn);
      return;
    }
    let message;
    try { message = conn.codec.decode(bytes); } catch {
      if (conn.admitted) finish();
      else reject(conn);
      return;
    }
    if (!conn.admitted) {
      if (message.type !== "auth" || message.protocol !== 1 || !validTicket(message.ticket)) {
        reject(conn);
        return;
      }
      const seat = message.ticket === sharedTicket && !conn.local
        ? seats.findIndex((v, i) => i > 0 && v === null)
        : grants.indexOf(message.ticket);
      if (seat < 0 || seats[seat] || (seat === 0 && conn.local !== true)) {
        reject(conn);
        return;
      }
      admit(conn, seat);
      return;
    }
    if (message.matchId != null && message.matchId !== room) {
      finish();
      return;
    }
    if (!conn.ready && message.type === "signal" && message.signal === "sample" && !conn.sampled) {
      conn.sampled = true;
      if (!transmit(conn,{type:"signal",signal:"sample",reason:"0".repeat(8192)})) finish();
      return;
    }
    if (message.type === "signal" && message.signal === "ready") {
      if (conn.ready) return;
      if (Number.isSafeInteger(message.seq) && message.seq > 0 && message.seq <= 10000)
        conn.cost = message.seq;
      conn.ready = true;
      maybeStart();
      return;
    }
    if (message.type === "signal" && message.signal === "step") {
      if (owner && conn.seat === owner) delegated(message);
      return;
    }
    if (message.type === "input") {
      applyInput(conn, message);
      return;
    }
    if (message.type === "leave") {
      finish();
    }
  }

  function publish(ordered) {
    if (ended || !started) return false;
    if (tick >= MAX_TICK) {
      finish();
      return false;
    }
    tick++;
    const axes = ordered ?? copyAxes(held, count);
    const packet = { type: "state", matchId: room, tick, seq: tick, view: { axes } };
    for (let i = 0; i < count; i++) {
      const conn = seats[i];
      if (!conn || !transmit(conn, packet)) {
        finish();
        return false;
      }
    }
    return !ended;
  }

  armStart();

  return {
    attach({ send, close, local } = {}) {
      if (typeof send !== "function" || typeof close !== "function")
        throw TypeError("Invalid peer attach");
      const conn = {
        send, close, local: local === true, codec: new WireCodec(),
        alive: true, admitted: false, ready: false, seq: 0, frames: 0,
        pending: [], busy: false, authTimer: undefined, spamTimer: undefined,
      };
      const api = {
        receive(bytes) {
          if (ended || !conn.alive) return;
          if (conn.busy) {
            if (conn.pending.length >= MAX_PENDING) {
              if (conn.admitted) finish();
              else reject(conn);
              return;
            }
            conn.pending.push(copyPacket(bytes));
            return;
          }
          conn.busy = true;
          try {
            handle(conn, bytes);
            while (conn.pending.length && conn.alive && !ended) handle(conn, conn.pending.shift());
          } finally {
            conn.busy = false;
            conn.pending.length = 0;
          }
        },
        detach() {
          if (!conn.alive) return;
          const admitted = conn.admitted;
          drop(conn, false);
          if (admitted && !ended) finish();
        },
      };
      if (ended || live.size >= MAX_ATTACH) {
        conn.alive = false;
        try { close(); } catch {}
        return api;
      }
      live.add(conn);
      conn.authTimer = setTimeout(() => {
        conn.authTimer = undefined;
        if (!conn.alive || conn.admitted) return;
        reject(conn);
      }, AUTH_MS);
      return api;
    },
    stop() { finish(); },
  };
}

// Guest clock. Each step selects the last received version for every seat.
// No guest can supply a replacement input for another seat.
export function peerClock({count, send, scheduler}) {
  if (!validCount(count) || typeof send !== "function") throw TypeError("Invalid peer clock");
  const versions = Array(count).fill(null);
  let tick = 0, active = false;
  const clock = duelClock(() => {
    send({type:"signal", signal:"step", tick:++tick, view:{axes:versions.slice()}});
    return active;
  },scheduler);
  return {
    lead(cursor) {
      clock.stop();
      versions.fill(null);
      tick = cursor;
      active = true;
    },
    controls(seat, version) {
      if (!active || !Number.isSafeInteger(seat) || seat < 0 || seat >= count ||
          !Number.isSafeInteger(version) || version < 0 || version > 0x7fffffff ||
          (versions[seat] !== null && version !== versions[seat]+1)) return false;
      versions[seat] = version;
      if (!versions.includes(null)) clock.start();
      return true;
    },
    stop() { active = false; clock.stop(); },
  };
}

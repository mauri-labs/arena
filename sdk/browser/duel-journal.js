// Bounded two-seat duel input journal for client replay.
// Ticks are contiguous from 1. A transition is stored on the next step.

const MAX = 108000;
const CHUNK = 1024;
const STRIDE = 8;
const AXIS_KEYS = ["steer", "gas", "brake", "hand"];
const STEP_KEYS = ["tick", "a", "b"];

function keysExact(obj, keys) {
  try {
    if (!obj || typeof obj !== "object" || Array.isArray(obj)) return false;
    const got = Reflect.ownKeys(obj);
    return got.length === keys.length && keys.every((k) => Object.hasOwn(obj, k));
  } catch {
    return false;
  }
}
function axis(v, lo, hi) {
  return Number.isSafeInteger(v) && v >= lo && v <= hi;
}
function readAxes(p) {
  if (!keysExact(p, AXIS_KEYS)) return null;
  const steer = p.steer, gas = p.gas, brake = p.brake, hand = p.hand;
  if (!axis(steer, -1000, 1000) || !axis(gas, -1000, 1000) ||
      !axis(brake, 0, 1000) || !axis(hand, 0, 1000)) return null;
  return { steer, gas, brake, hand };
}
function seatOf(v) {
  return v === 0 || v === 1;
}
function packTransition(seat, returned) {
  return 1 + seat * 2 + (returned ? 1 : 0);
}
function unpackTransition(code) {
  if (code === 0) return null;
  const n = code - 1;
  return { seat: n >> 1, returned: (n & 1) === 1 };
}

export function duelJournal() {
  const axes = [];
  const marks = [];
  let length = 0;
  let valid = true;
  let pending = 0;

  function fail() {
    valid = false;
  }

  function ensure(tick) {
    const i = Math.floor((tick - 1) / CHUNK);
    if (!axes[i]) {
      axes[i] = new Int16Array(CHUNK * STRIDE);
      marks[i] = new Uint8Array(CHUNK);
    }
    return i;
  }

  function step(record) {
    if (!valid) return;
    try {
      if (!keysExact(record, STEP_KEYS)) return fail();
      const tick = record.tick;
      if (!Number.isSafeInteger(tick) || tick !== length + 1) return fail();
      if (tick > MAX) return fail();
      const a = readAxes(record.a);
      const b = readAxes(record.b);
      if (!a || !b) return fail();
      const i = ensure(tick);
      const local = (tick - 1) % CHUNK;
      const o = local * STRIDE;
      const buf = axes[i];
      buf[o] = a.steer;
      buf[o + 1] = a.gas;
      buf[o + 2] = a.brake;
      buf[o + 3] = a.hand;
      buf[o + 4] = b.steer;
      buf[o + 5] = b.gas;
      buf[o + 6] = b.brake;
      buf[o + 7] = b.hand;
      marks[i][local] = pending;
      pending = 0;
      length = tick;
    } catch {
      fail();
    }
  }

  function transition(seat, returned) {
    if (!valid) return;
    try {
      if (!seatOf(seat) || (returned !== true && returned !== false)) return fail();
      pending = packTransition(seat, returned);
    } catch {
      fail();
    }
  }

  function get(tick) {
    try {
      if (!valid || !Number.isSafeInteger(tick) || tick < 1 || tick > length) return undefined;
      const i = Math.floor((tick - 1) / CHUNK);
      const local = (tick - 1) % CHUNK;
      const o = local * STRIDE;
      const buf = axes[i];
      if (!buf) return undefined;
      return {
        tick,
        a: { steer: buf[o], gas: buf[o + 1], brake: buf[o + 2], hand: buf[o + 3] },
        b: { steer: buf[o + 4], gas: buf[o + 5], brake: buf[o + 6], hand: buf[o + 7] },
        transition: unpackTransition(marks[i][local]),
      };
    } catch {
      fail();
      return undefined;
    }
  }

  return {
    step,
    transition,
    get,
    get length() {
      return length;
    },
    get valid() {
      return valid;
    },
  };
}

// Independent Protobuf v1 replay DataChannel codec. Schema is local and
// private; peers cannot replace it. No JSON frames.
import { WireCodec } from "./match-v1.js";

const MAX_BYTES = 1024;
const MAX_STEPS = 32;
const STEP_STRIDE = 9;
const I32_MIN = -2147483648, I32_MAX = 2147483647;
const SCHEMA = Object.freeze({
  Input: Object.freeze({
    steer: Object.freeze([1, "sint32"]),
    gas: Object.freeze([2, "sint32"]),
    brake: Object.freeze([3, "uint32"]),
    hand: Object.freeze([4, "uint32"]),
  }),
  View: Object.freeze({ value: Object.freeze([1, "sint32[]"]) }),
  Result: Object.freeze({}),
});

function schemaCopy() {
  return {
    Input: {
      steer: [SCHEMA.Input.steer[0], SCHEMA.Input.steer[1]],
      gas: [SCHEMA.Input.gas[0], SCHEMA.Input.gas[1]],
      brake: [SCHEMA.Input.brake[0], SCHEMA.Input.brake[1]],
      hand: [SCHEMA.Input.hand[0], SCHEMA.Input.hand[1]],
    },
    View: { value: [SCHEMA.View.value[0], SCHEMA.View.value[1]] },
    Result: {},
  };
}
function fail() {
  throw TypeError("Invalid resume packet");
}
function check(ok) {
  if (!ok) fail();
}
function axis(v, lo, hi) {
  return Number.isSafeInteger(v) && v >= lo && v <= hi;
}
function seatOf(v) {
  return v === 0 || v === 1;
}
function cursor(v) {
  return Number.isSafeInteger(v) && v >= 1;
}
function i32(v) {
  return Number.isSafeInteger(v) && v >= I32_MIN && v <= I32_MAX;
}
function keysExact(obj, keys) {
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) return false;
  const got = Reflect.ownKeys(obj);
  return got.length === keys.length && keys.every((k) => Object.hasOwn(obj, k));
}
function keysAllowed(obj, required, optional) {
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) return false;
  const got = Reflect.ownKeys(obj);
  if (got.length < required.length || got.length > required.length + optional.length) return false;
  if (!required.every((k) => Object.hasOwn(obj, k))) return false;
  return got.every((k) => required.includes(k) || optional.includes(k));
}
function validPayload(p) {
  return keysExact(p, ["steer", "gas", "brake", "hand"]) &&
    axis(p.steer, -1000, 1000) && axis(p.gas, -1000, 1000) &&
    axis(p.brake, 0, 1000) && axis(p.hand, 0, 1000);
}
function validTransition(t) {
  if (t === null) return true;
  return keysExact(t, ["seat", "returned"]) && seatOf(t.seat) &&
    (t.returned === true || t.returned === false);
}
function validStep(step) {
  return keysAllowed(step, ["a", "b", "transition"], ["tick"]) &&
    validPayload(step.a) && validPayload(step.b) && validTransition(step.transition);
}
function validSteps(steps) {
  if (!Array.isArray(steps)) return false;
  const n = steps.length;
  if (n < 1 || n > MAX_STEPS) return false;
  const keys = Reflect.ownKeys(steps);
  if (keys.length !== n + 1) return false;
  for (let i = 0; i < n; i++) {
    if (!Object.hasOwn(steps, i) || !validStep(steps[i])) return false;
  }
  return true;
}
function copyPayload(p) {
  return { steer: p.steer, gas: p.gas, brake: p.brake, hand: p.hand };
}
function copyTransition(t) {
  return t === null ? null : { seat: t.seat, returned: t.returned };
}
function packTransition(t) {
  if (t === null) return 0;
  return 1 + t.seat * 2 + (t.returned ? 1 : 0);
}
function unpackTransition(code) {
  if (code === 0) return null;
  if (!Number.isSafeInteger(code) || code < 1 || code > 4) return undefined;
  const n = code - 1;
  return { seat: n >> 1, returned: (n & 1) === 1 };
}
function packSteps(steps) {
  const value = [];
  for (let i = 0; i < steps.length; i++) {
    const a = copyPayload(steps[i].a), b = copyPayload(steps[i].b);
    value.push(a.steer, a.gas, a.brake, a.hand, b.steer, b.gas, b.brake, b.hand, packTransition(steps[i].transition));
  }
  return value;
}
function unpackSteps(value) {
  if (!Array.isArray(value) || value.length < STEP_STRIDE || value.length > STEP_STRIDE * MAX_STEPS)
    return null;
  if (value.length % STEP_STRIDE !== 0) return null;
  const n = value.length / STEP_STRIDE;
  const keys = Reflect.ownKeys(value);
  if (keys.length !== n * STEP_STRIDE + 1) return null;
  const steps = [];
  for (let i = 0; i < n; i++) {
    const o = i * STEP_STRIDE;
    for (let k = 0; k < STEP_STRIDE; k++) {
      if (!Object.hasOwn(value, o + k) || !i32(value[o + k])) return null;
    }
    const a = { steer: value[o], gas: value[o + 1], brake: value[o + 2], hand: value[o + 3] };
    const b = { steer: value[o + 4], gas: value[o + 5], brake: value[o + 6], hand: value[o + 7] };
    const transition = unpackTransition(value[o + 8]);
    if (!validPayload(a) || !validPayload(b) || transition === undefined) return null;
    steps.push({ a, b, transition });
  }
  return steps;
}
function copySteps(steps) {
  const out = [];
  for (let i = 0; i < steps.length; i++) {
    out.push({
      a: copyPayload(steps[i].a),
      b: copyPayload(steps[i].b),
      transition: copyTransition(steps[i].transition),
    });
  }
  return out;
}
function bytesOf(data) {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data) && !(typeof DataView === "function" && data instanceof DataView))
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  return null;
}
function packetBytes(data) {
  const raw = bytesOf(data);
  check(raw && raw.byteLength > 0 && raw.byteLength <= MAX_BYTES);
  const copy = new Uint8Array(raw.byteLength);
  copy.set(raw);
  return copy;
}
function sameBytes(a, b) {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}
function pin(codec) {
  codec.schema = schemaCopy();
  codec.matchId = undefined;
  codec.round = undefined;
  return codec;
}
function boundCodec() {
  return pin(new WireCodec());
}
function frameHasOnly(frame, keys) {
  const allowed = new Set(keys);
  allowed.add("type");
  for (const k of Reflect.ownKeys(frame)) {
    if (k === "matchId" && frame.matchId === undefined) continue;
    if (!allowed.has(k)) return false;
  }
  return keys.every((k) => Object.hasOwn(frame, k));
}
function wireOf(record) {
  check(record && typeof record === "object" && !Array.isArray(record));
  if (record.type === "input") {
    check(keysExact(record, ["type", "seq", "payload"]));
    check(cursor(record.seq) && validPayload(record.payload));
    return { type: "input", seq: record.seq, payload: copyPayload(record.payload) };
  }
  if (record.type === "ack") {
    check(keysExact(record, ["type", "tick", "seq"]));
    check(cursor(record.tick) && cursor(record.seq));
    return { type: "ack", tick: record.tick, seq: record.seq };
  }
  check(record.type === "batch");
  check(keysExact(record, ["type", "seq", "tick", "steps"]));
  check(cursor(record.seq) && cursor(record.tick) && validSteps(record.steps));
  check(Number.isSafeInteger(record.tick + (record.steps.length - 1)));
  return {
    type: "state", seq: record.seq, tick: record.tick,
    view: { value: packSteps(record.steps) },
  };
}
function recordOf(frame) {
  check(frame && typeof frame === "object");
  check(frame.matchId === undefined);
  if (frame.type === "input") {
    check(frameHasOnly(frame, ["seq", "payload"]));
    check(cursor(frame.seq) && validPayload(frame.payload));
    return { type: "input", seq: frame.seq, payload: copyPayload(frame.payload) };
  }
  if (frame.type === "ack") {
    check(frameHasOnly(frame, ["tick", "seq"]));
    check(cursor(frame.tick) && cursor(frame.seq));
    return { type: "ack", tick: frame.tick, seq: frame.seq };
  }
  check(frame.type === "state");
  check(frameHasOnly(frame, ["seq", "tick", "view"]));
  check(cursor(frame.seq) && cursor(frame.tick) && keysExact(frame.view, ["value"]));
  const steps = unpackSteps(frame.view.value);
  check(steps);
  check(Number.isSafeInteger(frame.tick + (steps.length - 1)));
  return { type: "batch", seq: frame.seq, tick: frame.tick, steps: copySteps(steps) };
}

export function resumeCodec() {
  const codec = boundCodec();
  function encode(record) {
    pin(codec);
    try {
      const bytes = codec.encode(wireOf(record));
      check(bytes.length > 0 && bytes.length <= MAX_BYTES);
      return bytes;
    } finally {
      pin(codec);
    }
  }
  function decode(data) {
    const raw = packetBytes(data);
    pin(codec);
    try {
      const frame = codec.decode(raw);
      const record = recordOf(frame);
      check(sameBytes(raw, encode(record)));
      return record;
    } finally {
      pin(codec);
    }
  }
  return { encode, decode };
}

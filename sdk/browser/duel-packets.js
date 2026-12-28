// Independent Protobuf v1 peer codec for 2-seat duel packets. Schema is local
// and private; peers cannot replace it. No JSON frames.
import { WireCodec } from "./match-v1.js";

const MAX_BYTES = 1024;
const I32_MIN = -2147483648, I32_MAX = 2147483647;
const INPUT_KIND = 1, FAST_KIND = 2;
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
const CONTROL_KEYS = Object.freeze(["type", "seat", "seq", "generation", "target", "payload"]);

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
  throw TypeError("Invalid duel packet");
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
function resumeKeyOf(v) {
  return typeof v === "string" && /^[0-9a-f]{64}$/.test(v);
}
function i32(v) {
  return Number.isSafeInteger(v) && v >= I32_MIN && v <= I32_MAX;
}
function posI32(v) {
  return Number.isSafeInteger(v) && v >= 1 && v <= I32_MAX;
}
function u31(v) {
  return Number.isSafeInteger(v) && v >= 0 && v <= I32_MAX;
}
function keysExact(obj, keys) {
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) return false;
  const got = Reflect.ownKeys(obj);
  return got.length === keys.length && keys.every((k) => Object.hasOwn(obj, k));
}
function packedInts(value, n) {
  if (!Array.isArray(value) || value.length !== n) return false;
  const keys = Reflect.ownKeys(value);
  if (keys.length !== n + 1) return false;
  for (let i = 0; i < n; i++) {
    if (!Object.hasOwn(value, i) || !i32(value[i])) return false;
  }
  return true;
}
function validPayload(p) {
  return keysExact(p, ["steer", "gas", "brake", "hand"]) &&
    axis(p.steer, -1000, 1000) && axis(p.gas, -1000, 1000) &&
    axis(p.brake, 0, 1000) && axis(p.hand, 0, 1000);
}
function validAck(ack) {
  return Array.isArray(ack) && ack.length === 2 &&
    Reflect.ownKeys(ack).length === 3 &&
    Object.hasOwn(ack, 0) && Object.hasOwn(ack, 1) &&
    u31(ack[0]) && u31(ack[1]);
}
function validControl(record) {
  return keysExact(record, CONTROL_KEYS) &&
    seatOf(record.seat) && cursor(record.seq) &&
    posI32(record.generation) && posI32(record.target) &&
    validPayload(record.payload);
}
function validWork(value) {
  if (!Array.isArray(value) || value.length < 1 || value.length > 16) return false;
  for (let i = 0; i < value.length; i++) {
    if (!Object.hasOwn(value, i) || !i32(value[i])) return false;
  }
  return true;
}
function copyPayload(p) {
  return { steer: p.steer, gas: p.gas, brake: p.brake, hand: p.hand };
}
function copyAck(ack) {
  return [ack[0], ack[1]];
}
function packControl(p, generation, kind) {
  return [p.steer, p.gas, p.brake, p.hand, generation, kind];
}
function packStep(a, b, ack) {
  return [a.steer, a.gas, a.brake, a.hand, b.steer, b.gas, b.brake, b.hand, ack[0], ack[1]];
}
function unpackControl(value) {
  if (!packedInts(value, 6)) return null;
  const payload = { steer: value[0], gas: value[1], brake: value[2], hand: value[3] };
  if (!validPayload(payload) || !posI32(value[4])) return null;
  if (value[5] !== INPUT_KIND && value[5] !== FAST_KIND) return null;
  return { payload, generation: value[4], kind: value[5] };
}
function unpackStep(value) {
  if (!packedInts(value, 10)) return null;
  const a = { steer: value[0], gas: value[1], brake: value[2], hand: value[3] };
  const b = { steer: value[4], gas: value[5], brake: value[6], hand: value[7] };
  if (!validPayload(a) || !validPayload(b) || !u31(value[8]) || !u31(value[9])) return null;
  return { a, b, ack: [value[8], value[9]] };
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
  // Fresh codec and schema copy: a schema frame cannot rewrite module state.
  return pin(new WireCodec());
}
function wireOf(matchId, record) {
  check(record && typeof record === "object" && !Array.isArray(record));
  if (record.type === "input" || record.type === "fast") {
    check(validControl(record));
    const kind = record.type === "input" ? INPUT_KIND : FAST_KIND;
    return {
      type: "state", matchId, seat: record.seat, seq: record.seq, tick: record.target,
      view: { value: packControl(copyPayload(record.payload), record.generation, kind) },
    };
  }
  if (record.type === "digest") {
    check(keysExact(record, ["type","seat","seq","tick","value"]));
    check(seatOf(record.seat) && cursor(record.seq) && cursor(record.tick) &&
      record.tick % 30 === 0 && i32(record.value));
    return {type:"state",matchId,seat:record.seat,seq:record.seq,tick:record.tick,
      view:{value:[record.value]}};
  }
  if (record.type === "step") {
    check(keysExact(record, ["type", "seat", "seq", "tick", "a", "b", "ack"]));
    check(seatOf(record.seat) && cursor(record.seq) && cursor(record.tick) &&
      validPayload(record.a) && validPayload(record.b) && validAck(record.ack));
    return {
      type: "state", matchId, seat: record.seat, seq: record.seq, tick: record.tick,
      view: { value: packStep(copyPayload(record.a), copyPayload(record.b), copyAck(record.ack)) },
    };
  }
  if (record.type === "resume") {
    check(keysExact(record, ["type", "seat", "key"]));
    check(record.seat === 1 && resumeKeyOf(record.key));
    return { type: "signal", matchId, seat: 1, signal: "resume:" + record.key };
  }
  check(record.type === "work");
  check(keysExact(record, ["type", "seat", "tick", "value"]));
  check(seatOf(record.seat) && cursor(record.tick) && validWork(record.value));
  return { type: "state", matchId, seat: record.seat, tick: record.tick, view: { value: record.value.slice() } };
}
function recordOf(matchId, frame) {
  check(frame && frame.matchId === matchId);
  if (frame.type === "signal") {
    check(keysExact(frame, ["type", "matchId", "seat", "signal"]));
    check(frame.seat === 1 && typeof frame.signal === "string" && frame.signal.startsWith("resume:"));
    const key = frame.signal.slice(7);
    check(resumeKeyOf(key));
    return { type: "resume", seat: 1, key };
  }
  check(frame.type === "state");
  if (Object.hasOwn(frame, "seq")) {
    check(keysExact(frame, ["type", "matchId", "seat", "seq", "tick", "view"]));
    check(seatOf(frame.seat) && cursor(frame.seq) && keysExact(frame.view, ["value"]));
    if (packedInts(frame.view.value,1)) {
      check(cursor(frame.tick) && frame.tick % 30 === 0);
      return {type:"digest",seat:frame.seat,seq:frame.seq,tick:frame.tick,value:frame.view.value[0]};
    }
    const control = unpackControl(frame.view.value);
    if (control) {
      check(posI32(frame.tick));
      return {
        type: control.kind === INPUT_KIND ? "input" : "fast",
        seat: frame.seat, seq: frame.seq, generation: control.generation,
        target: frame.tick, payload: copyPayload(control.payload),
      };
    }
    const step = unpackStep(frame.view.value);
    check(step && cursor(frame.tick));
    return {
      type: "step", seat: frame.seat, seq: frame.seq, tick: frame.tick,
      a: step.a, b: step.b, ack: copyAck(step.ack),
    };
  }
  check(keysExact(frame, ["type", "matchId", "seat", "tick", "view"]));
  check(seatOf(frame.seat) && cursor(frame.tick) && keysExact(frame.view, ["value"]) && validWork(frame.view.value));
  return { type: "work", seat: frame.seat, tick: frame.tick, value: frame.view.value.slice() };
}

export function duelPackets(matchId) {
  check(typeof matchId === "string" && matchId.length > 0);
  const id = matchId;
  const codec = boundCodec();
  function encode(record) {
    pin(codec);
    try {
      const bytes = codec.encode(wireOf(id, record));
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
      const record = recordOf(id, frame);
      check(sameBytes(raw, encode(record)));
      return record;
    } finally {
      pin(codec);
    }
  }
  return { encode, decode };
}

import test from "node:test";
import assert from "node:assert/strict";
import { WireCodec } from "./match-v1.js";
import { duelPackets } from "./duel-packets.js";

const MATCH = "m1";
const GO = { steer: 10, gas: 20, brake: 0, hand: 0 };
const SCHEMA = {
  Input: { steer: [1, "sint32"], gas: [2, "sint32"], brake: [3, "uint32"], hand: [4, "uint32"] },
  View: { value: [1, "sint32[]"] },
  Result: {},
};
const I32_MAX = 2147483647;

function peer(id = MATCH) {
  return duelPackets(id);
}
function primed(id = MATCH) {
  const codec = new WireCodec();
  codec.schema = {
    Input: { steer: [1, "sint32"], gas: [2, "sint32"], brake: [3, "uint32"], hand: [4, "uint32"] },
    View: { value: [1, "sint32[]"] },
    Result: {},
  };
  codec.matchId = id;
  return codec;
}
function control(type, extra = {}) {
  return { type, seat: 0, seq: 1, generation: 1, target: 2, payload: { ...GO }, ...extra };
}
function step(extra = {}) {
  return {
    type: "step", seat: 0, seq: 1, tick: 1, a: { ...GO }, b: { ...GO }, ack: [0, 0],
    ...extra,
  };
}

test("roundtrip input, fast, work and step records on protobuf", () => {
  const packets = peer();
  const input = control("input");
  const fast = control("fast", { seat: 1, seq: 2, generation: 3, target: 4 });
  const work = { type: "work", seat: 1, tick: 2, value: [0, -1, 2147483647, -2147483648] };
  const paired = {
    type: "step", seat: 0, seq: 3, tick: 4,
    a: { ...GO },
    b: { steer: -10, gas: 5, brake: 100, hand: 0 },
    ack: [7, 8],
  };
  const inputBytes = packets.encode(input);
  const fastBytes = packets.encode(fast);
  const workBytes = packets.encode(work);
  const stepBytes = packets.encode(paired);
  assert.ok(inputBytes instanceof Uint8Array);
  assert.ok(fastBytes instanceof Uint8Array);
  assert.ok(workBytes instanceof Uint8Array);
  assert.ok(stepBytes instanceof Uint8Array);
  assert.ok(inputBytes.length > 0 && inputBytes.length <= 1024);
  assert.ok(fastBytes.length > 0 && fastBytes.length <= 1024);
  assert.ok(workBytes.length > 0 && workBytes.length <= 1024);
  assert.ok(stepBytes.length > 0 && stepBytes.length <= 1024);
  assert.notEqual(inputBytes[0], 0x7b);
  assert.notEqual(fastBytes[0], 0x7b);
  assert.notEqual(stepBytes[0], 0x7b);
  assert.deepEqual(packets.decode(inputBytes), input);
  assert.deepEqual(packets.decode(fastBytes), fast);
  assert.deepEqual(packets.decode(workBytes), work);
  assert.deepEqual(packets.decode(stepBytes), paired);
  assert.deepEqual(packets.decode(inputBytes.buffer.slice(inputBytes.byteOffset, inputBytes.byteOffset + inputBytes.byteLength)), input);
  assert.deepEqual(packets.decode(fastBytes.buffer.slice(fastBytes.byteOffset, fastBytes.byteOffset + fastBytes.byteLength)), fast);
  assert.deepEqual(packets.decode(stepBytes.buffer.slice(stepBytes.byteOffset, stepBytes.byteOffset + stepBytes.byteLength)), paired);
  const sixteen = { type: "work", seat: 0, tick: 1, value: Array.from({ length: 16 }, (_, i) => i - 8) };
  assert.deepEqual(packets.decode(packets.encode(sixteen)), sixteen);
  const sixWork = { type: "work", seat: 0, tick: 2, value: [10, 20, 0, 0, 1, 1] };
  assert.deepEqual(packets.decode(packets.encode(sixWork)), sixWork);
  assert.equal(packets.decode(packets.encode(sixWork)).type, "work");
  const eightWork = { type: "work", seat: 0, tick: 2, value: [10, 20, 0, 0, -10, 5, 100, 0] };
  assert.deepEqual(packets.decode(packets.encode(eightWork)), eightWork);
  assert.equal(packets.decode(packets.encode(eightWork)).type, "work");
  const tenWork = { type: "work", seat: 0, tick: 2, value: [10, 20, 0, 0, -10, 5, 100, 0, 1, 2] };
  assert.deepEqual(packets.decode(packets.encode(tenWork)), tenWork);
  assert.equal(packets.decode(packets.encode(tenWork)).type, "work");
  const bounds = control("input", {
    seat: 1, seq: Number.MAX_SAFE_INTEGER, generation: I32_MAX, target: I32_MAX,
    payload: { steer: -1000, gas: 1000, brake: 1000, hand: 1000 },
  });
  assert.deepEqual(packets.decode(packets.encode(bounds)), bounds);
  const fastBounds = control("fast", {
    seat: 0, seq: Number.MAX_SAFE_INTEGER, generation: 1, target: 1,
    payload: { steer: 1000, gas: -1000, brake: 0, hand: 0 },
  });
  assert.deepEqual(packets.decode(packets.encode(fastBounds)), fastBounds);
  const stepBounds = {
    type: "step", seat: 1, seq: Number.MAX_SAFE_INTEGER, tick: Number.MAX_SAFE_INTEGER,
    a: { steer: -1000, gas: 1000, brake: 1000, hand: 1000 },
    b: { steer: 1000, gas: -1000, brake: 0, hand: 0 },
    ack: [0, I32_MAX],
  };
  assert.deepEqual(packets.decode(packets.encode(stepBounds)), stepBounds);
  const decoded = packets.decode(workBytes);
  decoded.value[0] = 99;
  assert.deepEqual(packets.decode(workBytes), work);
  const decodedInput = packets.decode(inputBytes);
  decodedInput.payload.steer = 99;
  assert.deepEqual(packets.decode(inputBytes), input);
  const decodedFast = packets.decode(fastBytes);
  decodedFast.payload.gas = 99;
  assert.deepEqual(packets.decode(fastBytes), fast);
  const decodedStep = packets.decode(stepBytes);
  decodedStep.a.steer = 99;
  decodedStep.b.gas = 99;
  decodedStep.ack[0] = 99;
  assert.deepEqual(packets.decode(stepBytes), paired);
});

test("work uses state and view on the wire", () => {
  const packets = peer();
  const bytes = packets.encode({ type: "work", seat: 0, tick: 3, value: [7, -9] });
  const frame = primed().decode(bytes);
  assert.equal(frame.type, "state");
  assert.equal(frame.matchId, MATCH);
  assert.equal(frame.seat, 0);
  assert.equal(frame.tick, 3);
  assert.equal(Object.hasOwn(frame, "seq"), false);
  assert.deepEqual(frame.view, { value: [7, -9] });
});

test("input and fast use state, seq, target tick and kind on the wire", () => {
  const packets = peer();
  const inputBytes = packets.encode(control("input", {
    seat: 1, seq: 2, generation: 5, target: 6,
    payload: { steer: 1, gas: 2, brake: 3, hand: 4 },
  }));
  const inputFrame = primed().decode(inputBytes);
  assert.equal(inputFrame.type, "state");
  assert.equal(inputFrame.matchId, MATCH);
  assert.equal(inputFrame.seat, 1);
  assert.equal(inputFrame.seq, 2);
  assert.equal(inputFrame.tick, 6);
  assert.equal(Object.hasOwn(inputFrame, "payload"), false);
  assert.deepEqual(inputFrame.view, { value: [1, 2, 3, 4, 5, 1] });
  assert.equal(packets.decode(inputBytes).type, "input");
  const fastBytes = packets.encode(control("fast", {
    seat: 0, seq: 3, generation: 7, target: 8,
    payload: { steer: -1, gas: -2, brake: 3, hand: 4 },
  }));
  const fastFrame = primed().decode(fastBytes);
  assert.equal(fastFrame.type, "state");
  assert.equal(fastFrame.matchId, MATCH);
  assert.equal(fastFrame.seat, 0);
  assert.equal(fastFrame.seq, 3);
  assert.equal(fastFrame.tick, 8);
  assert.equal(Object.hasOwn(fastFrame, "payload"), false);
  assert.deepEqual(fastFrame.view, { value: [-1, -2, 3, 4, 7, 2] });
  assert.equal(packets.decode(fastBytes).type, "fast");
  assert.notDeepEqual(inputBytes, fastBytes);
});

test("step uses state, seq, eight ordered axes and two acks on the wire", () => {
  const packets = peer();
  const bytes = packets.encode({
    type: "step", seat: 1, seq: 2, tick: 5,
    a: { steer: 1, gas: 2, brake: 3, hand: 4 },
    b: { steer: -5, gas: -6, brake: 7, hand: 8 },
    ack: [9, 10],
  });
  const frame = primed().decode(bytes);
  assert.equal(frame.type, "state");
  assert.equal(frame.matchId, MATCH);
  assert.equal(frame.seat, 1);
  assert.equal(frame.seq, 2);
  assert.equal(frame.tick, 5);
  assert.equal(Object.hasOwn(frame, "payload"), false);
  assert.deepEqual(frame.view, { value: [1, 2, 3, 4, -5, -6, 7, 8, 9, 10] });
  assert.equal(packets.decode(bytes).type, "step");
});

test("binds matchId and keeps codecs isolated", () => {
  const a = peer("match-a");
  const b = peer("match-b");
  const record = control("input", { seat: 1, seq: 4 });
  const fast = control("fast", { seat: 0, seq: 5, generation: 2, target: 3 });
  const work = { type: "work", seat: 0, tick: 2, value: [3] };
  const paired = step({ seat: 1, seq: 2, tick: 3, ack: [1, 2] });
  const bytes = a.encode(record);
  const fastBytes = a.encode(fast);
  const workBytes = a.encode(work);
  const stepBytes = a.encode(paired);
  assert.deepEqual(a.decode(bytes), record);
  assert.deepEqual(a.decode(fastBytes), fast);
  assert.deepEqual(a.decode(workBytes), work);
  assert.deepEqual(a.decode(stepBytes), paired);
  assert.throws(() => b.decode(bytes));
  assert.throws(() => b.decode(fastBytes));
  assert.throws(() => b.decode(workBytes));
  assert.throws(() => b.decode(stepBytes));
  assert.throws(() => duelPackets(""));
  assert.throws(() => duelPackets());
  assert.throws(() => duelPackets(1));
});

test("rejects JSON, size, seats, cursors, axes, acks and extra fields", () => {
  const packets = peer();
  const input = control("input");
  const fast = control("fast");
  assert.throws(() => packets.decode("{\"type\":\"input\"}"));
  assert.throws(() => packets.decode(new TextEncoder().encode("{\"type\":\"input\"}")));
  assert.throws(() => packets.decode(new Uint8Array(0)));
  assert.throws(() => packets.decode(new Uint8Array(1025)));
  assert.throws(() => packets.decode({ type: "input" }));
  assert.throws(() => packets.encode());
  assert.throws(() => packets.encode(null));
  assert.throws(() => packets.encode({ ...input, seat: 2 }));
  assert.throws(() => packets.encode({ ...input, seat: -1 }));
  assert.throws(() => packets.encode({ ...input, seat: "0" }));
  assert.throws(() => packets.encode({ ...input, seq: 0 }));
  assert.throws(() => packets.encode({ ...input, seq: 1.5 }));
  assert.throws(() => packets.encode({ ...input, extra: 1 }));
  assert.throws(() => packets.encode({ type: "input", seat: 0, seq: 1, payload: { ...GO } }));
  assert.throws(() => packets.encode({ type: "input", seat: 0, seq: 1, generation: 1, payload: { ...GO } }));
  assert.throws(() => packets.encode({ type: "input", seat: 0, seq: 1, target: 1, payload: { ...GO } }));
  assert.throws(() => packets.encode({ ...input, generation: 0 }));
  assert.throws(() => packets.encode({ ...input, generation: -1 }));
  assert.throws(() => packets.encode({ ...input, generation: 1.5 }));
  assert.throws(() => packets.encode({ ...input, generation: I32_MAX + 1 }));
  assert.throws(() => packets.encode({ ...input, target: 0 }));
  assert.throws(() => packets.encode({ ...input, target: -1 }));
  assert.throws(() => packets.encode({ ...input, target: 1.5 }));
  assert.throws(() => packets.encode({ ...input, target: I32_MAX + 1 }));
  assert.throws(() => packets.encode({ type: "input", seat: 0, seq: 1, generation: 1, target: 2, payload: { steer: 0, gas: 0, brake: 0 } }));
  assert.throws(() => packets.encode({ ...input, payload: { ...GO, turbo: 1 } }));
  assert.throws(() => packets.encode({ ...input, payload: { steer: 1001, gas: 0, brake: 0, hand: 0 } }));
  assert.throws(() => packets.encode({ ...input, payload: { steer: 0, gas: -1001, brake: 0, hand: 0 } }));
  assert.throws(() => packets.encode({ ...input, payload: { steer: 0, gas: 0, brake: -1, hand: 0 } }));
  assert.throws(() => packets.encode({ ...input, payload: { steer: 0, gas: 0, brake: 0, hand: 1001 } }));
  assert.throws(() => packets.encode({ ...fast, seat: 2 }));
  assert.throws(() => packets.encode({ ...fast, seq: 0 }));
  assert.throws(() => packets.encode({ ...fast, extra: 1 }));
  assert.throws(() => packets.encode({ type: "fast", seat: 0, seq: 1, payload: { ...GO } }));
  assert.throws(() => packets.encode({ ...fast, generation: 0 }));
  assert.throws(() => packets.encode({ ...fast, target: I32_MAX + 1 }));
  assert.throws(() => packets.encode({ ...fast, payload: { steer: 1001, gas: 0, brake: 0, hand: 0 } }));
  assert.throws(() => packets.encode({ type: "work", seat: 0, tick: 0, value: [1] }));
  assert.throws(() => packets.encode({ type: "work", seat: 0, tick: 1, value: [] }));
  assert.throws(() => packets.encode({ type: "work", seat: 0, tick: 1, value: Array(17).fill(1) }));
  assert.throws(() => packets.encode({ type: "work", seat: 0, tick: 1, value: [2147483648] }));
  assert.throws(() => packets.encode({ type: "work", seat: 0, tick: 1, value: [1.5] }));
  assert.throws(() => packets.encode({ type: "work", seat: 2, tick: 1, value: [1] }));
  assert.throws(() => packets.encode({ type: "work", seat: 0, tick: 1, value: [1], extra: true }));
  assert.throws(() => packets.encode({ type: "state", seat: 0, tick: 1, view: { value: [1] } }));
  const paired = step();
  assert.throws(() => packets.encode({ ...paired, seat: 2 }));
  assert.throws(() => packets.encode({ ...paired, seat: -1 }));
  assert.throws(() => packets.encode({ ...paired, seat: "0" }));
  assert.throws(() => packets.encode({ ...paired, seq: 0 }));
  assert.throws(() => packets.encode({ ...paired, seq: -1 }));
  assert.throws(() => packets.encode({ ...paired, seq: 1.5 }));
  assert.throws(() => packets.encode({ type: "step", seat: 0, tick: 1, a: { ...GO }, b: { ...GO }, ack: [0, 0] }));
  assert.throws(() => packets.encode({ ...paired, tick: 0 }));
  assert.throws(() => packets.encode({ ...paired, tick: 1.5 }));
  assert.throws(() => packets.encode({ ...paired, extra: 1 }));
  assert.throws(() => packets.encode({ type: "step", seat: 0, seq: 1, tick: 1, a: { ...GO }, b: { ...GO } }));
  assert.throws(() => packets.encode({ type: "step", seat: 0, seq: 1, tick: 1, a: { ...GO }, ack: [0, 0] }));
  assert.throws(() => packets.encode({ type: "step", seat: 0, seq: 1, tick: 1, a: { ...GO }, b: { steer: 0, gas: 0, brake: 0 }, ack: [0, 0] }));
  assert.throws(() => packets.encode({ ...paired, a: { ...GO, turbo: 1 } }));
  assert.throws(() => packets.encode({ ...paired, a: [10, 20, 0, 0] }));
  assert.throws(() => packets.encode({ ...paired, b: null }));
  assert.throws(() => packets.encode({ ...paired, a: { steer: 1001, gas: 0, brake: 0, hand: 0 } }));
  assert.throws(() => packets.encode({ ...paired, b: { steer: 0, gas: -1001, brake: 0, hand: 0 } }));
  assert.throws(() => packets.encode({ ...paired, a: { steer: 0, gas: 0, brake: -1, hand: 0 } }));
  assert.throws(() => packets.encode({ ...paired, b: { steer: 0, gas: 0, brake: 0, hand: 1001 } }));
  assert.throws(() => packets.encode({ ...paired, ack: [0] }));
  assert.throws(() => packets.encode({ ...paired, ack: [0, 0, 0] }));
  assert.throws(() => packets.encode({ ...paired, ack: [-1, 0] }));
  assert.throws(() => packets.encode({ ...paired, ack: [0, -1] }));
  assert.throws(() => packets.encode({ ...paired, ack: [I32_MAX + 1, 0] }));
  assert.throws(() => packets.encode({ ...paired, ack: [0, 1.5] }));
  assert.throws(() => packets.encode({ ...paired, ack: { 0: 0, 1: 0 } }));
  assert.throws(() => packets.encode({ type: "step", seat: 0, seq: 1, tick: 1, a: { ...GO }, b: { ...GO }, ack: [0, 0], payload: { ...GO } }));
  assert.throws(() => packets.encode({ type: "work", seat: 0, seq: 1, tick: 1, value: [10, 20, 0, 0, 10, 20, 0, 0] }));
});

test("throws on malformed, omitted matchId and noncanonical frames", () => {
  const packets = peer();
  const bytes = packets.encode(control("input"));
  assert.throws(() => packets.decode(bytes.subarray(0, bytes.length - 1)));
  const omitted = primed();
  const stripped = omitted.encode({
    type: "state", seat: 0, seq: 1, tick: 2, view: { value: [10, 20, 0, 0, 1, 1] },
  });
  assert.throws(() => packets.decode(stripped));
  const omittedWork = primed();
  assert.throws(() => packets.decode(omittedWork.encode({
    type: "state", seat: 0, tick: 1, view: { value: [1] },
  })));
  const fastBytes = packets.encode(control("fast"));
  assert.throws(() => packets.decode("{\"type\":\"fast\"}"));
  assert.throws(() => packets.decode(new TextEncoder().encode("{\"type\":\"fast\"}")));
  assert.throws(() => packets.decode(fastBytes.subarray(0, fastBytes.length - 1)));
  const omittedFast = primed();
  assert.throws(() => packets.decode(omittedFast.encode({
    type: "state", seat: 0, seq: 1, tick: 2, view: { value: [10, 20, 0, 0, 1, 2] },
  })));
  const stepBytes = packets.encode(step({ ack: [1, 2] }));
  assert.throws(() => packets.decode("{\"type\":\"step\"}"));
  assert.throws(() => packets.decode(new TextEncoder().encode("{\"type\":\"step\"}")));
  assert.throws(() => packets.decode(stepBytes.subarray(0, stepBytes.length - 1)));
  const omittedStep = primed();
  assert.throws(() => packets.decode(omittedStep.encode({
    type: "state", seat: 0, seq: 1, tick: 1, view: { value: [10, 20, 0, 0, 10, 20, 0, 0, 1, 2] },
  })));
  const paddedStep = new Uint8Array(stepBytes.length + 2);
  paddedStep.set(stepBytes);
  paddedStep[stepBytes.length] = 0xf8;
  paddedStep[stepBytes.length + 1] = 0x01;
  assert.throws(() => packets.decode(paddedStep));
  const shortControl = primed();
  shortControl.matchId = undefined;
  assert.throws(() => packets.decode(shortControl.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 2, view: { value: [10, 20, 0, 0, 1] },
  })));
  const oldInput = primed();
  oldInput.matchId = undefined;
  assert.throws(() => packets.decode(oldInput.encode({
    type: "input", matchId: MATCH, seat: 0, seq: 1, payload: { ...GO },
  })));
  const oldStep = primed();
  oldStep.matchId = undefined;
  assert.throws(() => packets.decode(oldStep.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 1,
    view: { value: [10, 20, 0, 0, 10, 20, 0, 0] },
  })));
  const longStep = primed();
  longStep.matchId = undefined;
  assert.throws(() => packets.decode(longStep.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 1,
    view: { value: [10, 20, 0, 0, 10, 20, 0, 0, 1, 2, 3] },
  })));
  const badAxis = primed();
  badAxis.matchId = undefined;
  assert.throws(() => packets.decode(badAxis.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 2,
    view: { value: [10, 20, -1, 0, 1, 1] },
  })));
  const badKind = primed();
  badKind.matchId = undefined;
  assert.throws(() => packets.decode(badKind.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 2,
    view: { value: [10, 20, 0, 0, 1, 0] },
  })));
  const badKindHigh = primed();
  badKindHigh.matchId = undefined;
  assert.throws(() => packets.decode(badKindHigh.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 2,
    view: { value: [10, 20, 0, 0, 1, 3] },
  })));
  const zeroGen = primed();
  zeroGen.matchId = undefined;
  assert.throws(() => packets.decode(zeroGen.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 2,
    view: { value: [10, 20, 0, 0, 0, 1] },
  })));
  const wideTarget = primed();
  wideTarget.matchId = undefined;
  assert.throws(() => packets.decode(wideTarget.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: I32_MAX + 1,
    view: { value: [10, 20, 0, 0, 1, 1] },
  })));
  const zeroSeq = primed();
  zeroSeq.matchId = undefined;
  assert.throws(() => packets.decode(zeroSeq.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 0, tick: 1,
    view: { value: [10, 20, 0, 0, 10, 20, 0, 0, 1, 2] },
  })));
  const badAck = primed();
  badAck.matchId = undefined;
  assert.throws(() => packets.decode(badAck.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 1,
    view: { value: [10, 20, 0, 0, 10, 20, 0, 0, -1, 0] },
  })));
  const extraStep = primed();
  extraStep.matchId = undefined;
  assert.throws(() => packets.decode(extraStep.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 1,
    view: { value: [10, 20, 0, 0, 10, 20, 0, 0, 1, 2] },
    payload: { ...GO },
  })));
  const missingTick = primed();
  missingTick.matchId = undefined;
  assert.throws(() => packets.decode(missingTick.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1,
    view: { value: [10, 20, 0, 0, 10, 20, 0, 0, 1, 2] },
  })));
  const overlongStep = new Uint8Array(stepBytes.length + 1);
  overlongStep[0] = 0x88;
  overlongStep[1] = 0x00;
  overlongStep.set(stepBytes.subarray(1), 2);
  assert.throws(() => packets.decode(overlongStep));
  const other = primed("other");
  other.matchId = undefined;
  assert.throws(() => packets.decode(other.encode({
    type: "state", matchId: "other", seat: 0, seq: 1, tick: 2,
    view: { value: [10, 20, 0, 0, 1, 1] },
  })));
  const padded = new Uint8Array(bytes.length + 2);
  padded.set(bytes);
  padded[bytes.length] = 0xf8;
  padded[bytes.length + 1] = 0x01;
  assert.throws(() => packets.decode(padded));
  const extraWire = primed();
  extraWire.matchId = undefined;
  assert.throws(() => packets.decode(extraWire.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 2,
    view: { value: [10, 20, 0, 0, 1, 1] }, payload: { ...GO },
  })));
  const overlong = new Uint8Array(bytes.length + 1);
  overlong[0] = 0x88;
  overlong[1] = 0x00;
  overlong.set(bytes.subarray(1), 2);
  assert.throws(() => packets.decode(overlong));
});

test("peer schema frames cannot replace the local schema", () => {
  const packets = peer();
  const input = control("input");
  const bytes = packets.encode(input);
  const attacker = new WireCodec();
  const schema = attacker.encode({
    type: "schema",
    matchId: MATCH,
    release: "r1",
    wireSchema: { Input: { x: [1, "sint32"] }, View: { n: [1, "uint32"] }, Result: {} },
  });
  assert.throws(() => packets.decode(schema));
  assert.deepEqual(packets.decode(bytes), input);
  const foreign = attacker.encode({
    type: "state", matchId: MATCH, seat: 0, seq: 1, tick: 2, view: { n: 9 },
  });
  assert.throws(() => packets.decode(foreign));
  assert.deepEqual(packets.decode(bytes), input);
  const honest = new WireCodec();
  honest.encode({ type: "schema", matchId: MATCH, release: "r1", wireSchema: SCHEMA });
  assert.throws(() => packets.decode(honest.encode({
    type: "schema", matchId: MATCH, release: "r1", wireSchema: SCHEMA,
  })));
  assert.deepEqual(peer().decode(bytes), input);
});

test("only periodic committed state digests are canonical", () => {
  const packet = {type:"digest",seat:1,seq:2,tick:90,value:-231};
  const codec = peer();
  assert.deepEqual(codec.decode(codec.encode(packet)),packet);
  for(const invalid of [{tick:91},{value:2**31},{seat:2},{seq:0}])
    assert.throws(()=>codec.encode({...packet,...invalid}));
});

test("resume is a match-bound signal from seat 1 with a 64-char lowercase hex key", () => {
  const packets = peer();
  const key = "ab".repeat(32);
  const record = { type: "resume", seat: 1, key };
  const bytes = packets.encode(record);
  assert.ok(bytes instanceof Uint8Array);
  assert.ok(bytes.length > 0 && bytes.length <= 1024);
  assert.notEqual(bytes[0], 0x7b);
  assert.deepEqual(packets.decode(bytes), record);
  const frame = primed().decode(bytes);
  assert.equal(frame.type, "signal");
  assert.equal(frame.matchId, MATCH);
  assert.equal(frame.seat, 1);
  assert.equal(frame.signal, "resume:" + key);
  const decoded = packets.decode(bytes);
  decoded.key = "cd".repeat(32);
  assert.deepEqual(packets.decode(bytes), record);
  const other = peer("match-b");
  assert.deepEqual(other.decode(other.encode(record)), record);
  assert.throws(() => other.decode(bytes));
  assert.throws(() => packets.encode({ ...record, seat: 0 }));
  assert.throws(() => packets.encode({ ...record, seat: 2 }));
  assert.throws(() => packets.encode({ ...record, seat: "1" }));
  assert.throws(() => packets.encode({ type: "resume", seat: 1, key: key.toUpperCase() }));
  assert.throws(() => packets.encode({ type: "resume", seat: 1, key: key.slice(0, 63) }));
  assert.throws(() => packets.encode({ type: "resume", seat: 1, key: key + "0" }));
  assert.throws(() => packets.encode({ type: "resume", seat: 1, key: "g" + key.slice(1) }));
  assert.throws(() => packets.encode({ type: "resume", seat: 1, key: "" }));
  assert.throws(() => packets.encode({ type: "resume", seat: 1 }));
  assert.throws(() => packets.encode({ ...record, extra: 1 }));
  assert.throws(() => packets.encode({ type: "resume", key }));
  assert.throws(() => packets.encode({ type: "resume", seat: 1, key: " " + key.slice(1) }));
  assert.throws(() => packets.encode({ type: "resume", seat: 1, key: 1 }));
  assert.throws(() => packets.decode("{\"type\":\"resume\"}"));
  assert.throws(() => packets.decode(bytes.subarray(0, bytes.length - 1)));
  assert.deepEqual(packets.decode(bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength)), record);
  const wrongSeat = primed();
  wrongSeat.matchId = undefined;
  assert.throws(() => packets.decode(wrongSeat.encode({
    type: "signal", matchId: MATCH, seat: 0, signal: "resume:" + key,
  })));
  const omittedSeat = primed();
  omittedSeat.matchId = undefined;
  assert.throws(() => packets.decode(omittedSeat.encode({
    type: "signal", matchId: MATCH, signal: "resume:" + key,
  })));
  const badHex = primed();
  badHex.matchId = undefined;
  assert.throws(() => packets.decode(badHex.encode({
    type: "signal", matchId: MATCH, seat: 1, signal: "resume:" + key.toUpperCase(),
  })));
  const shortKey = primed();
  shortKey.matchId = undefined;
  assert.throws(() => packets.decode(shortKey.encode({
    type: "signal", matchId: MATCH, seat: 1, signal: "resume:" + key.slice(1),
  })));
  const otherSignal = primed();
  otherSignal.matchId = undefined;
  assert.throws(() => packets.decode(otherSignal.encode({
    type: "signal", matchId: MATCH, seat: 1, signal: "linked",
  })));
  const badPrefix = primed();
  badPrefix.matchId = undefined;
  assert.throws(() => packets.decode(badPrefix.encode({
    type: "signal", matchId: MATCH, seat: 1, signal: "Resume:" + key,
  })));
  const longSignal = primed();
  longSignal.matchId = undefined;
  assert.throws(() => packets.decode(longSignal.encode({
    type: "signal", matchId: MATCH, seat: 1, signal: "resume:" + key + "0",
  })));
  const omittedMatch = primed();
  assert.throws(() => packets.decode(omittedMatch.encode({
    type: "signal", seat: 1, signal: "resume:" + key,
  })));
  const extraWire = primed();
  extraWire.matchId = undefined;
  assert.throws(() => packets.decode(extraWire.encode({
    type: "signal", matchId: MATCH, seat: 1, signal: "resume:" + key, seq: 1,
  })));
  const foreign = primed("other");
  foreign.matchId = undefined;
  assert.throws(() => packets.decode(foreign.encode({
    type: "signal", matchId: "other", seat: 1, signal: "resume:" + key,
  })));
});

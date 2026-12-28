import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { WireCodec } from "./match-v1.js";
import { resumeCodec } from "./duel-resume-codec.js";

const GO = { steer: 10, gas: 20, brake: 0, hand: 0 };
const IDLE = { steer: 0, gas: 0, brake: 0, hand: 0 };
const SCHEMA = {
  Input: { steer: [1, "sint32"], gas: [2, "sint32"], brake: [3, "uint32"], hand: [4, "uint32"] },
  View: { value: [1, "sint32[]"] },
  Result: {},
};

function codec() {
  return resumeCodec();
}
function primed() {
  const wire = new WireCodec();
  wire.schema = {
    Input: { steer: [1, "sint32"], gas: [2, "sint32"], brake: [3, "uint32"], hand: [4, "uint32"] },
    View: { value: [1, "sint32[]"] },
    Result: {},
  };
  return wire;
}
function step(a = GO, b = IDLE, transition = null) {
  return { a: { ...a }, b: { ...b }, transition: transition === null ? null : { ...transition } };
}
function batch(overrides = {}) {
  return {
    type: "batch",
    seq: 1,
    tick: 1,
    steps: [step()],
    ...overrides,
  };
}

test("module stays independent of duel.js", () => {
  const src = readFileSync(new URL("./duel-resume-codec.js", import.meta.url), "utf8");
  assert.equal(src.includes("duel.js"), false);
  assert.match(src, /match-v1\.js/);
});

test("roundtrip input, ack and batch records on protobuf", () => {
  const packets = codec();
  const input = { type: "input", seq: 1, payload: { ...GO } };
  const ack = { type: "ack", tick: 4, seq: 2 };
  const one = batch({
    seq: 3,
    tick: 5,
    steps: [step(GO, { steer: -10, gas: 5, brake: 100, hand: 0 }, { seat: 1, returned: true })],
  });
  const inputBytes = packets.encode(input);
  const ackBytes = packets.encode(ack);
  const batchBytes = packets.encode(one);
  assert.ok(inputBytes instanceof Uint8Array);
  assert.ok(ackBytes instanceof Uint8Array);
  assert.ok(batchBytes instanceof Uint8Array);
  assert.ok(inputBytes.length > 0 && inputBytes.length <= 1024);
  assert.ok(ackBytes.length > 0 && ackBytes.length <= 1024);
  assert.ok(batchBytes.length > 0 && batchBytes.length <= 1024);
  assert.notEqual(inputBytes[0], 0x7b);
  assert.notEqual(batchBytes[0], 0x7b);
  assert.deepEqual(packets.decode(inputBytes), input);
  assert.deepEqual(packets.decode(ackBytes), ack);
  assert.deepEqual(packets.decode(batchBytes), one);
  assert.deepEqual(packets.decode(inputBytes.buffer.slice(inputBytes.byteOffset, inputBytes.byteOffset + inputBytes.byteLength)), input);
  assert.deepEqual(packets.decode(batchBytes.buffer.slice(batchBytes.byteOffset, batchBytes.byteOffset + batchBytes.byteLength)), one);
  const bounds = { type: "input", seq: Number.MAX_SAFE_INTEGER, payload: { steer: -1000, gas: 1000, brake: 1000, hand: 1000 } };
  assert.deepEqual(packets.decode(packets.encode(bounds)), bounds);
  const ackBounds = { type: "ack", tick: Number.MAX_SAFE_INTEGER, seq: Number.MAX_SAFE_INTEGER };
  assert.deepEqual(packets.decode(packets.encode(ackBounds)), ackBounds);
  const thirtyTwo = batch({
    seq: Number.MAX_SAFE_INTEGER,
    tick: 10,
    steps: Array.from({ length: 32 }, (_, i) => step(
      { steer: -1000, gas: 1000, brake: 1000, hand: 1000 },
      { steer: 1000, gas: -1000, brake: 0, hand: 0 },
      i % 5 === 0 ? null : { seat: i % 2, returned: i % 2 === 0 },
    )),
  });
  const full = packets.encode(thirtyTwo);
  assert.ok(full.length <= 1024);
  assert.deepEqual(packets.decode(full), thirtyTwo);
  const decoded = packets.decode(batchBytes);
  decoded.steps[0].a.steer = 99;
  decoded.steps[0].transition.returned = false;
  assert.deepEqual(packets.decode(batchBytes), one);
  const decodedInput = packets.decode(inputBytes);
  decodedInput.payload.gas = 99;
  assert.deepEqual(packets.decode(inputBytes), input);
});

test("optional step.tick is ignored and not restored", () => {
  const packets = codec();
  const withTick = batch({
    steps: [{ ...step(), tick: 99 }, { a: { ...IDLE }, b: { ...GO }, transition: null, tick: 1 }],
  });
  const decoded = packets.decode(packets.encode(withTick));
  assert.deepEqual(decoded, batch({
    steps: [step(), { a: { ...IDLE }, b: { ...GO }, transition: null }],
  }));
  assert.equal(Object.hasOwn(decoded.steps[0], "tick"), false);
  assert.equal(Object.hasOwn(decoded.steps[1], "tick"), false);
});

test("batch uses state, generation, first tick and packed step groups", () => {
  const packets = codec();
  const bytes = packets.encode(batch({
    seq: 4,
    tick: 7,
    steps: [
      step({ steer: 1, gas: 2, brake: 3, hand: 4 }, { steer: -5, gas: -6, brake: 7, hand: 8 }, null),
      step(IDLE, GO, { seat: 0, returned: false }),
    ],
  }));
  const frame = primed().decode(bytes);
  assert.equal(frame.type, "state");
  assert.equal(frame.seq, 4);
  assert.equal(frame.tick, 7);
  assert.equal(Object.hasOwn(frame, "payload"), false);
  assert.deepEqual(frame.view, { value: [1, 2, 3, 4, -5, -6, 7, 8, 0, 0, 0, 0, 0, 10, 20, 0, 0, 1] });
  assert.equal(packets.decode(bytes).type, "batch");
});

test("ack and input use arena ack and input frames", () => {
  const packets = codec();
  const ackBytes = packets.encode({ type: "ack", tick: 8, seq: 3 });
  const ackFrame = primed().decode(ackBytes);
  assert.equal(ackFrame.type, "ack");
  assert.equal(ackFrame.tick, 8);
  assert.equal(ackFrame.seq, 3);
  const inputBytes = packets.encode({ type: "input", seq: 6, payload: { ...GO } });
  const inputFrame = primed().decode(inputBytes);
  assert.equal(inputFrame.type, "input");
  assert.equal(inputFrame.seq, 6);
  assert.deepEqual(inputFrame.payload, GO);
  assert.equal(Object.hasOwn(inputFrame, "seat"), false);
});

test("rejects JSON, size, cursors, axes, steps and extra fields", () => {
  const packets = codec();
  const input = { type: "input", seq: 1, payload: { ...GO } };
  assert.throws(() => packets.decode("{\"type\":\"input\"}"));
  assert.throws(() => packets.decode(new TextEncoder().encode("{\"type\":\"input\"}")));
  assert.throws(() => packets.decode(new Uint8Array(0)));
  assert.throws(() => packets.decode(new Uint8Array(1025)));
  assert.throws(() => packets.decode({ type: "input" }));
  assert.throws(() => packets.decode(new DataView(new ArrayBuffer(8))));
  assert.throws(() => packets.encode());
  assert.throws(() => packets.encode(null));
  assert.throws(() => packets.encode({ ...input, seq: 0 }));
  assert.throws(() => packets.encode({ ...input, seq: 1.5 }));
  assert.throws(() => packets.encode({ ...input, extra: 1 }));
  assert.throws(() => packets.encode({ ...input, seat: 0 }));
  assert.throws(() => packets.encode({ type: "input", seq: 1, payload: { steer: 0, gas: 0, brake: 0 } }));
  assert.throws(() => packets.encode({ type: "input", seq: 1, payload: { ...GO, turbo: 1 } }));
  assert.throws(() => packets.encode({ type: "input", seq: 1, payload: { steer: 1001, gas: 0, brake: 0, hand: 0 } }));
  assert.throws(() => packets.encode({ type: "input", seq: 1, payload: { steer: 0, gas: -1001, brake: 0, hand: 0 } }));
  assert.throws(() => packets.encode({ type: "input", seq: 1, payload: { steer: 0, gas: 0, brake: -1, hand: 0 } }));
  assert.throws(() => packets.encode({ type: "input", seq: 1, payload: { steer: 0, gas: 0, brake: 0, hand: 1001 } }));
  assert.throws(() => packets.encode({ type: "ack", tick: 1, seq: 1, extra: true }));
  assert.throws(() => packets.encode({ type: "ack", tick: 0, seq: 1 }));
  assert.throws(() => packets.encode({ type: "ack", tick: 1, seq: 0 }));
  assert.throws(() => packets.encode({ type: "ack", tick: 1.5, seq: 1 }));
  assert.throws(() => packets.encode({ type: "state", seq: 1, tick: 1, view: { value: [1] } }));
  const ok = batch();
  assert.throws(() => packets.encode({ ...ok, seq: 0 }));
  assert.throws(() => packets.encode({ ...ok, seq: -1 }));
  assert.throws(() => packets.encode({ ...ok, seq: 1.5 }));
  assert.throws(() => packets.encode({ ...ok, tick: 0 }));
  assert.throws(() => packets.encode({ ...ok, tick: 1.5 }));
  assert.throws(() => packets.encode({ ...ok, extra: 1 }));
  assert.throws(() => packets.encode({ type: "batch", seq: 1, tick: 1, steps: [] }));
  assert.throws(() => packets.encode(batch({ steps: Array.from({ length: 33 }, () => step()) })));
  assert.throws(() => packets.encode(batch({ steps: [step(), , step()] })));
  assert.throws(() => packets.encode(batch({ steps: [{ a: { ...GO }, b: { ...GO } }] })));
  assert.throws(() => packets.encode(batch({ steps: [{ ...step(), extra: 1 }] })));
  assert.throws(() => packets.encode(batch({ steps: [step({ ...GO, turbo: 1 })] })));
  assert.throws(() => packets.encode(batch({ steps: [{ a: [10, 20, 0, 0], b: { ...GO }, transition: null }] })));
  assert.throws(() => packets.encode(batch({ steps: [{ a: { ...GO }, b: null, transition: null }] })));
  assert.throws(() => packets.encode(batch({ steps: [step({ steer: 1001, gas: 0, brake: 0, hand: 0 })] })));
  assert.throws(() => packets.encode(batch({ steps: [step(GO, { steer: 0, gas: -1001, brake: 0, hand: 0 })] })));
  assert.throws(() => packets.encode(batch({ steps: [step({ steer: 0, gas: 0, brake: -1, hand: 0 })] })));
  assert.throws(() => packets.encode(batch({ steps: [step(GO, { steer: 0, gas: 0, brake: 0, hand: 1001 })] })));
  assert.throws(() => packets.encode(batch({ steps: [step(GO, GO, { seat: 2, returned: false })] })));
  assert.throws(() => packets.encode(batch({ steps: [step(GO, GO, { seat: 0, returned: 1 })] })));
  assert.throws(() => packets.encode(batch({ steps: [step(GO, GO, { seat: 0 })] })));
  assert.throws(() => packets.encode(batch({ steps: [{ a: { ...GO }, b: { ...GO }, transition: undefined }] })));
  assert.throws(() => packets.encode(batch({ tick: Number.MAX_SAFE_INTEGER, steps: [step(), step()] })));
});

test("throws on malformed, schema and noncanonical frames", () => {
  const packets = codec();
  const bytes = packets.encode({ type: "input", seq: 1, payload: { ...GO } });
  assert.throws(() => packets.decode(bytes.subarray(0, bytes.length - 1)));
  const batchBytes = packets.encode(batch({ seq: 2, tick: 3, steps: [step()] }));
  assert.throws(() => packets.decode("{\"type\":\"batch\"}"));
  assert.throws(() => packets.decode(new TextEncoder().encode("{\"type\":\"batch\"}")));
  assert.throws(() => packets.decode(batchBytes.subarray(0, batchBytes.length - 1)));
  const padded = new Uint8Array(batchBytes.length + 2);
  padded.set(batchBytes);
  padded[batchBytes.length] = 0xf8;
  padded[batchBytes.length + 1] = 0x01;
  assert.throws(() => packets.decode(padded));
  const overlong = new Uint8Array(batchBytes.length + 1);
  overlong[0] = 0x88;
  overlong[1] = 0x00;
  overlong.set(batchBytes.subarray(1), 2);
  assert.throws(() => packets.decode(overlong));
  const shortPack = primed();
  assert.throws(() => packets.decode(shortPack.encode({
    type: "state", seq: 1, tick: 1, view: { value: [10, 20, 0, 0] },
  })));
  const badMark = primed();
  assert.throws(() => packets.decode(badMark.encode({
    type: "state", seq: 1, tick: 1, view: { value: [10, 20, 0, 0, 10, 20, 0, 0, 5] },
  })));
  const badAxis = primed();
  assert.throws(() => packets.decode(badAxis.encode({
    type: "state", seq: 1, tick: 1, view: { value: [10, 20, -1, 0, 10, 20, 0, 0, 0] },
  })));
  const zeroSeq = primed();
  assert.throws(() => packets.decode(zeroSeq.encode({
    type: "state", seq: 0, tick: 1, view: { value: [10, 20, 0, 0, 10, 20, 0, 0, 0] },
  })));
  const extraState = primed();
  assert.throws(() => packets.decode(extraState.encode({
    type: "state", seq: 1, tick: 1, view: { value: [10, 20, 0, 0, 10, 20, 0, 0, 0] },
    payload: { ...GO },
  })));
  const seatedInput = primed();
  assert.throws(() => packets.decode(seatedInput.encode({
    type: "input", seat: 0, seq: 1, payload: { ...GO },
  })));
  const extraAck = primed();
  assert.throws(() => packets.decode(extraAck.encode({
    type: "ack", tick: 1, seq: 1, processedAck: 1,
  })));
  const attacker = new WireCodec();
  const schema = attacker.encode({
    type: "schema",
    matchId: "m1",
    release: "r1",
    wireSchema: { Input: { x: [1, "sint32"] }, View: { n: [1, "uint32"] }, Result: {} },
  });
  assert.throws(() => packets.decode(schema));
  assert.deepEqual(packets.decode(bytes), { type: "input", seq: 1, payload: { ...GO } });
  const foreign = attacker.encode({ type: "input", matchId: "m1", seq: 1, payload: { x: 9 } });
  assert.throws(() => packets.decode(foreign));
  const honest = new WireCodec();
  honest.encode({ type: "schema", matchId: "m1", release: "r1", wireSchema: SCHEMA });
  assert.throws(() => packets.decode(honest.encode({
    type: "schema", matchId: "m1", release: "r1", wireSchema: SCHEMA,
  })));
  assert.deepEqual(codec().decode(bytes), { type: "input", seq: 1, payload: { ...GO } });
});

import test from "node:test";
import assert from "node:assert/strict";
import { InputTimeline } from "./prediction-inputs.js";

function timeline(opts = {}) {
  return new InputTimeline({ players: 2, generation: 1, ...opts });
}

function packet(seat, seq, target, payload, generation = 1) {
  return { seat, generation, seq, target, payload };
}

test("constructor requires 2..64 players and a positive generation", () => {
  assert.throws(() => new InputTimeline(), TypeError);
  assert.throws(() => new InputTimeline({ players: 1, generation: 1 }), TypeError);
  assert.throws(() => new InputTimeline({ players: 65, generation: 1 }), TypeError);
  assert.throws(() => new InputTimeline({ players: 2, generation: 0 }), TypeError);
  assert.throws(() => new InputTimeline({ players: 2, generation: 1, capacity: 0 }), TypeError);
  const four = new InputTimeline({ players: 4, generation: 3 });
  assert.equal(four.players, 4);
  assert.equal(four.generation, 3);
  assert.equal(four.capacity, 32);
  const max = new InputTimeline({ players: 64, generation: 1, capacity: 8 });
  assert.equal(max.players, 64);
  assert.equal(max.capacity, 8);
});

test("consume holds undefined until a seat applies its first due input", () => {
  const t = timeline();
  const idle = t.consume(0);
  assert.deepEqual(idle, {
    inputs: [undefined, undefined],
    ack: [0, 0],
  });
  assert.equal(Object.hasOwn(idle.inputs, 0), true);
  assert.equal(Object.hasOwn(idle.inputs, 1), true);
  idle.inputs[0] = "mutated";
  idle.ack[0] = 9;
  assert.deepEqual(t.consume(0), {
    inputs: [undefined, undefined],
    ack: [0, 0],
  });
  assert.equal(t.push(packet(0, 1, 2, "a"), 0), true);
  assert.deepEqual(t.consume(1), {
    inputs: [undefined, undefined],
    ack: [0, 0],
  });
  assert.deepEqual(t.consume(2), {
    inputs: ["a", undefined],
    ack: [1, 0],
  });
  assert.deepEqual(t.consume(3), {
    inputs: ["a", undefined],
    ack: [1, 0],
  });
});

test("loss of the next sequence blocks that seat until the gap is filled", () => {
  const t = timeline();
  assert.equal(t.push(packet(0, 2, 1, "b"), 0), true);
  assert.equal(t.push(packet(1, 1, 1, "x"), 0), true);
  assert.deepEqual(t.consume(1), {
    inputs: [undefined, "x"],
    ack: [0, 1],
  });
  assert.equal(t.push(packet(0, 1, 1, "a"), 1), true);
  assert.deepEqual(t.consume(1), {
    inputs: ["a", "x"],
    ack: [1, 1],
  });
  assert.deepEqual(t.consume(1), {
    inputs: ["b", "x"],
    ack: [2, 1],
  });
});

test("reordered arrivals apply in sequence once the missing command returns", () => {
  const t = timeline();
  assert.equal(t.push(packet(0, 3, 1, "c"), 0), true);
  assert.equal(t.push(packet(0, 1, 1, "a"), 0), true);
  assert.equal(t.push(packet(0, 2, 1, "b"), 0), true);
  assert.deepEqual(t.consume(1).inputs[0], "a");
  assert.deepEqual(t.consume(1).inputs[0], "b");
  assert.deepEqual(t.consume(1), {
    inputs: ["c", undefined],
    ack: [3, 0],
  });
});

test("duplicate packets are accepted only when the buffered command is the same", () => {
  const t = timeline();
  const first = packet(0, 1, 4, { fire: true });
  assert.equal(t.push(first, 0), true);
  assert.equal(t.push(packet(0, 1, 4, { fire: true }), 0), true);
  assert.equal(t.push(packet(0, 1, 5, { fire: true }), 0), false);
  assert.equal(t.push(packet(0, 1, 4, { fire: false }), 0), false);
  assert.deepEqual(t.consume(4), {
    inputs: [{ fire: true }, undefined],
    ack: [1, 0],
  });
});

test("stale sequences at or below ack are ignored after consume", () => {
  const t = timeline();
  assert.equal(t.push(packet(1, 1, 1, "go"), 0), true);
  t.consume(1);
  assert.equal(t.push(packet(1, 1, 1, "other"), 1), true);
  assert.equal(t.push(packet(1, 1, 9, "late"), 1), true);
  assert.deepEqual(t.consume(2), {
    inputs: [undefined, "go"],
    ack: [0, 1],
  });
});

test("gaps beyond capacity and a full window are rejected", () => {
  const t = timeline({ capacity: 2 });
  assert.equal(t.push(packet(0, 1, 1, "a"), 0), true);
  assert.equal(t.push(packet(0, 2, 1, "b"), 0), true);
  assert.equal(t.push(packet(0, 3, 1, "c"), 0), false);
  assert.equal(t.push(packet(1, 3, 1, "z"), 0), false);
  t.consume(1);
  assert.equal(t.push(packet(0, 3, 2, "c"), 1), true);
  assert.deepEqual(t.consume(1).ack, [2, 0]);
  assert.deepEqual(t.consume(2), {
    inputs: ["c", undefined],
    ack: [3, 0],
  });
});

test("targets more than 24 ticks ahead of the last commit are rejected", () => {
  const t = timeline();
  assert.equal(t.push(packet(0, 1, 24, "edge"), 0), true);
  assert.equal(t.push(packet(0, 2, 25, "far"), 0), false);
  assert.equal(t.push(packet(1, 1, 34, "ok"), 10), true);
  assert.equal(t.push(packet(1, 2, 35, "no"), 10), false);
  assert.deepEqual(t.consume(23), {
    inputs: [undefined, undefined],
    ack: [0, 0],
  });
  assert.deepEqual(t.consume(24), {
    inputs: ["edge", undefined],
    ack: [1, 0],
  });
  assert.deepEqual(t.consume(34), {
    inputs: ["edge", "ok"],
    ack: [1, 1],
  });
});

test("one consume applies at most one due command so short taps survive", () => {
  const t = timeline();
  assert.equal(t.push(packet(0, 1, 5, "down"), 4), true);
  assert.equal(t.push(packet(0, 2, 5, "up"), 4), true);
  assert.equal(t.push(packet(0, 3, 6, "idle"), 4), true);
  assert.deepEqual(t.consume(5), {
    inputs: ["down", undefined],
    ack: [1, 0],
  });
  assert.deepEqual(t.consume(5), {
    inputs: ["up", undefined],
    ack: [2, 0],
  });
  assert.deepEqual(t.consume(5), {
    inputs: ["up", undefined],
    ack: [2, 0],
  });
  assert.deepEqual(t.consume(6), {
    inputs: ["idle", undefined],
    ack: [3, 0],
  });
});

test("four or more players keep independent bounded queues", () => {
  const t = new InputTimeline({ players: 4, generation: 1, capacity: 4 });
  assert.equal(t.push(packet(0, 1, 1, "p0"), 0), true);
  assert.equal(t.push(packet(2, 1, 1, "p2"), 0), true);
  assert.equal(t.push(packet(3, 2, 1, "late"), 0), true);
  assert.equal(t.push(packet(3, 1, 1, "p3"), 0), true);
  assert.deepEqual(t.consume(1), {
    inputs: ["p0", undefined, "p2", "p3"],
    ack: [1, 0, 1, 1],
  });
  assert.deepEqual(t.consume(1), {
    inputs: ["p0", undefined, "p2", "late"],
    ack: [1, 0, 1, 2],
  });
});

test("push accepts packets that carry extra control fields", () => {
  const t = timeline();
  assert.equal(t.push({ ...packet(0, 1, 1, "a"), type: "input" }, 0), true);
  assert.equal(t.push({ ...packet(0, 1, 1, "a"), type: "fast" }, 0), true);
  assert.deepEqual(t.consume(1), {
    inputs: ["a", undefined],
    ack: [1, 0],
  });
});

test("wrong generation, seat, seq, target or tick metadata returns false", () => {
  const t = timeline();
  assert.equal(t.push(null, 0), false);
  assert.equal(t.push(packet(0, 1, 1, "a", 2), 0), false);
  assert.equal(t.push(packet(2, 1, 1, "a"), 0), false);
  assert.equal(t.push(packet(-1, 1, 1, "a"), 0), false);
  assert.equal(t.push(packet(0, 0, 1, "a"), 0), false);
  assert.equal(t.push(packet(0, 1.5, 1, "a"), 0), false);
  assert.equal(t.push(packet(0, 1, -1, "a"), 0), false);
  assert.equal(t.push(packet(0, 1, 1, "a"), -1), false);
  assert.equal(t.push(packet(0, 1, 1, "a"), 0), true);
  assert.deepEqual(t.consume(1), {
    inputs: ["a", undefined],
    ack: [1, 0],
  });
});

test("a new epoch timeline accepts only its own generation", () => {
  const first = new InputTimeline({ players: 2, generation: 1 });
  assert.equal(first.push(packet(0, 1, 1, "old", 1), 0), true);
  first.consume(1);
  const next = new InputTimeline({ players: 2, generation: 2 });
  assert.equal(next.push(packet(0, 1, 1, "old", 1), 0), false);
  assert.equal(next.push(packet(0, 1, 1, "new", 2), 0), true);
  assert.equal(next.push(packet(1, 1, 1, "peer", 2), 0), true);
  assert.deepEqual(next.consume(1), {
    inputs: ["new", "peer"],
    ack: [1, 1],
  });
  assert.deepEqual(first.consume(1), {
    inputs: ["old", undefined],
    ack: [1, 0],
  });
});

test("consume rejects a non-tick argument", () => {
  const t = timeline();
  assert.throws(() => t.consume(-1), RangeError);
  assert.throws(() => t.consume(1.2), RangeError);
});

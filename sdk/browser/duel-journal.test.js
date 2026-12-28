import test from "node:test";
import assert from "node:assert/strict";
import { duelJournal } from "./duel-journal.js";

const A = { steer: 10, gas: 20, brake: 0, hand: 0 };
const B = { steer: -10, gas: 5, brake: 100, hand: 0 };
const NEUTRAL = { steer: 0, gas: 0, brake: 0, hand: 0 };

function copy(p) {
  return { steer: p.steer, gas: p.gas, brake: p.brake, hand: p.hand };
}
function pair(tick, a = A, b = B) {
  return { tick, a: copy(a), b: copy(b) };
}
function nullPair(tick, a = A, b = B) {
  return Object.assign(Object.create(null), {
    tick,
    a: Object.assign(Object.create(null), copy(a)),
    b: Object.assign(Object.create(null), copy(b)),
  });
}

test("empty journal starts valid and only accepts tick 1", () => {
  const j = duelJournal();
  assert.equal(j.valid, true);
  assert.equal(j.length, 0);
  assert.equal(j.get(1), undefined);
  assert.equal(j.get(0), undefined);
  assert.equal(j.get(1.5), undefined);
  assert.equal(j.get("1"), undefined);
  assert.equal(j.valid, true);
  j.step(pair(1));
  assert.equal(j.valid, true);
  assert.equal(j.length, 1);
  assert.deepEqual(j.get(1), { tick: 1, a: copy(A), b: copy(B), transition: null });
});

test("records contiguous two-seat steps and copies axes", () => {
  const j = duelJournal();
  const a = copy(A), b = copy(B);
  j.step({ tick: 1, a, b });
  a.steer = 99;
  b.gas = 99;
  j.step(pair(2, { steer: -1000, gas: 1000, brake: 1000, hand: 1000 }, NEUTRAL));
  j.step(nullPair(3));
  assert.equal(j.length, 3);
  assert.equal(j.valid, true);
  assert.deepEqual(j.get(1), { tick: 1, a: copy(A), b: copy(B), transition: null });
  assert.deepEqual(j.get(2), {
    tick: 2,
    a: { steer: -1000, gas: 1000, brake: 1000, hand: 1000 },
    b: copy(NEUTRAL),
    transition: null,
  });
  assert.deepEqual(j.get(3), { tick: 3, a: copy(A), b: copy(B), transition: null });
  const got = j.get(1);
  got.a.steer = 1;
  got.b.hand = 1;
  got.transition = { seat: 0, returned: true };
  assert.deepEqual(j.get(1), { tick: 1, a: copy(A), b: copy(B), transition: null });
  assert.equal(j.get(4), undefined);
  assert.equal(j.valid, true);
});

test("snapshots axis getters once before storing", () => {
  const j = duelJournal();
  let reads = 0;
  const a = {
    get steer() {
      reads += 1;
      return reads === 1 ? 10 : 99;
    },
    gas: 20,
    brake: 0,
    hand: 0,
  };
  j.step({ tick: 1, a, b: copy(B) });
  assert.equal(j.valid, true);
  assert.equal(reads, 1);
  assert.equal(j.get(1).a.steer, 10);
});

test("transition applies to the next step for park and rejoin", () => {
  const j = duelJournal();
  j.transition(0, false);
  j.step(pair(1));
  j.step(pair(2));
  j.transition(1, true);
  j.transition(0, true);
  j.step(pair(3));
  assert.equal(j.valid, true);
  assert.equal(j.length, 3);
  assert.deepEqual(j.get(1).transition, { seat: 0, returned: false });
  assert.equal(j.get(2).transition, null);
  assert.deepEqual(j.get(3).transition, { seat: 0, returned: true });
  j.transition(1, false);
  assert.equal(j.get(4), undefined);
  j.step(pair(4));
  assert.deepEqual(j.get(4).transition, { seat: 1, returned: false });
});

test("stores every seat park and rejoin code", () => {
  const j = duelJournal();
  const marks = [
    { seat: 0, returned: false },
    { seat: 0, returned: true },
    { seat: 1, returned: false },
    { seat: 1, returned: true },
  ];
  for (let i = 0; i < marks.length; i++) {
    j.transition(marks[i].seat, marks[i].returned);
    j.step(pair(i + 1));
    assert.deepEqual(j.get(i + 1).transition, marks[i]);
  }
  assert.equal(j.valid, true);
  assert.equal(j.length, 4);
});

test("crosses lazy chunk boundaries without changing stored steps", () => {
  const j = duelJournal();
  for (let tick = 1; tick <= 1024; tick++) {
    j.step(pair(tick, { steer: tick % 2001 - 1000, gas: 0, brake: tick % 1001, hand: 0 }, NEUTRAL));
  }
  j.transition(1, true);
  j.step(pair(1025, { steer: 1025 % 2001 - 1000, gas: 0, brake: 1025 % 1001, hand: 0 }, NEUTRAL));
  assert.equal(j.valid, true);
  assert.equal(j.length, 1025);
  assert.equal(j.get(1).a.steer, 1 % 2001 - 1000);
  assert.equal(j.get(1024).a.brake, 1024 % 1001);
  assert.equal(j.get(1024).transition, null);
  assert.equal(j.get(1025).a.steer, 1025 % 2001 - 1000);
  assert.deepEqual(j.get(1025).transition, { seat: 1, returned: true });
});

test("journals stay isolated", () => {
  const a = duelJournal();
  const b = duelJournal();
  a.transition(0, false);
  a.step(pair(1));
  b.step(pair(1, NEUTRAL, NEUTRAL));
  assert.deepEqual(a.get(1).transition, { seat: 0, returned: false });
  assert.equal(b.get(1).transition, null);
  assert.deepEqual(b.get(1).a, copy(NEUTRAL));
  a.step(pair(3));
  assert.equal(a.valid, false);
  assert.equal(b.valid, true);
  assert.equal(b.length, 1);
});

test("invalid steps and transitions fail closed without throwing", () => {
  function closed(setup) {
    const j = duelJournal();
    assert.doesNotThrow(() => setup(j));
    assert.equal(j.valid, false);
    const length = j.length;
    assert.doesNotThrow(() => j.step(pair(length + 1)));
    assert.doesNotThrow(() => j.transition(0, true));
    assert.doesNotThrow(() => j.get(1));
    assert.equal(j.valid, false);
    assert.equal(j.length, length);
    assert.equal(j.get(1), undefined);
  }

  closed((j) => j.step());
  closed((j) => j.step(null));
  closed((j) => j.step(pair(0)));
  closed((j) => j.step(pair(2)));
  closed((j) => j.step({ tick: 1.5, a: copy(A), b: copy(B) }));
  closed((j) => j.step({ tick: NaN, a: copy(A), b: copy(B) }));
  closed((j) => j.step({ tick: Infinity, a: copy(A), b: copy(B) }));
  closed((j) => j.step({ tick: 1n, a: copy(A), b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: copy(A), b: copy(B), extra: 1 }));
  closed((j) => j.step({ tick: 1, a: copy(A) }));
  closed((j) => j.step({ tick: 1, a: [10, 20, 0, 0], b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: { ...copy(A), turbo: 1 }, b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: { steer: 1001, gas: 0, brake: 0, hand: 0 }, b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: { steer: 0, gas: -1001, brake: 0, hand: 0 }, b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: { steer: 0, gas: 0, brake: -1, hand: 0 }, b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: { steer: 0, gas: 0, brake: 0, hand: 1001 }, b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: { steer: 1.5, gas: 0, brake: 0, hand: 0 }, b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: { steer: NaN, gas: 0, brake: 0, hand: 0 }, b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: { steer: 0, gas: Infinity, brake: 0, hand: 0 }, b: copy(B) }));
  closed((j) => j.step({ tick: 1, a: copy(A), b: null }));
  closed((j) => j.step({
    get tick() { throw new Error("tick"); },
    a: copy(A),
    b: copy(B),
  }));
  closed((j) => j.step({
    tick: 1,
    a: { get steer() { throw new Error("steer"); }, gas: 0, brake: 0, hand: 0 },
    b: copy(B),
  }));
  closed((j) => j.step(new Proxy(pair(1), {
    ownKeys() { throw new Error("keys"); },
  })));
  closed((j) => {
    j.step(pair(1));
    j.step(pair(1));
  });
  closed((j) => {
    j.step(pair(1));
    j.step(pair(3));
  });
  closed((j) => j.transition(2, true));
  closed((j) => j.transition(-1, false));
  closed((j) => j.transition(0, 1));
  closed((j) => j.transition(0));
  closed((j) => j.transition("0", false));
  closed((j) => j.transition(0, null));
  const kept = duelJournal();
  kept.step(pair(1));
  kept.step(pair(3));
  assert.equal(kept.valid, false);
  assert.equal(kept.length, 1);
});

test("overflow at 108000 ticks fails closed", () => {
  const j = duelJournal();
  const a = copy(NEUTRAL), b = copy(NEUTRAL);
  for (let tick = 1; tick <= 107999; tick++) j.step({ tick, a, b });
  const lastA = { steer: 7, gas: -8, brake: 9, hand: 10 };
  j.transition(1, true);
  j.step({ tick: 108000, a: lastA, b });
  assert.equal(j.valid, true);
  assert.equal(j.length, 108000);
  assert.deepEqual(j.get(108000), {
    tick: 108000,
    a: copy(lastA),
    b: copy(NEUTRAL),
    transition: { seat: 1, returned: true },
  });
  assert.doesNotThrow(() => j.step({ tick: 108001, a, b }));
  assert.equal(j.valid, false);
  assert.equal(j.length, 108000);
  assert.equal(j.get(108000), undefined);
});

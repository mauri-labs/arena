import assert from "node:assert/strict";
import { test } from "node:test";
import { electGrid, makeReport } from "./grid-election.js";

function axes(tick, count) {
  return Array.from({ length: count }, (_, seat) => [
    (tick + seat) % 2001 - 1000, -(tick % 1001), seat, tick % 1001,
  ]).flat();
}

function history(first, tick, count) {
  return new Map(Array.from({ length: tick - first + 1 }, (_, offset) => {
    const at = first + offset;
    return [at, axes(at, count)];
  }));
}

function report(tick, count = 3, first = 1, digests = new Map()) {
  return makeReport({ tick, count, history: history(first, tick, count), digests });
}

function election(reports, options = {}) {
  return electGrid({
    count: 3, mask: 0b111, owner: 0, survivors: 0b110, reports: new Map(reports), ...options,
  });
}

test("elects the next clockwise surviving seat and keeps a surviving owner", () => {
  const reports = [[2, report(35)], [1, report(30)]];
  assert.deepEqual(election(reports), { owner: 1, tick: 35, rows: history(31, 35, 3) });
  assert.equal(election(reports, { owner: 2 }).owner, 2);
  assert.equal(election([[0, report(30)], [1, report(30)]], {
    owner: 2, survivors: 0b011,
  }).owner, 0);
});

test("requires strict majority and exact reports from at least two authorized seats", () => {
  const empty = report(0);
  const reports = [[1, empty], [2, empty]];
  assert.throws(() => election(reports, { count: 4, mask: 0b1111 }), /quorum/);
  assert.throws(() => election(reports, { mask: 0b011 }), /roster/);
  assert.throws(() => election([[0, empty], [2, empty]]), /coverage/);
  assert.throws(() => election([...reports, [0, empty]]), /coverage/);
  assert.throws(() => election([[0, empty]], { mask: 1, survivors: 1 }), /quorum/);
  assert.throws(() => election(reports, { survivors: 2 ** 32 + 6 }), /roster/);
});

test("accepts identical genesis reports and rejects unanchored advancement", () => {
  assert.deepEqual(election([[1, report(0)], [2, report(0)]]), {
    owner: 1, tick: 0, rows: new Map(),
  });
  assert.throws(() => election([[1, report(0)], [2, report(1)]]), /overlap/);
  assert.throws(() => election([[1, report(29)], [2, report(35, 3, 30)]]), /overlap/);
});

test("validates sparse warm history and compares every common digest", () => {
  const signed = new Map([[30, -2147483648], [60, 2147483647]]);
  const a = report(59, 3, 56, signed);
  assert.deepEqual(election([[1, a], [2, report(62, 3, 58, signed)]]).rows, history(60, 62, 3));
  assert.throws(() => election([[1, a], [2, report(62, 3, 58, new Map([[30, 0]]))]]), /digest/);
  const sparse = history(30, 39, 3);
  sparse.delete(36);
  assert.throws(() => makeReport({ tick: 39, history: sparse, digests: signed, count: 3 }), /gap/);
  sparse.delete(39);
  assert.throws(() => makeReport({ tick: 39, history: sparse, digests: signed, count: 3 }), /gap/);
  const changed = history(56, 62, 3);
  changed.get(58)[0]++;
  const conflicting = makeReport({ tick: 62, history: changed, digests: signed, count: 3 });
  assert.throws(() => election([[1, a], [2, conflicting]]), /divergent history/);
});

test("rejects oversized and malformed reports", () => {
  const good = report(34);
  const [, rows] = good.split(":");
  for (const bad of [
    "x".repeat(8201), "", "9007199254740993::", "34::", "0:" + rows + ":",
    "034:" + rows + ":", "34:" + rows + ":30=2147483648", "34:" + rows + ":30=0,30=1",
    "34:" + rows + ":29=0", "34:" + rows + ":60=0", "34:" + rows + " :",
  ]) {
    assert.throws(() => election([[1, good], [2, bad]]), TypeError);
  }
  const maxTick = Number.MAX_SAFE_INTEGER;
  assert.ok(report(maxTick, 8, maxTick - 89).length <= 8200);
  assert.deepEqual(electGrid({
    count: 8, mask: 7, owner: 0, survivors: 6,
    reports: new Map([[1, report(maxTick - 2, 8, maxTick - 89)], [2, report(maxTick, 8, maxTick - 89)]]),
  }).rows, history(maxTick - 1, maxTick, 8));
});

test("repeated migrations converge across deterministic varied journal lengths and roster shifts", () => {
  let seed = 49;
  function random(max) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed % max;
  }
  for (let pass = 0; pass < 30; pass++) {
    let mask = 255;
    let owner = random(8);
    let frontier = random(150) + 30;
    for (let migration = 0; migration < 6; migration++) {
      const survivors = mask & ~(1 << owner);
      const ticks = new Map();
      const reports = new Map();
      for (let seat = 0; seat < 8; seat++) {
        if (!(survivors & (1 << seat))) continue;
        const tick = frontier - random(9);
        ticks.set(seat, tick);
        reports.set(seat, report(tick, 8, tick - random(15) - 9));
      }
      const selected = electGrid({ count: 8, mask, owner, survivors, reports });
      const first = Math.min(...ticks.values()) + 1;
      const last = Math.max(...ticks.values());
      assert.equal(selected.tick, last);
      assert.deepEqual(selected.rows, history(first, last, 8));
      assert.ok(survivors & (1 << selected.owner));
      mask = survivors;
      owner = selected.owner;
      frontier = selected.tick + random(10) + 1;
    }
  }
});

test("allowBranches elects a 2+2 split and keeps a live owner", () => {
  const reports = new Map([[0, report(30, 4)], [1, report(35, 4)]]);
  assert.throws(() => electGrid({
    count: 4, mask: 0b1111, owner: 0, survivors: 0b0011, reports,
  }), /quorum/);
  assert.deepEqual(electGrid({
    count: 4, mask: 0b1111, owner: 0, survivors: 0b0011, reports, allowBranches: true,
  }), { owner: 0, tick: 35, rows: history(31, 35, 4) });
  assert.equal(electGrid({
    count: 4, mask: 0b1111, owner: 2, survivors: 0b1100,
    reports: new Map([[2, report(30, 4)], [3, report(30, 4)]]), allowBranches: true,
  }).owner, 2);
});

test("allowBranches elects a solo survivor without waiting on a quorum", () => {
  assert.deepEqual(electGrid({
    count: 3, mask: 0b111, owner: 0, survivors: 0b010,
    reports: new Map([[1, report(12)]]), allowBranches: true,
  }), { owner: 1, tick: 12, rows: new Map() });
  assert.throws(() => electGrid({
    count: 3, mask: 0b111, owner: 0, survivors: 0b010,
    reports: new Map([[1, report(12)]]),
  }), /quorum/);
});

test("allowBranches still rejects conflicting histories and missing coverage", () => {
  const left = report(20, 4);
  const changed = history(1, 20, 4);
  changed.get(18)[0]++;
  const conflicting = makeReport({ tick: 20, history: changed, digests: new Map(), count: 4 });
  assert.throws(() => electGrid({
    count: 4, mask: 0b1111, owner: 0, survivors: 0b0011,
    reports: new Map([[0, left], [1, conflicting]]), allowBranches: true,
  }), /divergent history/);
  assert.throws(() => electGrid({
    count: 4, mask: 0b1111, owner: 0, survivors: 0b0011,
    reports: new Map([[0, left]]), allowBranches: true,
  }), /coverage/);
});

test("allowBranches recovery keeps the surviving owner and replays the common tail", () => {
  const reports = new Map([[1, report(30)], [2, report(34)]]);
  assert.deepEqual(election(reports, { owner: 2, allowBranches: true }), {
    owner: 2, tick: 34, rows: history(31, 34, 3),
  });
});

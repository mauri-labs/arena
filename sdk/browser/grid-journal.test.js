import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { decodeGridTail, encodeGridTail } from "./grid-tail.js";
import { gridJournal } from "./grid-journal.js";

const ABSENT = [0, 0, 0, 640];

function axes(count, fill) {
  const out = [];
  for (let i = 0; i < count; i++) out.push(...(fill ? fill(i) : ABSENT));
  return out;
}

function row(count, tick) {
  return axes(count, (i) => [
    (tick + i) % 2001 - 1000,
    i % 2 ? 1000 : -1000,
    tick % 1001,
    (tick + i) % 1001,
  ]);
}

test("module stays local and encodes through grid-tail", () => {
  const src = readFileSync(new URL("./grid-journal.js", import.meta.url), "utf8");
  assert.equal(src.includes("grid.js"), false);
  assert.match(src, /from "\.\/grid-tail\.js"/);
  assert.equal(/\bfetch\b|\bWebSocket\b|\bXMLHttpRequest\b|\bRTCPeerConnection\b/.test(src), false);
});

test("rejects an invalid seat count", () => {
  for (const count of [undefined, 2, 9, 3.5, "3", null]) {
    assert.throws(() => gridJournal(count), TypeError);
  }
});

test("empty journal reports first and last as 0", () => {
  for (const count of [3, 4, 5, 6, 7, 8]) {
    const j = gridJournal(count);
    assert.equal(j.first, 0);
    assert.equal(j.last, 0);
    assert.throws(() => j.batch(1, 1), TypeError);
    assert.throws(() => j.batch(0, 0), TypeError);
  }
});

test("appends contiguous rows and copies axes", () => {
  const count = 4;
  const j = gridJournal(count);
  const firstRow = row(count, 1);
  assert.equal(j.append(1, firstRow), true);
  firstRow[0] = 99;
  assert.equal(j.first, 1);
  assert.equal(j.last, 1);
  assert.equal(j.append(2, row(count, 2)), true);
  assert.equal(j.last, 2);
  const text = j.batch(1, 2);
  assert.equal(text, encodeGridTail([row(count, 1), row(count, 2)], count));
  assert.deepEqual(decodeGridTail(text, count), [row(count, 1), row(count, 2)]);
});

test("first append may start after tick 1 for a warm journal", () => {
  const count = 3;
  const j = gridJournal(count);
  assert.equal(j.append(40, row(count, 40)), true);
  assert.equal(j.first, 40);
  assert.equal(j.last, 40);
  assert.equal(j.append(41, row(count, 41)), true);
  assert.equal(j.append(1, row(count, 1)), false);
  assert.equal(j.first, 40);
  assert.equal(j.last, 41);
  assert.deepEqual(decodeGridTail(j.batch(40, 41), count), [row(count, 40), row(count, 41)]);
  assert.throws(() => j.batch(39, 40), TypeError);
});

test("append returns false for invalid ticks, axes and gaps", () => {
  const count = 3;
  const j = gridJournal(count);
  const good = axes(count);
  assert.equal(j.append(0, good), false);
  assert.equal(j.append(1.5, good), false);
  assert.equal(j.append("1", good), false);
  assert.equal(j.append(108001, good), false);
  assert.equal(j.append(1, good.slice(0, -1)), false);
  assert.equal(j.append(1, good.concat([0])), false);
  assert.equal(j.append(1, axes(count, (i) => i === 0 ? [-1001, 0, 0, 640] : ABSENT)), false);
  assert.equal(j.append(1, axes(count, (i) => i === 0 ? [0, 1001, 0, 640] : ABSENT)), false);
  assert.equal(j.append(1, axes(count, (i) => i === 0 ? [0, 0, -1, 640] : ABSENT)), false);
  assert.equal(j.append(1, axes(count, (i) => i === 0 ? [0, 0, 0, 1001] : ABSENT)), false);
  assert.equal(j.append(1, axes(count, () => [0.5, 0, 0, 640])), false);
  assert.equal(j.append(1), false);
  assert.equal(j.append(1, null), false);
  assert.equal(j.first, 0);
  assert.equal(j.last, 0);
  assert.equal(j.append(1, good), true);
  assert.equal(j.append(1, good), false);
  assert.equal(j.append(3, good), false);
  assert.equal(j.last, 1);
  assert.equal(j.append(2, axes(count, (i) => i === 1 ? [0, 0, 0, -1] : ABSENT)), false);
  assert.equal(j.last, 1);
});

test("batch is inclusive, capped at 90 rows, and throws when missing", () => {
  const count = 5;
  const j = gridJournal(count);
  const rows = [];
  for (let tick = 1; tick <= 91; tick++) {
    const next = row(count, tick);
    rows.push(next);
    assert.equal(j.append(tick, next), true);
  }
  assert.equal(j.batch(1, 1), encodeGridTail([rows[0]], count));
  assert.equal(j.batch(2, 91), encodeGridTail(rows.slice(1), count));
  assert.equal(j.batch(1, 90), encodeGridTail(rows.slice(0, 90), count));
  assert.throws(() => j.batch(1, 91), TypeError);
  assert.throws(() => j.batch(0, 1), TypeError);
  assert.throws(() => j.batch(90, 89), TypeError);
  assert.throws(() => j.batch(92, 92), TypeError);
  assert.throws(() => j.batch(1.5, 2), TypeError);
  assert.throws(() => j.batch("1", 1), TypeError);
});

test("accepts tick 108000 and axis limits for every seat count", () => {
  for (const count of [3, 8]) {
    const j = gridJournal(count);
    const edge = axes(count, (i) => [
      i % 2 ? 1000 : -1000,
      i % 2 ? -1000 : 1000,
      0,
      1000,
    ]);
    assert.equal(j.append(108000, edge), true);
    assert.equal(j.first, 108000);
    assert.equal(j.last, 108000);
    assert.deepEqual(decodeGridTail(j.batch(108000, 108000), count), [edge]);
    assert.equal(j.append(108001, edge), false);
    assert.equal(j.last, 108000);
  }
});

test("crosses lazy chunk boundaries and isolates journals", () => {
  const count = 3;
  const a = gridJournal(count);
  const b = gridJournal(count);
  for (let tick = 1; tick <= 1025; tick++) {
    assert.equal(a.append(tick, row(count, tick)), true);
  }
  assert.equal(b.append(1024, row(count, 7)), true);
  assert.equal(a.first, 1);
  assert.equal(a.last, 1025);
  assert.deepEqual(decodeGridTail(a.batch(1024, 1025), count), [row(count, 1024), row(count, 1025)]);
  assert.deepEqual(decodeGridTail(b.batch(1024, 1024), count), [row(count, 7)]);
  a.clear();
  assert.equal(a.first, 0);
  assert.equal(a.last, 0);
  assert.throws(() => a.batch(1025, 1025), TypeError);
  assert.equal(a.append(50, row(count, 50)), true);
  assert.equal(a.first, 50);
  assert.equal(b.last, 1024);
});

test("append rejects hostile axes without throwing", () => {
  const j = gridJournal(3);
  assert.doesNotThrow(() => {
    assert.equal(j.append(1, new Proxy(axes(3), {
      get() { throw new Error("axes"); },
    })), false);
  });
  assert.equal(j.first, 0);
  assert.equal(j.append(1, axes(3)), true);
});

test("snapshots each axis once before storing", () => {
  const count = 3;
  const j = gridJournal(count);
  const base = axes(count);
  let reads = 0;
  Object.defineProperty(base, "0", {
    configurable: true,
    enumerable: true,
    get() {
      reads += 1;
      return reads === 1 ? 10 : 99;
    },
  });
  assert.equal(j.append(1, base), true);
  assert.equal(reads, 1);
  assert.equal(decodeGridTail(j.batch(1, 1), count)[0][0], 10);
  assert.equal(j.append(2, Int16Array.from(axes(count))), false);
  assert.equal(j.last, 1);
});

test("warms onto a later lazy chunk and batches across the boundary", () => {
  const count = 6;
  const j = gridJournal(count);
  assert.equal(j.append(1025, row(count, 1025)), true);
  assert.equal(j.first, 1025);
  assert.equal(j.append(1026, row(count, 1026)), true);
  assert.deepEqual(
    decodeGridTail(j.batch(1025, 1026), count),
    [row(count, 1025), row(count, 1026)],
  );
  const filled = gridJournal(count);
  for (let tick = 1; tick <= 1026; tick++) {
    assert.equal(filled.append(tick, row(count, tick)), true);
  }
  assert.deepEqual(
    decodeGridTail(filled.batch(1024, 1026), count),
    [row(count, 1024), row(count, 1025), row(count, 1026)],
  );
});

import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createSpaceCursor } from "./space-cursor.js";

const SCOPE = "space-1";

function visit(cursor, scope = SCOPE) {
  return cursor.begin(scope);
}

test("createSpaceCursor begins a visit with accept, close, snapshot and delta", () => {
  const cursor = createSpaceCursor();
  const v = visit(cursor);
  assert.equal(typeof cursor.begin, "function");
  assert.equal(typeof v.accept, "function");
  assert.equal(typeof v.close, "function");
  assert.equal(typeof v.snapshot, "function");
  assert.equal(typeof v.delta, "function");
});

test("accept strictly increases safe nonnegative ticks and allows sparse ticks", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.accept(0), true);
  assert.equal(v.accept(0), false);
  assert.equal(v.accept(4), true);
  assert.equal(v.accept(3), false);
  assert.equal(v.accept(4), false);
  assert.equal(v.accept(9), true);
  assert.equal(v.accept(Number.MAX_SAFE_INTEGER), true);
  assert.equal(v.accept(-1), false);
  assert.equal(v.accept(1.5), false);
  assert.equal(v.accept(NaN), false);
  assert.equal(v.accept(Number.MAX_SAFE_INTEGER + 1), false);
  assert.equal(v.accept("9"), false);
  assert.equal(v.accept(undefined), false);
});

test("duplicate absolute ticks are ignored on a live visit", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.accept(12), true);
  assert.equal(v.accept(12), false);
  assert.equal(v.accept(12), false);
  assert.equal(v.accept(13), true);
  assert.equal(v.accept(13), false);
});

test("a new visit invalidates old callbacks even for the same scope", () => {
  const cursor = createSpaceCursor();
  const first = visit(cursor);
  assert.equal(first.accept(1), true);
  assert.equal(first.snapshot({ epoch: 1, revision: 4 }), true);
  const second = visit(cursor);
  assert.equal(first.accept(2), false);
  assert.equal(first.snapshot({ epoch: 1, revision: 5 }), false);
  assert.equal(first.delta({ epoch: 1, base: 4, revision: 5 }), "ignore");
  assert.equal(second.accept(0), true);
  assert.equal(second.snapshot({ epoch: 1, revision: 1 }), true);
  assert.equal(second.delta({ epoch: 1, base: 1, revision: 2 }), "apply");
  const third = visit(cursor, "space-2");
  assert.equal(second.accept(1), false);
  assert.equal(second.delta({ epoch: 1, base: 2, revision: 3 }), "ignore");
  assert.equal(third.accept(0), true);
  assert.equal(third.snapshot({ epoch: 1, revision: 0 }), true);
});

test("restart after close accepts a fresh absolute tick and snapshot", () => {
  const cursor = createSpaceCursor();
  const first = visit(cursor);
  assert.equal(first.accept(7), true);
  assert.equal(first.snapshot({ epoch: 2, revision: 8 }), true);
  first.close();
  assert.equal(first.accept(8), false);
  const second = visit(cursor);
  assert.equal(second.accept(7), true);
  assert.equal(second.snapshot({ epoch: 2, revision: 8 }), true);
  assert.equal(second.delta({ epoch: 2, base: 8, revision: 9 }), "apply");
});

test("connection loss via close drops later absolute ticks and deltas", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.accept(3), true);
  assert.equal(v.snapshot({ epoch: 1, revision: 1 }), true);
  v.close();
  assert.equal(v.accept(4), false);
  assert.equal(v.snapshot({ epoch: 1, revision: 2 }), false);
  assert.equal(v.delta({ epoch: 1, base: 1, revision: 2 }), "ignore");
  v.close();
  assert.equal(v.accept(5), false);
});

test("last-event invalidation is explicit close rather than a timer", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.accept(20), true);
  assert.equal(v.snapshot({ epoch: 4, revision: 6 }), true);
  assert.equal(v.delta({ epoch: 4, base: 6, revision: 7 }), "apply");
  v.close();
  assert.equal(v.accept(21), false);
  assert.equal(v.delta({ epoch: 4, base: 7, revision: 8 }), "ignore");
  assert.equal(v.snapshot({ epoch: 4, revision: 8 }), false);
});

test("late close cannot invalidate a replacement visit", () => {
  const cursor = createSpaceCursor();
  const first = visit(cursor);
  assert.equal(first.accept(1), true);
  const second = visit(cursor);
  assert.equal(second.accept(1), true);
  first.close();
  assert.equal(second.accept(2), true);
  assert.equal(second.snapshot({ epoch: 1, revision: 3 }), true);
  assert.equal(second.delta({ epoch: 1, base: 3, revision: 4 }), "apply");
  first.close();
  assert.equal(second.accept(3), true);
});

test("revisioned deltas apply, ignore duplicates, and recover once on a gap", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.snapshot({ epoch: 1, revision: 10 }), true);
  assert.equal(v.delta({ epoch: 1, base: 10, revision: 11 }), "apply");
  assert.equal(v.delta({ epoch: 1, base: 10, revision: 11 }), "ignore");
  assert.equal(v.delta({ epoch: 1, base: 11, revision: 11 }), "ignore");
  assert.equal(v.delta({ epoch: 1, base: 11, revision: 14 }), "apply");
  assert.equal(v.delta({ epoch: 1, base: 12, revision: 15 }), "recover");
  assert.equal(v.delta({ epoch: 1, base: 14, revision: 15 }), "ignore");
  assert.equal(v.delta({ epoch: 1, base: 15, revision: 16 }), "ignore");
  assert.equal(v.snapshot({ epoch: 1, revision: 15 }), false);
  assert.equal(v.snapshot({ epoch: 1, revision: 16 }), true);
  assert.equal(v.delta({ epoch: 1, base: 16, revision: 17 }), "apply");
});

test("epoch change invalidates once and resumes only on snapshot", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.snapshot({ epoch: 1, revision: 2 }), true);
  assert.equal(v.delta({ epoch: 2, base: 2, revision: 3 }), "recover");
  assert.equal(v.delta({ epoch: 2, base: 2, revision: 3 }), "ignore");
  assert.equal(v.delta({ epoch: 1, base: 2, revision: 3 }), "ignore");
  assert.equal(v.snapshot({ epoch: 2, revision: 0 }), false);
  assert.equal(v.snapshot({ epoch: 2, revision: 3 }), true);
  assert.equal(v.delta({ epoch: 2, base: 3, revision: 4 }), "apply");
});

test("epoch-change recover ignores a snapshot that rewinds the observed epoch", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.snapshot({ epoch: 1, revision: 2 }), true);
  assert.equal(v.delta({ epoch: 2, base: 2, revision: 3 }), "recover");
  assert.equal(v.snapshot({ epoch: 1, revision: 9 }), false);
  assert.equal(v.delta({ epoch: 2, base: 2, revision: 3 }), "ignore");
  assert.equal(v.snapshot({ epoch: 2, revision: 0 }), false);
  assert.equal(v.snapshot({ epoch: 2, revision: 3 }), true);
  assert.equal(v.delta({ epoch: 2, base: 3, revision: 4 }), "apply");
});

test("snapshot cannot rewind the live epoch", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.snapshot({ epoch: 2, revision: 5 }), true);
  assert.equal(v.snapshot({ epoch: 1, revision: 99 }), false);
  assert.equal(v.snapshot({ epoch: 2, revision: 4 }), false);
  assert.equal(v.delta({ epoch: 2, base: 5, revision: 6 }), "apply");
  assert.equal(v.snapshot({ epoch: 2, revision: 6 }), false);
  assert.equal(v.snapshot({ epoch: 2, revision: 7 }), true);
  assert.equal(v.snapshot({ epoch: 3, revision: 0 }), true);
  assert.equal(v.delta({ epoch: 3, base: 0, revision: 1 }), "apply");
});

test("delta before a snapshot recovers once and waits for snapshot", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.delta({ epoch: 1, base: 0, revision: 1 }), "recover");
  assert.equal(v.delta({ epoch: 1, base: 0, revision: 1 }), "ignore");
  assert.equal(v.snapshot({ epoch: 1, revision: 0 }), false);
  assert.equal(v.snapshot({ epoch: 1, revision: 1 }), true);
  assert.equal(v.delta({ epoch: 1, base: 1, revision: 2 }), "apply");
});

test("stale epoch deltas are ignored and invalid frames do not apply", () => {
  const v = visit(createSpaceCursor());
  assert.equal(v.snapshot({ epoch: 3, revision: 1 }), true);
  assert.equal(v.delta({ epoch: 2, base: 1, revision: 2 }), "ignore");
  assert.equal(v.delta({ epoch: 3, base: 1, revision: 2 }), "apply");
  assert.equal(v.snapshot(null), false);
  assert.equal(v.snapshot({ epoch: -1, revision: 2 }), false);
  assert.equal(v.snapshot({ epoch: 3, revision: 2.5 }), false);
  assert.equal(v.delta({ epoch: 3, base: 2, revision: 1 }), "ignore");
  assert.equal(v.delta({}), "ignore");
});

test("space cursor source uses no state timers or polling", () => {
  const src = readFileSync(new URL("./space-cursor.js", import.meta.url), "utf8");
  assert.equal(/setTimeout|setInterval|setImmediate|requestAnimationFrame/.test(src), false);
  assert.equal(/\bpoll(?:ing)?\b|sleep\s*\(/.test(src), false);
});

test('a recovery snapshot must include the last known missing revision', () => {
  const v = visit(createSpaceCursor())
  assert.equal(v.snapshot({epoch:1,revision:3}),true)
  assert.equal(v.delta({epoch:1,base:4,revision:5}),'recover')
  assert.equal(v.delta({epoch:1,base:5,revision:6}),'ignore')
  assert.equal(v.snapshot({epoch:1,revision:4}),false)
  assert.equal(v.snapshot({epoch:1,revision:5}),false)
  assert.equal(v.snapshot({epoch:1,revision:6}),true)
})

test("reliable roster revisions share ticks but never rewind after a datagram", () => {
  const cursor = createSpaceCursor();
  const v = visit(cursor);
  assert.equal(v.accept(90), true);
  assert.equal(v.rows(84, 3), true);
  assert.equal(v.rows(84, 4), true);
  assert.equal(v.rows(84, 4), false);
  assert.equal(v.rows(83, 5), false);
  assert.equal(v.rows(85, 5), true);
  assert.equal(v.rows(90, 4), false);
  assert.equal(v.rows(91, NaN), false);
  assert.equal(v.rows(undefined, 6), false);
  const next = visit(cursor);
  assert.equal(v.rows(94, 6), false);
  assert.equal(next.rows(0, 0xffffffff), true);
  assert.equal(next.rows(1, 0), true);
  assert.equal(next.rows(2, 0xffffffff), false);
});

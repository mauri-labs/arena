import test from "node:test";
import assert from "node:assert/strict";
import { createCheckpointStore } from "./confirmed-checkpoint.js";

const MATCH = "match-1";
const RELEASE = "rel-1";
const D1 = "11".repeat(32);
const D2 = "22".repeat(32);
const D3 = "33".repeat(32);
const D4 = "44".repeat(32);

function store(opts = {}) {
  return createCheckpointStore({ matchId: MATCH, release: RELEASE, ...opts });
}

function snap(generation, tick, bytes, digest) {
  return { generation, tick, bytes: Uint8Array.from(bytes), digest };
}

function restoreReq(over = {}) {
  return {
    matchId: MATCH,
    release: RELEASE,
    generation: 1,
    tick: 10,
    digest: D1,
    apply() {},
    replay() {},
    ...over,
  };
}

test("constructor binds match and release and rejects invalid bounds", () => {
  assert.throws(() => createCheckpointStore(), TypeError);
  assert.throws(() => createCheckpointStore({ matchId: MATCH }), TypeError);
  assert.throws(() => createCheckpointStore({ release: RELEASE }), TypeError);
  assert.throws(() => createCheckpointStore({ matchId: "", release: RELEASE }), TypeError);
  assert.throws(() => createCheckpointStore({ matchId: MATCH, release: "" }), TypeError);
  assert.throws(() => store({ capacity: 0 }), TypeError);
  assert.throws(() => store({ capacity: 33 }), TypeError);
  assert.throws(() => store({ maxBytes: 0 }), TypeError);
  assert.throws(() => store({ maxBytes: 1048577 }), TypeError);
  const s = store();
  assert.equal(s.cursor(), null);
  assert.equal(s.latest({ generation: 1, tick: 0 }), undefined);
});

test("put copies immutable bytes and keeps a strict monotonic cursor", () => {
  const s = store({ maxBytes: 8 });
  const src = Uint8Array.of(1, 2, 3);
  assert.equal(s.put(snap(1, 0, src, D1)), true);
  src[0] = 9;
  const first = s.latest({ generation: 1, tick: 0 });
  assert.deepEqual([...first.bytes], [1, 2, 3]);
  first.bytes[0] = 7;
  assert.deepEqual([...s.latest({ generation: 1, tick: 0 }).bytes], [1, 2, 3]);
  assert.deepEqual(s.cursor(), { generation: 1, tick: 0, digest: D1 });
  assert.equal(s.put(snap(1, 0, [4], D2)), false);
  assert.equal(s.put(snap(1, 1, [4, 5], D2)), true);
  assert.equal(s.latest({ generation: 1, tick: 1 }).tick, 1);
  assert.deepEqual(s.cursor(), { generation: 1, tick: 1, digest: D2 });
});

test("put validates size, digest, ticks and generation fencing", () => {
  const s = store({ maxBytes: 4 });
  assert.equal(s.put(snap(1, 1, [1, 2, 3, 4], D1)), true);
  assert.equal(s.put({ generation: 1, tick: 2, bytes: [1], digest: D2 }), false);
  assert.equal(s.put(snap(1, 2, [1, 2, 3, 4, 5], D2)), false);
  assert.equal(s.put(snap(1, 2, [], D2)), false);
  assert.equal(s.put({ generation: 1, tick: 2, bytes: Uint8Array.of(1), digest: "zz" }), false);
  assert.equal(s.put({ generation: 1, tick: 2, bytes: Uint8Array.of(1), digest: "AA".repeat(32) }), false);
  assert.equal(s.put({ generation: 0, tick: 2, bytes: Uint8Array.of(1), digest: D2 }), false);
  assert.equal(s.put({ generation: 1, tick: -1, bytes: Uint8Array.of(1), digest: D2 }), false);
  assert.equal(s.put(snap(1, 2, [9], D2)), true);
  assert.equal(s.put(snap(2, 0, [8], D3)), true);
  assert.equal(s.latest({ generation: 1, tick: 2 }), undefined);
  assert.equal(s.latest({ generation: 2, tick: 0 }).digest, D3);
  assert.equal(s.put(snap(1, 9, [7], D4)), false);
  assert.equal(s.put(snap(2, 0, [7], D4)), false);
  assert.deepEqual(s.cursor(), { generation: 2, tick: 0, digest: D3 });
});

test("latest returns the newest local snapshot at or before the tick", () => {
  const s = store();
  assert.equal(s.put(snap(1, 5, [1], D1)), true);
  assert.equal(s.put(snap(1, 10, [2], D2)), true);
  assert.equal(s.put(snap(1, 15, [3], D3)), true);
  assert.equal(s.latest({ generation: 1, tick: 4 }), undefined);
  assert.equal(s.latest({ generation: 1, tick: 5 }).digest, D1);
  assert.equal(s.latest({ generation: 1, tick: 12 }).digest, D2);
  assert.equal(s.latest({ generation: 1, tick: 15 }).digest, D3);
  assert.equal(s.latest({ generation: 1, tick: 99 }).tick, 15);
  assert.equal(s.latest({ generation: 2, tick: 15 }), undefined);
  assert.equal(s.latest({ generation: 1 }), undefined);
});

test("capacity drops the oldest confirmed snapshot", () => {
  const s = store({ capacity: 2 });
  assert.equal(s.put(snap(1, 1, [1], D1)), true);
  assert.equal(s.put(snap(1, 2, [2], D2)), true);
  assert.equal(s.put(snap(1, 3, [3], D3)), true);
  assert.equal(s.latest({ generation: 1, tick: 1 }), undefined);
  assert.equal(s.latest({ generation: 1, tick: 2 }).digest, D2);
  assert.equal(s.latest({ generation: 1, tick: 3 }).digest, D3);
});

test("restore applies a matching local checkpoint then replays the suffix", () => {
  const s = store();
  assert.equal(s.put(snap(1, 4, [4, 4], D1)), true);
  assert.equal(s.put(snap(1, 8, [8, 8], D2)), true);
  const applied = [];
  const replayed = [];
  assert.equal(
    s.restore(
      restoreReq({
        tick: 8,
        digest: D2,
        apply(bytes) {
          applied.push([...bytes]);
          bytes[0] = 0;
        },
      }),
    ),
    true,
  );
  assert.deepEqual(applied, [[8, 8]]);
  assert.deepEqual([...s.latest({ generation: 1, tick: 8 }).bytes], [8, 8]);
  assert.equal(
    s.restore(
      restoreReq({
        tick: 11,
        digest: D2,
        apply(bytes) {
          applied.push([...bytes]);
        },
        replay(from, to) {
          replayed.push([from, to]);
        },
      }),
    ),
    true,
  );
  assert.deepEqual(applied, [[8, 8], [8, 8]]);
  assert.deepEqual(replayed, [[8, 11]]);
});

test("restore fails closed on stale identity, digest mismatch and remote bytes", () => {
  const s = store();
  assert.equal(s.put(snap(1, 4, [1], D1)), true);
  assert.equal(s.restore(restoreReq({ tick: 4, digest: D1 })), true);
  assert.equal(s.restore(restoreReq({ matchId: "other", tick: 4 })), false);
  assert.equal(s.restore(restoreReq({ release: "other", tick: 4 })), false);
  assert.equal(s.restore(restoreReq({ generation: 2, tick: 4 })), false);
  assert.equal(s.restore(restoreReq({ tick: 4, digest: D2 })), false);
  assert.equal(s.restore(restoreReq({ tick: 3, digest: D1 })), false);
  assert.equal(s.restore(restoreReq({ tick: 4, digest: D1, bytes: Uint8Array.of(9) })), false);
  assert.equal(s.restore(restoreReq({ tick: 6, digest: D1, replay: undefined })), false);
  assert.equal(
    s.restore(
      restoreReq({
        tick: 6,
        digest: D1,
        replay() {
          return false;
        },
      }),
    ),
    false,
  );
  assert.equal(
    s.restore(
      restoreReq({
        tick: 4,
        digest: D1,
        apply() {
          throw Error("apply");
        },
      }),
    ),
    false,
  );
  assert.equal(s.put(snap(2, 1, [2], D2)), true);
  assert.equal(s.restore(restoreReq({ generation: 1, tick: 4, digest: D1 })), false);
  assert.equal(s.restore(restoreReq({ generation: 2, tick: 1, digest: D2 })), true);
});

test("defaults keep three snapshots and reject trailing digest junk", () => {
  const s = store();
  assert.equal(s.put(snap(1, 1, [1], D1)), true);
  assert.equal(s.put(snap(1, 2, [2], D2)), true);
  assert.equal(s.put(snap(1, 3, [3], D3)), true);
  assert.equal(s.put(snap(1, 4, [4], D4)), true);
  assert.equal(s.latest({ generation: 1, tick: 1 }), undefined);
  assert.equal(s.latest({ generation: 1, tick: 2 }).digest, D2);
  assert.equal(s.put({ generation: 1, tick: 5, bytes: Uint8Array.of(5), digest: D1 + "\n" }), false);
  assert.deepEqual(s.cursor(), { generation: 1, tick: 4, digest: D4 });
});

test("failed puts leave the fenced cursor unchanged", () => {
  const s = store({ maxBytes: 2 });
  assert.equal(s.put(snap(1, 3, [1], D1)), true);
  assert.equal(s.put(snap(2, 0, [1, 2, 3], D2)), false);
  assert.equal(s.latest({ generation: 1, tick: 3 }).digest, D1);
  assert.deepEqual(s.cursor(), { generation: 1, tick: 3, digest: D1 });
  assert.equal(s.put(["nope"]), false);
  assert.equal(s.latest([{ generation: 1, tick: 3 }]), undefined);
});

test("restore uses only the matching local image and skips replay at the checkpoint tick", () => {
  const s = store();
  assert.equal(s.put(snap(1, 4, [4], D1)), true);
  assert.equal(s.put(snap(1, 8, [8], D2)), true);
  const applied = [];
  let replayed = 0;
  assert.equal(
    s.restore(
      restoreReq({
        tick: 8,
        digest: D2,
        apply(bytes) {
          applied.push([...bytes]);
        },
        replay() {
          replayed += 1;
        },
      }),
    ),
    true,
  );
  assert.deepEqual(applied, [[8]]);
  assert.equal(replayed, 0);
  assert.equal(
    s.restore(
      restoreReq({
        tick: 11,
        digest: D1,
        apply() {
          applied.push("stale");
        },
      }),
    ),
    false,
  );
  assert.deepEqual(applied, [[8]]);
  assert.equal(
    s.restore(
      restoreReq({
        tick: 8,
        digest: D2,
        apply() {
          return false;
        },
      }),
    ),
    false,
  );
  assert.equal(
    s.restore(
      restoreReq({
        tick: 8,
        digest: D2,
        apply() {
          return Promise.resolve();
        },
      }),
    ),
    false,
  );
});

test("capacity drop and inherited remote bytes fail restore closed", () => {
  const s = store({ capacity: 1 });
  assert.equal(s.put(snap(1, 1, [1], D1)), true);
  assert.equal(s.put(snap(1, 2, [2], D2)), true);
  assert.equal(s.restore(restoreReq({ tick: 1, digest: D1 })), false);
  const req = restoreReq({ tick: 2, digest: D2 });
  Object.setPrototypeOf(req, { bytes: Uint8Array.of(9) });
  assert.equal(s.restore(req), false);
  assert.equal(s.restore(restoreReq({ tick: 2, digest: D2 })), true);
});

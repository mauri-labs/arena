import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { WireCodec } from "./match-v1.js";

const SCHEMA = {
  Input: { x: [1, "sint32"] },
  View: { n: [1, "uint32"] },
  Result: { ok: [1, "bool"] },
};

const SCHEMA_WITH_ROUND = {
  ...SCHEMA,
  Round: { score: [1, "uint32[]"] },
};

const source =
  readFileSync(new URL("./match-v1.js", import.meta.url), "utf8") +
  "\nexport { ClientCodec };\n";
const { ClientCodec, WireCodec: WireFromTest } = await import(
  `data:text/javascript;charset=utf-8,${encodeURIComponent(source)}`
);

function seed(schema = SCHEMA) {
  const binder = new WireCodec();
  const bytes = binder.encode({
    type: "schema",
    matchId: "m",
    release: "r1",
    wireSchema: schema,
  });
  const client = new ClientCodec();
  const full = new WireCodec();
  client.decode(bytes);
  full.decode(bytes);
  return { client, full };
}

const outbound = [
  { type: "auth", ticket: "t", protocol: 1 },
  { type: "input", seq: 1, payload: { x: 3 } },
  { type: "input", seq: 2, matchId: "m", payload: { x: -1 } },
  { type: "input", seq: 3, matchId: "other", payload: { x: 0 } },
  { type: "leave" },
  { type: "leave", matchId: "m" },
  { type: "signal", signal: "ready" },
  { type: "signal", signal: "go", teamOnly: true, matchId: "m" },
  { type: "reaction", emoji: "👍" },
  { type: "reaction", emoji: "🔥", teamOnly: false, matchId: "other" },
];

test("ClientCodec stays unexported from the published module", async () => {
  const published = await import("./match-v1.js");
  assert.equal("ClientCodec" in published, false);
  assert.equal(typeof published.WireCodec, "function");
});

test("data URL test export yields ClientCodec base for WireCodec", () => {
  assert.equal(typeof ClientCodec, "function");
  assert.notEqual(ClientCodec, WireFromTest);
  assert.ok(WireFromTest.prototype instanceof ClientCodec);
});

test("client outbound encodes match full WireCodec byte-for-byte", () => {
  const { client, full } = seed();
  for (const message of outbound) {
    const a = client.encode({ ...message, payload: message.payload && { ...message.payload } });
    const b = full.encode({ ...message, payload: message.payload && { ...message.payload } });
    assert.deepEqual([...a], [...b], message.type);
  }
});

test("decode is shared: ClientCodec and WireCodec agree on inbound frames", () => {
  const binder = new WireCodec();
  const schemaBytes = binder.encode({
    type: "schema",
    matchId: "m",
    release: "r1",
    wireSchema: SCHEMA_WITH_ROUND,
  });
  const stateBytes = binder.encode({
    type: "state",
    matchId: "m",
    tick: 4,
    processedAck: 1,
    view: { n: 9, score: [1, 2] },
  });
  const finishedBytes = binder.encode({
    type: "finished",
    matchId: "m",
    status: "ok",
    result: { ok: true },
  });
  const nullFinished = binder.encode({
    type: "finished",
    matchId: "m",
    status: "draw",
    result: null,
  });

  for (const bytes of [schemaBytes, stateBytes, finishedBytes, nullFinished]) {
    const client = new ClientCodec();
    const full = new WireCodec();
    if (bytes !== schemaBytes) {
      client.decode(schemaBytes);
      full.decode(schemaBytes);
    }
    assert.deepEqual(client.decode(bytes), full.decode(bytes));
  }
});

test("WireCodec still encodes server-only frames; ClientCodec does not pack view/result", () => {
  const { full } = seed(SCHEMA_WITH_ROUND);
  const state = full.encode({
    type: "state",
    matchId: "m",
    tick: 1,
    processedAck: 0,
    view: { n: 1, score: [7] },
  });
  assert.ok(state.length > 0);

  const finished = full.encode({
    type: "finished",
    status: "ok",
    result: { ok: false },
  });
  assert.ok(finished.length > 0);

  const withNull = full.encode({
    type: "finished",
    status: "abort",
    result: null,
  });
  assert.ok(withNull.length > 0);

  const { client } = seed(SCHEMA_WITH_ROUND);
  // Client path must not apply server view/result packing; encoding a state
  // with a raw view object would throw when packing Frame bytes field.
  assert.throws(() =>
    client.encode({
      type: "state",
      matchId: "m",
      tick: 1,
      processedAck: 0,
      view: { n: 1, score: [7] },
    }),
  );
});

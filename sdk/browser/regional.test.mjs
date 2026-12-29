import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolveRegions } from "./regional.js";

const SCOPE = "region-west";
const GAME = "arena";
const RELEASE = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NOW = 1_700_000_000;
const ORIGIN_A = "https://play.example";
const ORIGIN_B = "https://west.example:8443";

const encoder = new TextEncoder();
const originalFetch = globalThis.fetch;
const originalNow = Date.now;

function hex(bytes) {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

async function sha256Hex(text) {
  const digest = await crypto.subtle.digest("SHA-256", encoder.encode(text));
  return hex(new Uint8Array(digest));
}

async function generateKeys() {
  const pair = await crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"]);
  const publicKey = hex(new Uint8Array(await crypto.subtle.exportKey("raw", pair.publicKey)));
  return { pair, publicKey };
}

function payloadBytes(overrides = {}) {
  const body = {
    scope: SCOPE,
    game: GAME,
    release: RELEASE,
    revision: 1,
    expiry: NOW + 60,
    endpoints: [ORIGIN_A, ORIGIN_B],
    ...overrides,
  };
  return encoder.encode(JSON.stringify(body));
}

async function sign(pair, payload) {
  return hex(new Uint8Array(await crypto.subtle.sign({ name: "Ed25519" }, pair.privateKey, payload)));
}

function jsonResponse(payload, signature, init = {}) {
  return new Response(payload, {
    status: init.status ?? 200,
    headers: {
      "content-type": "application/json",
      "x-mauri-regional-signature": signature,
      ...(init.headers || {}),
    },
  });
}

function directoryUrl() {
  return "https://directory.example/regions/" + crypto.randomUUID();
}

function request(url, publicKey, extra = {}) {
  return { url, publicKey, scope: SCOPE, game: GAME, release: RELEASE, ...extra };
}

test.beforeEach(() => {
  Date.now = () => NOW * 1000;
});

test.afterEach(() => {
  globalThis.fetch = originalFetch;
  Date.now = originalNow;
});

test("regional.js stays import-free", () => {
  const source = readFileSync(new URL("./regional.js", import.meta.url), "utf8");
  assert.equal(/\bimport\b/.test(source), false);
});

test("resolveRegions verifies exact bytes and returns unique https origins", async () => {
  const { pair, publicKey } = await generateKeys();
  const payload = payloadBytes();
  const signature = await sign(pair, payload);
  const url = directoryUrl();
  const calls = [];
  globalThis.fetch = async (input, init) => {
    calls.push({ input, init });
    return jsonResponse(payload, signature);
  };

  const result = await resolveRegions(request(url, publicKey));
  assert.equal(calls.length, 1);
  assert.equal(calls[0].input, url);
  assert.equal(calls[0].init.redirect, "error");
  assert.equal(calls[0].init.credentials, "omit");
  assert.equal(result.expiry, NOW + 60);
  assert.deepEqual(result.routes, [
    { origin: ORIGIN_A, id: await sha256Hex(ORIGIN_A) },
    { origin: ORIGIN_B, id: await sha256Hex(ORIGIN_B) },
  ]);
  assert.match(result.routes[0].id, /^[0-9a-f]{64}$/);
});

test("rejects reserialized payload that keeps the original signature", async () => {
  const { pair, publicKey } = await generateKeys();
  const payload = payloadBytes();
  const signature = await sign(pair, payload);
  const pretty = encoder.encode(JSON.stringify(JSON.parse(new TextDecoder().decode(payload)), null, 2));
  assert.notDeepEqual(pretty, payload);
  globalThis.fetch = async () => jsonResponse(pretty, signature);
  await assert.rejects(() => resolveRegions(request(directoryUrl(), publicKey)));
});

test("rejects tampered payload, signature, and wrong public key", async () => {
  const { pair, publicKey } = await generateKeys();
  const other = await generateKeys();
  const payload = payloadBytes();
  const signature = await sign(pair, payload);
  const tampered = payload.slice();
  tampered[tampered.length - 2] ^= 0x01;
  globalThis.fetch = async () => jsonResponse(tampered, signature);
  await assert.rejects(() => resolveRegions(request(directoryUrl(), publicKey)));

  const badSig = signature.replace(/^[0-9a-f]/, signature[0] === "a" ? "b" : "a");
  globalThis.fetch = async () => jsonResponse(payload, badSig);
  await assert.rejects(() => resolveRegions(request(directoryUrl(), publicKey)));

  globalThis.fetch = async () => jsonResponse(payload, signature);
  await assert.rejects(() => resolveRegions(request(directoryUrl(), other.publicKey)));
});

test("rejects identity mismatch, expiry, and zero revision", async () => {
  const { pair, publicKey } = await generateKeys();
  const cases = [
    payloadBytes({ scope: "other" }),
    payloadBytes({ game: "other" }),
    payloadBytes({ release: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" }),
    payloadBytes({ expiry: NOW }),
    payloadBytes({ revision: 0 }),
  ];
  for (const payload of cases) {
    const signature = await sign(pair, payload);
    globalThis.fetch = async () => jsonResponse(payload, signature);
    await assert.rejects(() => resolveRegions(request(directoryUrl(), publicKey)));
  }
});

test("rejects non-https directory urls and credentials", async () => {
  const { publicKey } = await generateKeys();
  globalThis.fetch = async () => {
    throw Error("fetch should not run");
  };
  await assert.rejects(() => resolveRegions(request("http://directory.example/regions", publicKey)));
  await assert.rejects(() =>
    resolveRegions(request("https://user:pass@directory.example/regions", publicKey)),
  );
});

test("rejects redirects and missing signatures", async () => {
  const { pair, publicKey } = await generateKeys();
  const payload = payloadBytes();
  const signature = await sign(pair, payload);
  globalThis.fetch = async (_input, init) => {
    assert.equal(init.redirect, "error");
    throw new TypeError("redirect");
  };
  await assert.rejects(() => resolveRegions(request(directoryUrl(), publicKey)));

  globalThis.fetch = async () => new Response(payload, { status: 200 });
  await assert.rejects(() => resolveRegions(request(directoryUrl(), publicKey)));
});

test("rejects oversized payloads before trusting the body", async () => {
  const { publicKey } = await generateKeys();
  const huge = new Uint8Array(16 * 1024 + 1);
  globalThis.fetch = async () =>
    new Response(huge, {
      status: 200,
      headers: {
        "content-length": String(huge.byteLength),
        "x-mauri-regional-signature": "00".repeat(64),
      },
    });
  await assert.rejects(() => resolveRegions(request(directoryUrl(), publicKey)));
});

test("rejects arbitrary endpoints, duplicates, and non-origin urls", async () => {
  const { pair, publicKey } = await generateKeys();
  const badLists = [
    ["http://play.example"],
    ["wss://play.example"],
    ["https://play.example/r"],
    ["https://user:pass@play.example"],
    ["https://play.example?x=1"],
    [ORIGIN_A, ORIGIN_A],
    [],
  ];
  for (const endpoints of badLists) {
    const payload = payloadBytes({ endpoints });
    const signature = await sign(pair, payload);
    globalThis.fetch = async () => jsonResponse(payload, signature);
    await assert.rejects(() => resolveRegions(request(directoryUrl(), publicKey)));
  }
});

test("rejects rollback on a later live fetch", async () => {
  const { pair, publicKey } = await generateKeys();
  const url = directoryUrl();
  const first = payloadBytes({ revision: 4 });
  const older = payloadBytes({ revision: 3, endpoints: [ORIGIN_A] });
  globalThis.fetch = async () => jsonResponse(first, await sign(pair, first));
  await resolveRegions(request(url, publicKey));
  globalThis.fetch = async () => jsonResponse(older, await sign(pair, older));
  await assert.rejects(() => resolveRegions(request(url, publicKey)));
});

test("uses a valid last-known-good cache when fetch fails", async () => {
  const { pair, publicKey } = await generateKeys();
  const url = directoryUrl();
  const payload = payloadBytes({ revision: 7, expiry: NOW + 30 });
  const signature = await sign(pair, payload);
  globalThis.fetch = async () => jsonResponse(payload, signature);
  const live = await resolveRegions(request(url, publicKey));

  globalThis.fetch = async () => {
    throw new TypeError("offline");
  };
  const cached = await resolveRegions(request(url, publicKey));
  assert.deepEqual(cached, live);
});

test("cache still enforces expiry and does not accept a bad live payload", async () => {
  const { pair, publicKey } = await generateKeys();
  const url = directoryUrl();
  const payload = payloadBytes({ revision: 2, expiry: NOW + 10 });
  const signature = await sign(pair, payload);
  globalThis.fetch = async () => jsonResponse(payload, signature);
  await resolveRegions(request(url, publicKey));

  Date.now = () => (NOW + 10) * 1000;
  globalThis.fetch = async () => {
    throw new TypeError("offline");
  };
  await assert.rejects(() => resolveRegions(request(url, publicKey)));

  Date.now = () => NOW * 1000;
  const tampered = payload.slice();
  tampered[0] ^= 0x01;
  globalThis.fetch = async () => jsonResponse(tampered, signature);
  await assert.rejects(() => resolveRegions(request(url, publicKey)));
});

test("does not fall back to cache after a signed rollback", async () => {
  const { pair, publicKey } = await generateKeys();
  const url = directoryUrl();
  const first = payloadBytes({ revision: 5 });
  globalThis.fetch = async () => jsonResponse(first, await sign(pair, first));
  await resolveRegions(request(url, publicKey));

  const older = payloadBytes({ revision: 4, endpoints: [ORIGIN_A] });
  globalThis.fetch = async () => jsonResponse(older, await sign(pair, older));
  await assert.rejects(() => resolveRegions(request(url, publicKey)));

  globalThis.fetch = async () => {
    throw new TypeError("offline");
  };
  const cached = await resolveRegions(request(url, publicKey));
  assert.equal(cached.routes[0].origin, ORIGIN_A);
});

test("rejects invalid public keys and identity fields before fetch", async () => {
  let fetched = 0;
  globalThis.fetch = async () => {
    fetched++;
    throw Error("fetch should not run");
  };
  await assert.rejects(() => resolveRegions(request(directoryUrl(), "zz")));
  await assert.rejects(() =>
    resolveRegions(request(directoryUrl(), "aa".repeat(32), { scope: "" })),
  );
  assert.equal(fetched, 0);
});

test("does not use cache after a received redirect or http failure", async () => {
  const { pair, publicKey } = await generateKeys();
  const url = directoryUrl();
  const payload = payloadBytes({ revision: 3, expiry: NOW + 40 });
  const signature = await sign(pair, payload);
  globalThis.fetch = async () => jsonResponse(payload, signature);
  await resolveRegions(request(url, publicKey));

  globalThis.fetch = async () => {
    const response = jsonResponse(payload, signature);
    Object.defineProperty(response, "redirected", { value: true });
    Object.defineProperty(response, "url", { value: "https://elsewhere.example/regions" });
    return response;
  };
  await assert.rejects(() => resolveRegions(request(url, publicKey)));

  globalThis.fetch = async () => jsonResponse(payload, signature, { status: 503 });
  await assert.rejects(() => resolveRegions(request(url, publicKey)));
});

test("accepts a still-valid same revision refresh and rejects expired unix time", async () => {
  const { pair, publicKey } = await generateKeys();
  const url = directoryUrl();
  const payload = payloadBytes({ revision: 6, expiry: NOW + 1 });
  const signature = await sign(pair, payload);
  globalThis.fetch = async () => jsonResponse(payload, signature);
  const first = await resolveRegions(request(url, publicKey));
  const second = await resolveRegions(request(url, publicKey));
  assert.deepEqual(second, first);

  Date.now = () => (NOW + 1) * 1000;
  await assert.rejects(() => resolveRegions(request(url, publicKey)));
});

test("rejects oversized endpoint lists", async () => {
  const { pair, publicKey } = await generateKeys();
  const endpoints = Array.from({ length: 17 }, (_, i) => "https://n" + i + ".example");
  const payload = payloadBytes({ endpoints });
  const signature = await sign(pair, payload);
  globalThis.fetch = async () => jsonResponse(payload, signature);
  await assert.rejects(() => resolveRegions(request(directoryUrl(), publicKey)));
});

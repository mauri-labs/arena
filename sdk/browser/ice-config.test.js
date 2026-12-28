import test from "node:test";
import assert from "node:assert/strict";
import { validateIceConfig } from "./ice-config.js";

const NOW = 1_700_000_000_000;
const HOUR = 60 * 60 * 1000;

function turn(overrides = {}) {
  return {
    iceServers: [{
      urls: "turn:relay.example.invalid:3478?transport=udp",
      username: "1717003600:seat",
      credential: "c2VjcmV0",
    }],
    relayOnly: true,
    expiresAt: NOW + HOUR,
    ...overrides,
  };
}

test("empty config defaults to LAN with no ICE servers", () => {
  assert.deepEqual(validateIceConfig(), { iceServers: [], relayOnly: false });
  assert.deepEqual(validateIceConfig(null, NOW), { iceServers: [], relayOnly: false });
  assert.deepEqual(validateIceConfig({}, NOW), { iceServers: [], relayOnly: false });
  assert.deepEqual(validateIceConfig({ iceServers: [] }, NOW), { iceServers: [], relayOnly: false });
  assert.deepEqual(
    validateIceConfig({ iceServers: [], relayOnly: false }, NOW),
    { iceServers: [], relayOnly: false },
  );
});

test("accepts STUN, TURN and TURNS with host, port and credentials", () => {
  const stun = validateIceConfig({
    iceServers: [{ urls: "stun:stun.example.invalid" }],
    relayOnly: false,
  }, NOW);
  assert.deepEqual(stun, {
    iceServers: [{ urls: "stun:stun.example.invalid" }],
    relayOnly: false,
  });

  const mixed = validateIceConfig({
    iceServers: [
      { urls: ["stun:192.0.2.10:3478", "STUNS:[2001:db8::1]:5349", "stun:[::192.0.2.1]", "stun:[2001:db8::192.0.2.10]:3478"] },
      {
        urls: "turns:relay.example.invalid:5349?transport=tcp",
        username: "user",
        credential: "secret",
      },
    ],
    relayOnly: false,
    expiresAt: NOW + 1,
  }, NOW);
  assert.equal(mixed.relayOnly, false);
  assert.deepEqual(mixed.iceServers[0].urls, [
    "stun:192.0.2.10:3478",
    "STUNS:[2001:db8::1]:5349",
    "stun:[::192.0.2.1]",
    "stun:[2001:db8::192.0.2.10]:3478",
  ]);
  assert.equal(mixed.iceServers[1].username, "user");
  assert.equal(mixed.iceServers[1].credential, "secret");
  assert.equal("expiresAt" in mixed, false);

  const relay = validateIceConfig(turn(), NOW);
  assert.equal(relay.relayOnly, true);
  assert.deepEqual(relay.iceServers[0], {
    urls: "turn:relay.example.invalid:3478?transport=udp",
    username: "1717003600:seat",
    credential: "c2VjcmV0",
  });
});

test("returns copies and ignores unused input fields", () => {
  const input = turn({ extra: "nope" });
  input.iceServers[0].note = "drop";
  const safe = validateIceConfig(input, NOW);
  input.iceServers[0].username = "mutated";
  input.iceServers.push({ urls: "stun:stun.example.invalid" });
  assert.equal(safe.iceServers[0].username, "1717003600:seat");
  assert.equal(safe.iceServers.length, 1);
  assert.equal("extra" in safe, false);
  assert.equal("note" in safe.iceServers[0], false);
});

test("rejects bad scheme, host, port, URL credentials and bounds", () => {
  const bad = [
    { iceServers: [{ urls: "http:stun.example.invalid" }], relayOnly: false },
    { iceServers: [{ urls: "stun://stun.example.invalid" }], relayOnly: false },
    { iceServers: [{ urls: "stun:stun.example.invalid/path" }], relayOnly: false },
    { iceServers: [{ urls: "stun:user@stun.example.invalid" }], relayOnly: false },
    { iceServers: [{ urls: "stun:stun.example.invalid:0" }], relayOnly: false },
    { iceServers: [{ urls: "stun:stun.example.invalid:65536" }], relayOnly: false },
    { iceServers: [{ urls: "stun:999.0.2.10" }], relayOnly: false },
    { iceServers: [{ urls: "stun:2001:db8::1" }], relayOnly: false },
    { iceServers: [{ urls: "stun:stun.example.invalid?transport=udp" }], relayOnly: false },
    { iceServers: [{ urls: "turn:relay.example.invalid?transport=tls", username: "u", credential: "c" }], relayOnly: true, expiresAt: NOW + 1000 },
    { iceServers: [{ urls: "" }], relayOnly: false },
    { iceServers: [{ urls: "stun:" + "a".repeat(260) }], relayOnly: false },
    { iceServers: [{ urls: [] }], relayOnly: false },
    { iceServers: [{ urls: ["stun:a.example.invalid", "stun:b.example.invalid", "stun:c.example.invalid", "stun:d.example.invalid", "stun:e.example.invalid"] }], relayOnly: false },
    { iceServers: Array.from({ length: 5 }, () => ({ urls: "stun:stun.example.invalid" })), relayOnly: false },
    { iceServers: "stun:stun.example.invalid", relayOnly: false },
    { iceServers: [{ urls: "stun:stun.example.invalid" }], relayOnly: "no" },
    { iceServers: [{ urls: "stun:stun.example.invalid" }] },
    { iceServers: [{ urls: "stun:stun.example.invalid", username: "u".repeat(257) }], relayOnly: false },
    { iceServers: [{ urls: "stun:stun.example.invalid", username: "u" }], relayOnly: false },
    { iceServers: [{ urls: "stun:stun.example.invalid", credential: "c" }], relayOnly: false },
    { iceServers: [{ urls: "stun:stun.example.invalid", username: "u", credential: "c".repeat(257) }], relayOnly: false },
  ];
  for (const value of bad) {
    assert.throws(() => validateIceConfig(value, NOW), /invalid ice config/);
  }
});

test("TURN requires credentials, short expiry and relay servers when relayOnly", () => {
  assert.throws(() => validateIceConfig({
    iceServers: [{ urls: "turn:relay.example.invalid", credential: "c" }],
    relayOnly: true,
    expiresAt: NOW + 1000,
  }, NOW), /invalid ice config/);
  assert.throws(() => validateIceConfig({
    iceServers: [{ urls: "turn:relay.example.invalid", username: "u" }],
    relayOnly: true,
    expiresAt: NOW + 1000,
  }, NOW), /invalid ice config/);
  assert.throws(() => validateIceConfig({
    iceServers: [{ urls: "turn:relay.example.invalid", username: "u", credential: "c" }],
    relayOnly: true,
  }, NOW), /invalid ice config/);
  assert.throws(() => validateIceConfig(turn({ expiresAt: NOW }), NOW), /invalid ice config/);
  assert.throws(() => validateIceConfig(turn({ expiresAt: NOW - 1 }), NOW), /invalid ice config/);
  assert.throws(() => validateIceConfig(turn({ expiresAt: NOW + HOUR + 1 }), NOW), /invalid ice config/);
  assert.throws(() => validateIceConfig(turn({ expiresAt: NOW + 1.5 }), NOW), /invalid ice config/);
  assert.throws(() => validateIceConfig({
    iceServers: [{ urls: "stun:stun.example.invalid" }],
    relayOnly: true,
  }, NOW), /invalid ice config/);
  assert.throws(() => validateIceConfig({
    iceServers: [],
    relayOnly: true,
  }, NOW), /invalid ice config/);
  assert.throws(() => validateIceConfig({
    iceServers: [{
      urls: "turn:user:secret@relay.example.invalid",
      username: "u",
      credential: "c",
    }],
    relayOnly: true,
    expiresAt: NOW + 1000,
  }, NOW), /invalid ice config/);
  assert.equal(validateIceConfig(turn({ expiresAt: NOW + HOUR }), NOW).relayOnly, true);
  const liveExpiry = Date.now() + 30_000;
  assert.equal(validateIceConfig({
    iceServers: [{ urls: "turn:relay.example.invalid", username: "u", credential: "c" }],
    relayOnly: true,
    expiresAt: liveExpiry,
  }).relayOnly, true);
});

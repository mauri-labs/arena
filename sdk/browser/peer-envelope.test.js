import test from "node:test";
import assert from "node:assert/strict";
import { peerEnvelope } from "./peer-envelope.js";

const ROOM = "room-1";
const RELEASE = "rel-1";
const KEY01 = "11".repeat(32);
const KEY02 = "22".repeat(32);
const KEY12 = "33".repeat(32);
const ASCII = /^[\x20-\x7e]+$/;

function keysFor(seat, count, pairs) {
  const keys = Array.from({ length: count }, () => "");
  for (const [a, b, secret] of pairs) {
    if (seat === a) keys[b] = secret;
    if (seat === b) keys[a] = secret;
  }
  return keys;
}

async function pair(overrides = {}) {
  const count = overrides.count ?? 2;
  const room = overrides.room ?? ROOM;
  const release = overrides.release ?? RELEASE;
  const pairs = overrides.pairs ?? [[0, 1, KEY01]];
  const left = await peerEnvelope({
    room, release, count, seat: 0, keys: overrides.keys0 ?? keysFor(0, count, pairs),
  });
  const right = await peerEnvelope({
    room, release, count, seat: 1, keys: overrides.keys1 ?? keysFor(1, count, pairs),
  });
  return { left, right, count, room, release };
}

test("binds topic to room, release and count", async () => {
  const a = await peerEnvelope({ room: ROOM, release: RELEASE, count: 2, seat: 0, keys: ["", KEY01] });
  const b = await peerEnvelope({ room: ROOM, release: RELEASE, count: 2, seat: 1, keys: [KEY01, ""] });
  const otherRoom = await peerEnvelope({ room: "room-2", release: RELEASE, count: 2, seat: 0, keys: ["", KEY01] });
  const otherRelease = await peerEnvelope({ room: ROOM, release: "rel-2", count: 2, seat: 0, keys: ["", KEY01] });
  const otherCount = await peerEnvelope({
    room: ROOM, release: RELEASE, count: 3, seat: 0, keys: ["", KEY01, ""],
  });
  assert.equal(a.topic, b.topic);
  assert.match(a.topic, /^[0-9a-f]{64}$/);
  assert.notEqual(a.topic, otherRoom.topic);
  assert.notEqual(a.topic, otherRelease.topic);
  assert.notEqual(a.topic, otherCount.topic);
  const digest = await crypto.subtle.digest(
    "SHA-256",
    new TextEncoder().encode(`peer-envelope-v1|${ROOM.length}|${ROOM}|${RELEASE.length}|${RELEASE}|2`),
  );
  const hex = Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("");
  assert.equal(a.topic, hex);
});

test("roundtrips sealed signaling and uses a fresh IV", async () => {
  const { left, right } = await pair();
  const first = await left.seal(1, "offer:sdp");
  const second = await left.seal(1, "offer:sdp");
  assert.equal(typeof first, "string");
  assert.ok(first.length <= 24576);
  assert.match(first, ASCII);
  assert.notEqual(first, second);
  assert.deepEqual(await right.open(first), { from: 0, text: "offer:sdp" });
  assert.deepEqual(await right.open(second), { from: 0, text: "offer:sdp" });
  const reply = await right.seal(0, "answer:sdp");
  assert.deepEqual(await left.open(reply), { from: 1, text: "answer:sdp" });
});

test("rejects invalid binding, keys and counterparties", async () => {
  const good = { room: ROOM, release: RELEASE, count: 2, seat: 0, keys: ["", KEY01] };
  await assert.rejects(() => peerEnvelope(), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, room: "" }), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, release: "" }), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, room: "r".repeat(129) }), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, count: 1 }), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, count: 9, keys: ["", KEY01] }), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, seat: 2 }), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, keys: [KEY01, KEY01] }), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, keys: ["", "AA".repeat(32)] }), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, keys: ["", KEY01.slice(0, 63)] }), TypeError);
  await assert.rejects(() => peerEnvelope({ ...good, keys: ["", KEY01, ""] }), TypeError);
  const env = await peerEnvelope(good);
  await assert.rejects(() => env.seal(0, "self"), TypeError);
  await assert.rejects(() => env.seal(2, "oob"), TypeError);
  await assert.rejects(() => env.seal(1, 12), TypeError);
  await assert.rejects(() => env.seal(1, "x".repeat(15001)), TypeError);
  const unknown = await peerEnvelope({ room: ROOM, release: RELEASE, count: 2, seat: 0, keys: ["", ""] });
  await assert.rejects(() => unknown.seal(1, "offer"), TypeError);
});

test("open returns null for the wrong session, key, recipient or tampering", async () => {
  const { left, right } = await pair();
  const packet = await left.seal(1, "ice:candidate");
  const otherRoom = await peerEnvelope({
    room: "room-2", release: RELEASE, count: 2, seat: 1, keys: [KEY01, ""],
  });
  const otherRelease = await peerEnvelope({
    room: ROOM, release: "rel-2", count: 2, seat: 1, keys: [KEY01, ""],
  });
  const otherKey = await peerEnvelope({
    room: ROOM, release: RELEASE, count: 2, seat: 1, keys: [KEY02, ""],
  });
  const stranger = await peerEnvelope({
    room: ROOM, release: RELEASE, count: 3, seat: 2,
    keys: keysFor(2, 3, [[0, 1, KEY01], [0, 2, KEY02], [1, 2, KEY12]]),
  });
  assert.equal(await otherRoom.open(packet), null);
  assert.equal(await otherRelease.open(packet), null);
  assert.equal(await otherKey.open(packet), null);
  assert.equal(await stranger.open(packet), null);
  assert.equal(await left.open(packet), null);
  assert.equal(await right.open(packet.slice(0, -2) + "aa"), null);
  assert.equal(await right.open(packet.replace(".1.", ".0.")), null);
  assert.equal(await right.open("not-a-packet"), null);
  assert.equal(await right.open(""), null);
  assert.equal(await right.open(null), null);
  assert.equal(await right.open(`${packet}\n`), null);
  assert.equal(await right.open("x".repeat(24577)), null);
  const parts = packet.split(".");
  parts[3] = String(Number(parts[3]) + 1);
  assert.equal(await right.open(parts.join(".")), null);
});

test("suppresses replay and keeps a bounded out-of-order window", async () => {
  const { left, right } = await pair();
  const packets = [];
  for (let i = 0; i < 66; i++) packets.push(await left.seal(1, `n${i}`));
  assert.deepEqual(await right.open(packets[0]), { from: 0, text: "n0" });
  assert.equal(await right.open(packets[0]), null);
  assert.deepEqual(await right.open(packets[2]), { from: 0, text: "n2" });
  assert.deepEqual(await right.open(packets[1]), { from: 0, text: "n1" });
  assert.equal(await right.open(packets[1]), null);
  for (let i = 3; i < 66; i++) {
    assert.deepEqual(await right.open(packets[i]), { from: 0, text: `n${i}` });
  }
  assert.equal(await right.open(packets[0]), null);
  assert.deepEqual(await right.open(packets[2]), null);
});

test("enforces UTF-8 text and packet size limits", async () => {
  const { left, right } = await pair();
  const exact = "a".repeat(15000);
  const packet = await left.seal(1, exact);
  assert.ok(packet.length <= 24576);
  assert.deepEqual(await right.open(packet), { from: 0, text: exact });
  await assert.rejects(() => left.seal(1, "é".repeat(7501)), TypeError);
  const uni = await left.seal(1, "é".repeat(7500));
  assert.deepEqual(await right.open(uni), { from: 0, text: "é".repeat(7500) });
  const empty = await left.seal(1, "");
  assert.deepEqual(await right.open(empty), { from: 0, text: "" });
});

test("multicast peers without the pair secret cannot open, known peers can", async () => {
  const pairs = [[0, 1, KEY01], [0, 2, KEY02], [1, 2, KEY12]];
  const a = await peerEnvelope({ room: ROOM, release: RELEASE, count: 3, seat: 0, keys: keysFor(0, 3, pairs) });
  const b = await peerEnvelope({ room: ROOM, release: RELEASE, count: 3, seat: 1, keys: keysFor(1, 3, pairs) });
  const c = await peerEnvelope({ room: ROOM, release: RELEASE, count: 3, seat: 2, keys: keysFor(2, 3, pairs) });
  const toB = await a.seal(1, "for-b");
  const toC = await a.seal(2, "for-c");
  assert.deepEqual(await b.open(toB), { from: 0, text: "for-b" });
  assert.equal(await c.open(toB), null);
  assert.deepEqual(await c.open(toC), { from: 0, text: "for-c" });
  assert.equal(await b.open(toC), null);
  const partial = await peerEnvelope({
    room: ROOM, release: RELEASE, count: 3, seat: 2, keys: ["", KEY12, ""],
  });
  assert.equal(await partial.open(toC), null);
});

test("accepts repeated pair secrets and snapshots caller keys", async () => {
  const shared = KEY01;
  const left = await peerEnvelope({
    room: ROOM, release: RELEASE, count: 3, seat: 0, keys: ["", shared, shared],
  });
  const right = await peerEnvelope({
    room: ROOM, release: RELEASE, count: 3, seat: 1, keys: [shared, "", shared],
  });
  const packet = await left.seal(1, "shared-secret");
  assert.deepEqual(await right.open(packet), { from: 0, text: "shared-secret" });

  const keys = ["", KEY01];
  const held = await peerEnvelope({ room: ROOM, release: RELEASE, count: 2, seat: 0, keys });
  keys[1] = KEY02;
  const frozen = await held.seal(1, "held");
  const peer = await peerEnvelope({ room: ROOM, release: RELEASE, count: 2, seat: 1, keys: [KEY01, ""] });
  assert.deepEqual(await peer.open(frozen), { from: 0, text: "held" });
});

test("roundtrips the last seat in an eight-player room", async () => {
  const secret = "44".repeat(32);
  const keys0 = Array.from({ length: 8 }, (_, i) => (i === 7 ? secret : ""));
  const keys7 = Array.from({ length: 8 }, (_, i) => (i === 0 ? secret : ""));
  const first = await peerEnvelope({ room: ROOM, release: RELEASE, count: 8, seat: 0, keys: keys0 });
  const last = await peerEnvelope({ room: ROOM, release: RELEASE, count: 8, seat: 7, keys: keys7 });
  const packet = await first.seal(7, "to-seven");
  assert.deepEqual(await last.open(packet), { from: 0, text: "to-seven" });
  const reply = await last.seal(0, "from-seven");
  assert.deepEqual(await first.open(reply), { from: 7, text: "from-seven" });
});

test("open never throws and suppresses concurrent replay", async () => {
  const { left, right } = await pair();
  const packet = await left.seal(1, "once");
  assert.equal(await right.open({ packet }), null);
  assert.equal(await right.open(undefined), null);
  const [first, second] = await Promise.all([right.open(packet), right.open(packet)]);
  const opened = [first, second].filter(Boolean);
  assert.equal(opened.length, 1);
  assert.deepEqual(opened[0], { from: 0, text: "once" });
});

test("a restarted sender can rejoin without reopening an old sequence", async () => {
  const { left, right } = await pair();
  const first = await left.seal(1,"hello");
  assert.equal((await right.open(first)).text,"hello");
  const { left: restarted } = await pair();
  assert.equal((await right.open(await restarted.seal(1,"back"))).text,"back");
  assert.equal(await right.open(first),null);
});

import test from "node:test";
import assert from "node:assert/strict";
import { WireCodec } from "./match-v1.js";
import { createDuelPeer } from "./duel-peer.js";

const flush = () => new Promise((resolve) => setImmediate(resolve));
const utf8 = new TextEncoder();

function sdp(kind) {
  return [
    "v=0",
    "o=- 0 0 IN IP4 192.168.0.5",
    "s=-",
    "t=0 0",
    "c=IN IP4 192.168.0.5",
    "a=candidate:1 1 UDP 1 192.168.0.5 9 typ host",
    `a=${kind}`,
  ].join("\r\n");
}

function candidateLine(address = "192.168.0.5") {
  return `candidate:1 1 UDP 1 ${address} 9 typ host`;
}

class MockChannel {
  constructor(label, options = {}) {
    this.label = label;
    this.ordered = options.ordered !== false;
    this.maxRetransmits = options.maxRetransmits;
    this.maxPacketLifeTime = options.maxPacketLifeTime;
    this.readyState = "connecting";
    this.bufferedAmount = 0;
    this.binaryType = "blob";
    this.pair = null;
  }
  send(data) {
    if (this.readyState !== "open") throw Error("closed channel");
    const bytes = data instanceof Uint8Array ? data.slice() : new Uint8Array(data);
    const peer = this.pair;
    queueMicrotask(() => {
      if (peer && peer.readyState === "open") {
        peer.onmessage?.({
          data: bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength),
        });
      }
    });
  }
  close() {
    if (this.readyState === "closed") return;
    this.readyState = "closed";
    this.onclose?.();
  }
  open() {
    this.readyState = "open";
    this.onopen?.();
  }
}

function installRtc(t) {
  const world = { pcs: [], answerer: null };
  const previous = globalThis.RTCPeerConnection;
  class MockPeerConnection {
    constructor(config) {
      this.config = config;
      this.localDescription = null;
      this.remoteDescription = null;
      this.connectionState = "new";
      this.iceConnectionState = "new";
      this.added = [];
      this.channels = [];
      this.closed = false;
      world.pcs.push(this);
    }
    createDataChannel(label, options) {
      const local = new MockChannel(label, options);
      this.channels.push(local);
      if (world.answerer && world.answerer !== this) {
        const remote = new MockChannel(label, options);
        local.pair = remote;
        remote.pair = local;
        world.answerer.channels.push(remote);
        queueMicrotask(() => world.answerer.ondatachannel?.({ channel: remote }));
      }
      return local;
    }
    async createOffer() {
      return { type: "offer", sdp: sdp("offer") };
    }
    async createAnswer() {
      return { type: "answer", sdp: sdp("answer") };
    }
    async setLocalDescription(description) {
      this.localDescription = { type: description.type, sdp: description.sdp };
    }
    async setRemoteDescription(description) {
      this.remoteDescription = { type: description.type, sdp: description.sdp };
    }
    async addIceCandidate(value) {
      this.added.push(value);
    }
    close() {
      if (this.closed) return;
      this.closed = true;
      this.connectionState = "closed";
      this.iceConnectionState = "closed";
      this.onconnectionstatechange?.();
    }
    emitCandidate(value) {
      this.onicecandidate?.({ candidate: value });
    }
  }
  globalThis.RTCPeerConnection = MockPeerConnection;
  t.after(() => {
    if (previous) globalThis.RTCPeerConnection = previous;
    else delete globalThis.RTCPeerConnection;
  });
  return world;
}

function peerOptions(overrides = {}) {
  return {
    seat: 0,
    signal() {},
    authorize: () => true,
    ...overrides,
  };
}

function protobufSignal(text) {
  const codec = new WireCodec();
  codec.encode({
    type: "schema",
    matchId: "m1",
    release: "r1",
    wireSchema: { Input: { n: [1, "uint32"] }, View: { n: [1, "uint32"] }, Result: {} },
  });
  return codec.decode(codec.encode({ type: "signal", signal: text }));
}

test("seat 0 emits protobuf rtc strings and roundtrips signaling plus frames", async (t) => {
  const world = installRtc(t);
  const outA = [];
  const outB = [];
  const inboxA = [];
  const inboxB = [];
  let openedA = 0;
  let openedB = 0;
  const a = createDuelPeer(peerOptions({
    seat: 0,
    signal: (text) => {
      outA.push(text);
      return b.receive(text);
    },
    onFrame: (bytes, isLatest) => inboxA.push([Array.from(bytes), isLatest]),
    onOpen: () => { openedA++; },
  }));
  const b = createDuelPeer(peerOptions({
    seat: 1,
    signal: (text) => {
      outB.push(text);
      return a.receive(text);
    },
    onFrame: (bytes, isLatest) => inboxB.push([Array.from(bytes), isLatest]),
    onOpen: () => { openedB++; },
  }));
  t.after(() => {
    a.close();
    b.close();
  });
  await b.start();
  world.answerer = world.pcs[0];
  await a.start();
  await flush();
  await flush();
  assert.equal(world.pcs[1].config.iceTransportPolicy, "all");
  assert.deepEqual(world.pcs[1].config.iceServers, []);
  assert.equal(outA[0].startsWith("rtc:offer:"), true);
  assert.equal(outA[0].includes(sdp("offer")), true);
  assert.equal(outA[0][0], "r");
  assert.equal(outA.some((text) => text[0] === "{"), false);
  assert.equal(outB.some((text) => text.startsWith("rtc:answer:") && text.includes(sdp("answer"))), true);
  assert.deepEqual(protobufSignal(outA[0]).signal, outA[0]);
  world.pcs[1].emitCandidate({
    candidate: candidateLine(),
    sdpMid: "0",
    sdpMLineIndex: 0,
    usernameFragment: "ufrag",
    toJSON() {
      return {
        candidate: candidateLine(),
        sdpMid: "0",
        sdpMLineIndex: 0,
        usernameFragment: "ufrag",
      };
    },
  });
  world.pcs[1].emitCandidate(null);
  await flush();
  await flush();
  const ice = outA.filter((text) => text.startsWith("rtc:ice:"));
  assert.equal(ice.length, 2);
  assert.match(ice[0], /^rtc:ice:candidate=/);
  assert.equal(ice[0].includes("{"), false);
  assert.equal(ice[0].includes(encodeURIComponent(candidateLine())), true);
  assert.equal(ice[0].includes("sdpMid=" + encodeURIComponent("0")), true);
  assert.equal(ice[0].includes("sdpMLineIndex=" + encodeURIComponent("0")), true);
  assert.equal(ice[0].includes("usernameFragment=" + encodeURIComponent("ufrag")), true);
  assert.equal(ice[1], "rtc:ice:");
  assert.deepEqual(protobufSignal(ice[0]).signal, ice[0]);
  assert.deepEqual(protobufSignal(ice[1]).signal, ice[1]);
  assert.equal(world.pcs[0].added.length >= 1, true);
  assert.equal(world.pcs[0].added[0].candidate, candidateLine());
  assert.equal(world.pcs[0].added[0].sdpMid, "0");
  assert.equal(world.pcs[0].added[0].sdpMLineIndex, 0);
  assert.equal(world.pcs[0].added[0].usernameFragment, "ufrag");
  assert.equal(world.pcs[0].added.at(-1), null);
  for (const channel of [...world.pcs[0].channels, ...world.pcs[1].channels]) channel.open();
  await flush();
  assert.equal(openedA, 1);
  assert.equal(openedB, 1);
  assert.equal(a.send(Uint8Array.of(1, 2, 3)), true);
  assert.equal(a.send(Uint8Array.of(9), true), true);
  assert.equal(b.send(Uint8Array.of(4, 5)), true);
  await flush();
  assert.deepEqual(inboxB, [[[1, 2, 3], false], [[9], true]]);
  assert.deepEqual(inboxA, [[[4, 5], false]]);
  assert.equal(b.send(Uint8Array.of(8), true), true);
  await flush();
  assert.deepEqual(inboxA, [[[4, 5], false], [[8], true]]);
});

test("invalid, JSON, oversized and overflow signals close the peer once", async (t) => {
  const world = installRtc(t);
  let closed = 0;
  const peer = createDuelPeer(peerOptions({
    seat: 1,
    onClose: () => { closed++; },
  }));
  await peer.start();
  await assert.rejects(peer.receive('{"description":{"type":"offer"}}'), /invalid signal/);
  assert.equal(closed, 1);
  assert.equal(world.pcs[0].closed, true);
  peer.close();
  assert.equal(closed, 1);

  closed = 0;
  const huge = createDuelPeer(peerOptions({
    seat: 1,
    onClose: () => { closed++; },
  }));
  await huge.start();
  const oversized = "rtc:offer:" + "v=0\n" + "x".repeat(12000);
  assert.equal(utf8.encode(oversized).byteLength > 12000, true);
  await assert.rejects(huge.receive(oversized), /invalid signal/);
  assert.equal(closed, 1);
  assert.equal(world.pcs[1].closed, true);

  closed = 0;
  const flood = createDuelPeer(peerOptions({
    seat: 1,
    onClose: () => { closed++; },
  }));
  await flood.start();
  for (let i = 0; i < 64; i++) await flood.receive("rtc:ice:");
  await assert.rejects(flood.receive("rtc:ice:"), /signal overflow/);
  assert.equal(closed, 1);
  assert.equal(world.pcs[2].closed, true);
});

test("frames over 1024 bytes are refused and close the peer once", async (t) => {
  const world = installRtc(t);
  const frames = [];
  let closed = 0;
  const peer = createDuelPeer(peerOptions({
    onFrame: (bytes) => frames.push(bytes.byteLength),
    onClose: () => { closed++; },
  }));
  await peer.start();
  const pc = world.pcs[0];
  for (const channel of pc.channels) channel.open();
  assert.equal(peer.send(new Uint8Array(1025)), false);
  assert.equal(peer.send(new Uint8Array(1024)), true);
  pc.channels[0].onmessage({ data: new Uint8Array(1025).buffer });
  assert.deepEqual(frames, []);
  assert.equal(closed, 1);
  assert.equal(pc.closed, true);
  peer.close();
  assert.equal(closed, 1);
});

test("relayOnly is passed through to the peer connection", async (t) => {
  const world = installRtc(t);
  const iceServers = [{ urls: "turn:relay.example.invalid", username: "u", credential: "c" }];
  const peer = createDuelPeer(peerOptions({
    relayOnly: true,
    iceServers,
  }));
  t.after(() => peer.close());
  await peer.start();
  assert.equal(world.pcs[0].config.iceTransportPolicy, "relay");
  assert.deepEqual(world.pcs[0].config.iceServers, iceServers);

  const open = createDuelPeer(peerOptions({
    relayOnly: false,
    iceServers: [{ urls: "stun:stun.example.invalid" }],
  }));
  t.after(() => open.close());
  await open.start();
  assert.equal(world.pcs[1].config.iceTransportPolicy, "all");
});

test("unauthorized start and invalid seat fail closed without extra closes", async (t) => {
  const world = installRtc(t);
  let closed = 0;
  const denied = createDuelPeer(peerOptions({
    authorize: () => false,
    onClose: () => { closed++; },
  }));
  await assert.rejects(denied.start(), /unauthorized/);
  assert.equal(world.pcs.length, 0);
  assert.equal(closed, 1);
  denied.close();
  assert.equal(closed, 1);
  const badSeat = createDuelPeer(peerOptions({
    seat: 2,
    onClose: () => { closed++; },
  }));
  await assert.rejects(badSeat.start(), /invalid seat/);
  assert.equal(closed, 2);
  badSeat.close();
  assert.equal(closed, 2);
});

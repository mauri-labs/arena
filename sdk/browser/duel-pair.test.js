import test from "node:test";
import assert from "node:assert/strict";
import { PROTOBUF, WireCodec } from "./match-v1.js";
import { pairDuel } from "./duel-pair.js";

const CODE = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const URL = "wss://arena.test/pair";
const SCHEMA = { Input: {}, View: {}, Result: {} };
const flush = () => new Promise((resolve) => setImmediate(resolve));
const utf8 = new TextEncoder();

function pin(codec) {
  codec.schema = { Input: {}, View: {}, Result: {} };
  codec.matchId = undefined;
  codec.round = undefined;
  return codec;
}

function serverCodec() {
  const codec = pin(new WireCodec());
  return {
    schema: (fields = {}) => {
      const bytes = codec.encode({ type: "schema", wireSchema: SCHEMA, ...fields });
      pin(codec);
      return bytes;
    },
    signal: (signal) => {
      const bytes = codec.encode({ type: "signal", signal });
      pin(codec);
      return bytes;
    },
    decode: (bytes) => {
      const message = codec.decode(bytes);
      pin(codec);
      if (message.matchId == null) delete message.matchId;
      return message;
    },
  };
}

function installSockets(t) {
  const sockets = [];
  const previous = globalThis.WebSocket;
  t.after(() => { globalThis.WebSocket = previous; });
  globalThis.WebSocket = class {
    static OPEN = 1;
    readyState = 0;
    bufferedAmount = 0;
    protocol = "";
    binaryType = "blob";
    sent = [];
    constructor(url, protocols) {
      this.url = String(url);
      this.protocols = protocols;
      sockets.push(this);
    }
    send(data) { this.sent.push(data); }
    close() {
      if (this.readyState === 3) return;
      this.readyState = 3;
      this.onclose?.({ code: 1000 });
    }
    open(protocol = PROTOBUF) {
      this.readyState = 1;
      this.protocol = protocol;
      this.onopen?.();
    }
    deliver(bytes) {
      const copy = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
      this.onmessage?.({ data: copy });
    }
  };
  return sockets;
}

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

function fakeClock() {
  let time = 0, seq = 1;
  const jobs = new Map();
  return {
    now: () => time,
    schedule(fn, delay) {
      const id = seq++;
      jobs.set(id, { fn, due: time + Math.max(0, delay) });
      return id;
    },
    cancel(id) { jobs.delete(id); },
    get pending() { return jobs.size; },
    advance(ms) {
      const end = time + ms;
      for (;;) {
        let pick = null;
        for (const [id, job] of jobs) {
          if (job.due <= end && (!pick || job.due < pick.job.due || (job.due === pick.job.due && id < pick.id)))
            pick = { id, job };
        }
        if (!pick) break;
        time = Math.max(time, pick.job.due);
        jobs.delete(pick.id);
        pick.job.fn();
      }
      time = end;
    },
  };
}

function useClock(t, clock) {
  const previousSet = globalThis.setTimeout;
  const previousClear = globalThis.clearTimeout;
  globalThis.setTimeout = clock.schedule;
  globalThis.clearTimeout = clock.cancel;
  t.after(() => {
    globalThis.setTimeout = previousSet;
    globalThis.clearTimeout = previousClear;
  });
}

function last(ws) {
  return ws.sent[ws.sent.length - 1];
}

function signalsOf(ws, srv) {
  return ws.sent.map((bytes) => srv.decode(bytes));
}

test("rejects a non 64 lowercase hex code and invalid seat before opening a socket", (t) => {
  const sockets = installSockets(t);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: "12345678" }), /Invalid pair code/);
  assert.throws(() => pairDuel({ url: URL, seat: 0 }), /Invalid pair code/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: "" }), /Invalid pair code/);
  assert.throws(() => pairDuel({
    url: URL, seat: 0, code: CODE.slice(0, 63),
  }), /Invalid pair code/);
  assert.throws(() => pairDuel({
    url: URL, seat: 0, code: CODE + "0",
  }), /Invalid pair code/);
  assert.throws(() => pairDuel({
    url: URL, seat: 0, code: CODE.toUpperCase(),
  }), /Invalid pair code/);
  assert.throws(() => pairDuel({
    url: URL, seat: 0, code: CODE.slice(0, 63) + "F",
  }), /Invalid pair code/);
  assert.throws(() => pairDuel({
    url: URL, seat: 0, code: "g" + CODE.slice(1),
  }), /Invalid pair code/);
  assert.throws(() => pairDuel({
    url: URL, seat: 0, code: " " + CODE.slice(1),
  }), /Invalid pair code/);
  assert.throws(() => pairDuel({
    url: URL, seat: 0, code: CODE + "\n",
  }), /Invalid pair code/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: 12345678 }), /Invalid pair code/);
  assert.throws(() => pairDuel({ url: URL, seat: 2, code: CODE }), /Invalid seat/);
  assert.throws(() => pairDuel({ url: "", seat: 0, code: CODE }), /Invalid pair URL/);
  assert.equal(sockets.length, 0);
  const accepted = pairDuel({ url: URL, seat: 0, code: CODE });
  t.after(() => accepted.close());
  assert.equal(sockets.length, 1);
});

test("rejects waitMs outside 1000..120000 before opening a socket", (t) => {
  const sockets = installSockets(t);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, waitMs: 999 }), /Invalid waitMs/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, waitMs: 120001 }), /Invalid waitMs/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, waitMs: 1000.5 }), /Invalid waitMs/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, waitMs: 0 }), /Invalid waitMs/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, waitMs: Number.NaN }), /Invalid waitMs/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, waitMs: Number.POSITIVE_INFINITY }), /Invalid waitMs/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, waitMs: "120000" }), /Invalid waitMs/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, waitMs: null }), /Invalid waitMs/);
  const omitted = pairDuel({ url: URL, seat: 0, code: CODE });
  const explicitDefault = pairDuel({ url: URL, seat: 0, code: CODE, waitMs: undefined });
  const low = pairDuel({ url: URL, seat: 0, code: CODE, waitMs: 1000 });
  const high = pairDuel({ url: URL, seat: 0, code: CODE, waitMs: 120000 });
  t.after(() => {
    omitted.close();
    explicitDefault.close();
    low.close();
    high.close();
  });
  assert.equal(sockets.length, 4);
});

test("opens protobuf websocket and sends pair code as the first frame", (t) => {
  const sockets = installSockets(t);
  const world = installRtc(t);
  const client = pairDuel({ url: URL, seat: 0, code: CODE });
  t.after(() => client.close());
  const ws = sockets[0];
  const srv = serverCodec();
  assert.equal(ws.url, URL);
  assert.equal(ws.protocols, PROTOBUF);
  assert.equal(ws.binaryType, "arraybuffer");
  assert.equal(ws.sent.length, 0);
  ws.open();
  assert.equal(ws.sent.length, 1);
  assert.deepEqual(srv.decode(ws.sent[0]), { type: "signal", signal: "pair:" + CODE });
  assert.notEqual(ws.sent[0][0], 0x7b);
  ws.deliver(srv.schema());
  assert.equal(world.pcs.length, 0);
  assert.equal(ws.sent.length, 1);
});

test("waits for paired before starting the peer and exchanging rtc strings", async (t) => {
  const sockets = installSockets(t);
  const world = installRtc(t);
  const client = pairDuel({ url: URL, seat: 0, code: CODE });
  t.after(() => client.close());
  const ws = sockets[0];
  const srv = serverCodec();
  ws.open();
  ws.deliver(srv.schema());
  ws.deliver(srv.signal("rtc:ice:"));
  assert.equal(ws.readyState, 3);
  assert.equal(world.pcs.length, 0);

  const sockets2 = sockets;
  const again = pairDuel({ url: URL, seat: 0, code: CODE });
  t.after(() => again.close());
  const live = sockets2[1];
  live.open();
  live.deliver(srv.schema());
  live.deliver(srv.signal("paired"));
  await flush();
  await flush();
  assert.equal(world.pcs.length, 1);
  const offer = signalsOf(live, srv).find((message) => message.signal.startsWith("rtc:offer:"));
  assert.equal(offer.signal.includes(sdp("offer")), true);
  assert.equal(offer.matchId, undefined);
  live.deliver(srv.signal("rtc:answer:" + sdp("answer")));
  await flush();
  assert.equal(world.pcs[0].remoteDescription.type, "answer");
});

test("seat 1 answers rtc offers after paired", async (t) => {
  const sockets = installSockets(t);
  const world = installRtc(t);
  const client = pairDuel({ url: URL, seat: 1, code: CODE });
  t.after(() => client.close());
  const ws = sockets[0];
  const srv = serverCodec();
  ws.open();
  ws.deliver(srv.signal("paired"));
  await flush();
  await flush();
  assert.equal(world.pcs.length, 1);
  assert.equal(signalsOf(ws, srv).some((message) => message.signal.startsWith("rtc:offer:")), false);
  ws.deliver(srv.signal("rtc:offer:" + sdp("offer")));
  await flush();
  await flush();
  const answer = signalsOf(ws, srv).find((message) => message.signal.startsWith("rtc:answer:"));
  assert.equal(answer.signal.includes(sdp("answer")), true);
});

test("datachannel open closes the websocket without closing the peer", async (t) => {
  const sockets = installSockets(t);
  const world = installRtc(t);
  const inbox = [];
  let opened = 0;
  let closed = 0;
  const mac = pairDuel({
    url: URL, seat: 0, code: CODE,
    onOpen: () => { opened++; },
    onFrame: (bytes) => inbox.push(Array.from(bytes)),
    onClose: () => { closed++; },
  });
  const phone = pairDuel({
    url: URL, seat: 1, code: CODE,
    onFrame: (bytes) => inbox.push(["phone", Array.from(bytes)]),
  });
  t.after(() => {
    mac.close();
    phone.close();
  });
  const macWs = sockets[0];
  const phoneWs = sockets[1];
  const srv = serverCodec();
  phoneWs.open();
  phoneWs.deliver(srv.signal("paired"));
  await flush();
  world.answerer = world.pcs[0];
  macWs.open();
  macWs.deliver(srv.signal("paired"));
  await flush();
  await flush();
  let macAt = 0;
  let phoneAt = 0;
  for (let i = 0; i < 8; i++) {
    const macRtc = signalsOf(macWs, srv).slice(macAt).filter((message) => message.signal.startsWith("rtc:"));
    macAt = signalsOf(macWs, srv).length;
    for (const message of macRtc) phoneWs.deliver(srv.signal(message.signal));
    await flush();
    await flush();
    const phoneRtc = signalsOf(phoneWs, srv).slice(phoneAt).filter((message) => message.signal.startsWith("rtc:"));
    phoneAt = signalsOf(phoneWs, srv).length;
    for (const message of phoneRtc) macWs.deliver(srv.signal(message.signal));
    await flush();
    await flush();
  }
  for (const channel of [...world.pcs[0].channels, ...world.pcs[1].channels]) channel.open();
  await flush();
  assert.equal(opened, 1);
  assert.equal(macWs.readyState, 3);
  assert.equal(closed, 0);
  assert.equal(world.pcs[0].closed, false);
  assert.equal(world.pcs[1].closed, false);
  assert.equal(mac.send(Uint8Array.of(1, 2, 3)), true);
  assert.equal(phone.send(Uint8Array.of(4, 5)), true);
  await flush();
  assert.deepEqual(inbox, [["phone", [1, 2, 3]], [4, 5]]);
  mac.close();
  assert.equal(closed, 1);
});

test("reliable frames only; latest, oversized, json and timer close once", async (t) => {
  const clock = fakeClock();
  useClock(t, clock);
  const sockets = installSockets(t);
  const world = installRtc(t);
  let closed = 0;
  const frames = [];
  const client = pairDuel({
    url: URL, seat: 0, code: CODE,
    onFrame: (bytes) => frames.push(bytes.byteLength),
    onClose: () => { closed++; },
  });
  const ws = sockets[0];
  const srv = serverCodec();
  ws.open();
  ws.deliver(srv.signal("paired"));
  await flush();
  await flush();
  for (const channel of world.pcs[0].channels) channel.open();
  await flush();
  assert.equal(client.send(new Uint8Array(1025)), false);
  assert.equal(client.send(new Uint8Array(1024)), true);
  const latest = world.pcs[0].channels.find((channel) => channel.label === "latest");
  latest.onmessage({ data: Uint8Array.of(9).buffer });
  assert.deepEqual(frames, []);
  assert.equal(closed, 1);
  client.close();
  assert.equal(closed, 1);

  closed = 0;
  const huge = pairDuel({ url: URL, seat: 1, code: CODE, onClose: () => { closed++; } });
  const hugeWs = sockets[sockets.length - 1];
  hugeWs.open();
  hugeWs.onmessage?.({ data: "{\"type\":\"signal\"}" });
  assert.equal(closed, 1);
  huge.close();
  assert.equal(closed, 1);

  closed = 0;
  const timed = pairDuel({ url: URL, seat: 0, code: CODE, onClose: () => { closed++; } });
  const timedWs = sockets[sockets.length - 1];
  timedWs.open();
  clock.advance(119999);
  assert.equal(closed, 0);
  clock.advance(1);
  assert.equal(closed, 1);
  assert.equal(timedWs.readyState, 3);
  timed.close();
  assert.equal(closed, 1);
});

test("waitMs bounds only the initial pairing timeout", async (t) => {
  const clock = fakeClock();
  useClock(t, clock);
  const sockets = installSockets(t);
  const world = installRtc(t);
  let closed = 0;
  const timed = pairDuel({
    url: URL, seat: 0, code: CODE, waitMs: 1000,
    onClose: () => { closed++; },
  });
  const timedWs = sockets[0];
  timedWs.open();
  clock.advance(999);
  assert.equal(closed, 0);
  clock.advance(1);
  assert.equal(closed, 1);
  assert.equal(timedWs.readyState, 3);
  timed.close();
  assert.equal(closed, 1);

  closed = 0;
  const client = pairDuel({
    url: URL, seat: 0, code: CODE, waitMs: 1000,
    onClose: () => { closed++; },
  });
  t.after(() => client.close());
  const ws = sockets[1];
  const srv = serverCodec();
  ws.open();
  ws.deliver(srv.signal("paired"));
  await flush();
  await flush();
  assert.equal(world.pcs.length, 1);
  clock.advance(1000);
  assert.equal(closed, 0);
  clock.advance(3999);
  assert.equal(closed, 0);
  clock.advance(1);
  assert.equal(closed, 1);
  assert.equal(ws.readyState, 3);
});

test("schema with matchId or extra fields fails closed", (t) => {
  const sockets = installSockets(t);
  let closed = 0;
  const a = pairDuel({ url: URL, seat: 0, code: CODE, onClose: () => { closed++; } });
  t.after(() => a.close());
  const wa = sockets[0];
  const withId = pin(new WireCodec());
  wa.open();
  wa.deliver(withId.encode({
    type: "schema",
    matchId: "m1",
    wireSchema: SCHEMA,
  }));
  assert.equal(closed, 1);

  const b = pairDuel({ url: URL, seat: 0, code: CODE, onClose: () => { closed++; } });
  t.after(() => b.close());
  const wb = sockets[1];
  const other = pin(new WireCodec());
  wb.open();
  wb.deliver(other.encode({
    type: "schema",
    wireSchema: { Input: { n: [1, "uint32"] }, View: {}, Result: {} },
  }));
  assert.equal(closed, 2);
});

test("send is refused until the channel opens and oversized inbound is bounded", async (t) => {
  const sockets = installSockets(t);
  installRtc(t);
  const client = pairDuel({ url: URL, seat: 0, code: CODE });
  t.after(() => client.close());
  const ws = sockets[0];
  ws.open();
  assert.equal(client.send(Uint8Array.of(1)), false);
  const oversized = new Uint8Array(16385);
  ws.onmessage?.({ data: oversized.buffer });
  assert.equal(ws.readyState, 3);
  assert.equal(utf8.encode("pair:" + CODE).byteLength, 69);
});

test("forwards optional iceServers to the peer and keeps the empty default", async (t) => {
  const sockets = installSockets(t);
  const world = installRtc(t);
  const iceServers = [{ urls: "stun:stun.example.invalid" }];
  const custom = pairDuel({ url: URL, seat: 0, code: CODE, iceServers, relayOnly: false });
  t.after(() => custom.close());
  iceServers.push({ urls: "stun:mutated.example.invalid" });
  const customWs = sockets[0];
  customWs.open();
  customWs.deliver(serverCodec().signal("paired"));
  await flush();
  await flush();
  assert.equal(world.pcs.length, 1);
  assert.deepEqual(world.pcs[0].config.iceServers, [{ urls: "stun:stun.example.invalid" }]);
  assert.equal(world.pcs[0].config.iceTransportPolicy, "all");

  const omitted = pairDuel({ url: URL, seat: 1, code: CODE });
  t.after(() => omitted.close());
  const omittedWs = sockets[1];
  omittedWs.open();
  omittedWs.deliver(serverCodec().signal("paired"));
  await flush();
  await flush();
  assert.equal(world.pcs.length, 2);
  assert.deepEqual(world.pcs[1].config.iceServers, []);
  assert.equal(world.pcs[1].config.iceTransportPolicy, "all");
});

test("forwards optional relayOnly to the peer", async (t) => {
  const sockets = installSockets(t);
  const world = installRtc(t);
  const iceServers = [{ urls: "turn:relay.example.invalid", username: "u", credential: "c" }];
  const custom = pairDuel({ url: URL, seat: 1, code: CODE, iceServers, relayOnly: true });
  t.after(() => custom.close());
  const customWs = sockets[0];
  customWs.open();
  customWs.deliver(serverCodec().signal("paired"));
  await flush();
  await flush();
  assert.equal(world.pcs.length, 1);
  assert.deepEqual(world.pcs[0].config.iceServers, iceServers);
  assert.equal(world.pcs[0].config.iceTransportPolicy, "relay");
});

test("rejects invalid iceServers and relayOnly before opening a socket", (t) => {
  const sockets = installSockets(t);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, iceServers: "stun" }), /Invalid iceServers/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, iceServers: null }), /Invalid iceServers/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, relayOnly: 1 }), /Invalid relayOnly/);
  assert.throws(() => pairDuel({ url: URL, seat: 0, code: CODE, relayOnly: "true" }), /Invalid relayOnly/);
  assert.equal(sockets.length, 0);
  const accepted = pairDuel({
    url: URL, seat: 0, code: CODE, iceServers: [], relayOnly: false,
  });
  t.after(() => accepted.close());
  assert.equal(sockets.length, 1);
});

test("wrong websocket protocol fails closed", (t) => {
  const sockets = installSockets(t);
  let closed = 0;
  const client = pairDuel({ url: URL, seat: 0, code: CODE, onClose: () => { closed++; } });
  t.after(() => client.close());
  sockets[0].open("arena.json.v1");
  assert.equal(closed, 1);
  assert.equal(sockets[0].sent.length, 0);
});

test("reliable frames that arrive before both channels open are delivered after onOpen", async (t) => {
  const sockets = installSockets(t);
  const world = installRtc(t);
  const frames = [];
  let opened = 0;
  const client = pairDuel({
    url: URL, seat: 0, code: CODE,
    onOpen: () => { opened++; },
    onFrame: (bytes) => frames.push(Array.from(bytes)),
  });
  t.after(() => client.close());
  const ws = sockets[0];
  const srv = serverCodec();
  ws.open();
  ws.deliver(srv.signal("paired"));
  await flush();
  await flush();
  const reliable = world.pcs[0].channels.find((channel) => channel.label === "reliable");
  const latest = world.pcs[0].channels.find((channel) => channel.label === "latest");
  reliable.readyState = "open";
  reliable.onmessage({ data: Uint8Array.of(7, 8).buffer });
  assert.deepEqual(frames, []);
  assert.equal(opened, 0);
  latest.open();
  reliable.open();
  await flush();
  assert.equal(opened, 1);
  assert.deepEqual(frames, [[7, 8]]);
  assert.equal(ws.readyState, 3);
});

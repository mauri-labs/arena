import test from "node:test";
import assert from "node:assert/strict";
import { connectRoom } from "./rendezvous.js";
import { rendezvousBroker } from "./rendezvous-broker.js";
import { PROTOBUF, WireCodec } from "./match-v1.js";
import { GRID_SCHEMA } from "./grid.js";

const ROOM = "123e4567-e89b-42d3-a456-426614174000";
const TICKET = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
const RELEASE = "r-cascade";
const URL = "wss://intro.example.invalid/room";

function pinCodec() {
  const codec = new WireCodec();
  codec.encode({ type: "schema", matchId: ROOM, release: RELEASE, wireSchema: GRID_SCHEMA });
  return codec;
}

function copyBuffer(bytes) {
  const view = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
  return view.buffer.slice(view.byteOffset, view.byteOffset + view.byteLength);
}

function frameOf(bytes) {
  const view = bytes instanceof ArrayBuffer ? new Uint8Array(bytes) : new Uint8Array(bytes);
  return { kind: view[0], slot: view[1], payload: view.slice(2) };
}

function signalOf(payload, codec) {
  return codec.decode(payload).signal;
}

function withDeadline(promise, ms, label) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(Error(label)), ms);
    }),
  ]).finally(() => clearTimeout(timer));
}

function sdp(kind, id) {
  return [
    "v=0",
    "o=- 0 0 IN IP4 192.168.0.5",
    "s=-",
    "t=0 0",
    "c=IN IP4 192.168.0.5",
    "a=candidate:1 1 UDP 1 192.168.0.5 9 typ host",
    `a=${kind}:${id}`,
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
}

function installRtc(t, notify) {
  const world = { pcs: [], seq: 0 };
  const previous = globalThis.RTCPeerConnection;
  class MockPeerConnection {
    constructor(config) {
      this.config = config;
      this.localDescription = null;
      this.remoteDescription = null;
      this.connectionState = "new";
      this.iceConnectionState = "new";
      this.channels = [];
      this.closed = false;
      world.pcs.push(this);
      notify();
    }
    createDataChannel(label, options) {
      const local = new MockChannel(label, options);
      this.channels.push(local);
      return local;
    }
    async createOffer() {
      world.seq += 1;
      return { type: "offer", sdp: sdp("offer", world.seq) };
    }
    async createAnswer() {
      world.seq += 1;
      return { type: "answer", sdp: sdp("answer", world.seq) };
    }
    async setLocalDescription(description) {
      this.localDescription = { type: description.type, sdp: description.sdp };
    }
    async setRemoteDescription(description) {
      this.remoteDescription = { type: description.type, sdp: description.sdp };
      if (description.type !== "offer") return;
      const initiator = world.pcs.find((pc) =>
        pc !== this && pc.localDescription?.sdp === description.sdp && pc.channels.length
      );
      if (!initiator) return;
      for (const local of initiator.channels) {
        const remote = new MockChannel(local.label, {
          ordered: local.ordered,
          maxRetransmits: local.maxRetransmits,
          maxPacketLifeTime: local.maxPacketLifeTime,
        });
        local.pair = remote;
        remote.pair = local;
        this.channels.push(remote);
        queueMicrotask(() => this.ondatachannel?.({ channel: remote }));
      }
    }
    async addIceCandidate() {}
    close() {
      if (this.closed) return;
      this.closed = true;
      this.connectionState = "closed";
      this.iceConnectionState = "closed";
      this.onconnectionstatechange?.();
    }
    fail() {
      if (this.closed) return;
      this.connectionState = "failed";
      this.iceConnectionState = "failed";
      this.onconnectionstatechange?.();
      this.oniceconnectionstatechange?.();
    }
  }
  globalThis.RTCPeerConnection = MockPeerConnection;
  t.after(() => {
    if (previous) globalThis.RTCPeerConnection = previous;
    else delete globalThis.RTCPeerConnection;
  });
  return world;
}

function installBroker(t, notify) {
  const sockets = [];
  const api = rendezvousBroker();
  const previous = globalThis.WebSocket;
  t.after(() => {
    api.stop();
    if (previous) globalThis.WebSocket = previous;
    else delete globalThis.WebSocket;
  });
  globalThis.WebSocket = class {
    readyState = 0;
    bufferedAmount = 0;
    protocol = PROTOBUF;
    binaryType = "blob";
    sent = [];
    inbox = [];
    constructor(url, protocols) {
      this.url = String(url);
      this.protocols = protocols;
      this.conn = api.attach({
        send: (bytes) => {
          if (this.readyState === 3) return false;
          const copy = copyBuffer(bytes);
          this.inbox.push(new Uint8Array(copy));
          notify();
          this.onmessage?.({ data: copy });
          return true;
        },
        close: () => {
          if (this.readyState === 3) return;
          this.readyState = 3;
          notify();
          this.onclose?.();
        },
      });
      sockets.push(this);
      queueMicrotask(() => {
        if (this.readyState !== 0) return;
        this.readyState = 1;
        notify();
        this.onopen?.();
      });
    }
    send(data) {
      const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
      this.sent.push(bytes.slice());
      notify();
      this.conn.receive(bytes);
    }
    close() {
      if (this.readyState === 3) return;
      this.readyState = 3;
      this.conn.detach();
      notify();
      this.onclose?.();
    }
  };
  return { api, sockets };
}

function harness(t) {
  const listeners = new Set();
  const notify = () => {
    for (const fn of [...listeners]) fn();
  };
  const world = installRtc(t, notify);
  const broker = installBroker(t, notify);
  const peers = [];
  function waitUntil(pred, label) {
    if (pred()) return Promise.resolve();
    return withDeadline(new Promise((resolve) => {
      const check = () => {
        if (!pred()) return;
        listeners.delete(check);
        resolve();
      };
      listeners.add(check);
    }), 2000, label);
  }
  function join(opts) {
    const routes = [];
    const messages = [];
    const room = connectRoom({
      url: URL,
      room: ROOM,
      ticket: TICKET,
      release: RELEASE,
      iceServers: [],
      onRoute(mode) {
        routes.push(mode);
        notify();
      },
      ...opts,
    });
    const peer = {
      room,
      routes,
      messages,
      ws: broker.sockets[broker.sockets.length - 1],
      get socket() { return room.socket; },
      get grant() { return room.grant; },
    };
    room.socket.onmessage = ({ data }) => {
      messages.push(new Uint8Array(data));
      notify();
    };
    room.socket.onopen = () => notify();
    room.socket.onclose = () => notify();
    peers.push(peer);
    return peer;
  }
  t.after(() => {
    for (const peer of peers) {
      try { peer.socket.close(); } catch {}
    }
  });
  return { world, broker, peers, waitUntil, join, notify };
}

function signals(ws, codec) {
  return ws.inbox
    .filter((bytes) => bytes[0] === 5)
    .map((bytes) => ({ slot: bytes[1], signal: signalOf(bytes.slice(2), codec) }));
}

function sentSignals(ws, codec) {
  return ws.sent
    .filter((bytes) => bytes[0] === 5)
    .map((bytes) => ({ slot: bytes[1], signal: signalOf(bytes.slice(2), codec) }));
}

async function startCascade(h, count, allowRelay) {
  const codec = pinCodec();
  const host = h.join({ count, creator: true, allowRelay });
  await h.waitUntil(() => host.socket.readyState === 1, "host open");
  const guests = [];
  for (let i = 1; i < count; i++) {
    const guest = h.join({ count, creator: false, allowRelay });
    guests.push(guest);
    await h.waitUntil(() => guest.socket.readyState === 1 || guest.ws.inbox.some((b) => b[0] === 3), "guest accept");
  }
  await h.waitUntil(() => {
    const started = guests.every((guest) =>
      signals(guest.ws, codec).some((row) => row.signal.startsWith("cascade:start:"))
    );
    return started && h.world.pcs.length === 2 * (count - 1);
  }, "cascade negotiate");
  await h.waitUntil(() => guests.every((guest) =>
    signals(guest.ws, codec).some((row) => row.signal.startsWith("rtc:"))
  ), "rtc offers");
  await h.waitUntil(() => guests.every((guest) =>
    sentSignals(guest.ws, codec).some((row) => row.signal.startsWith("rtc:"))
  ), "rtc answers");
  return { host, guests, codec };
}

test("cascade pair negotiates hello, start and RTC over kind 5", async (t) => {
  const h = harness(t);
  const { host, guests, codec } = await startCascade(h, 2, false);
  const guest = guests[0];
  const guestSignals = sentSignals(guest.ws, codec).map((row) => row.signal);
  assert.equal(guestSignals[0], "cascade:hello:direct");
  assert.equal(guestSignals.some((signal) => signal.startsWith("rtc:")), true);
  assert.equal(signals(host.ws, codec).some((row) => row.signal === "cascade:hello:direct" && row.slot === 1), true);
  assert.equal(signals(guest.ws, codec).some((row) => row.signal === "cascade:start:direct"), true);
  assert.equal(sentSignals(host.ws, codec).some((row) => row.signal.startsWith("rtc:")), true);
  assert.equal(guest.ws.sent.some((bytes) => bytes[0] === 4), false);
  assert.equal(host.ws.sent.some((bytes) => bytes[0] === 4), false);
  assert.deepEqual(host.routes, []);
  assert.deepEqual(guest.routes, []);
});

test("cascade 3-player waits for both hellos then negotiates each slot on kind 5", async (t) => {
  const h = harness(t);
  const codec = pinCodec();
  const host = h.join({ count: 3, creator: true, allowRelay: true });
  await h.waitUntil(() => host.socket.readyState === 1, "host open");
  const first = h.join({ count: 3, creator: false, allowRelay: true });
  await h.waitUntil(() => signals(host.ws, codec).some((row) => row.signal === "cascade:hello:auto-relay" && row.slot === 1), "first hello");
  assert.equal(sentSignals(host.ws, codec).some((row) => row.signal.startsWith("cascade:start:")), false);
  assert.equal(h.world.pcs.length, 0);
  const second = h.join({ count: 3, creator: false, allowRelay: true });
  await h.waitUntil(() =>
    signals(first.ws, codec).some((row) => row.signal === "cascade:start:auto-relay") &&
    signals(second.ws, codec).some((row) => row.signal === "cascade:start:auto-relay") &&
    h.world.pcs.length === 4
  , "both slots start");
  await h.waitUntil(() =>
    signals(first.ws, codec).some((row) => row.signal.startsWith("rtc:")) &&
    signals(second.ws, codec).some((row) => row.signal.startsWith("rtc:"))
  , "rtc offers");
  assert.equal(signals(host.ws, codec).some((row) => row.signal === "cascade:hello:auto-relay" && row.slot === 2), true);
  assert.equal(sentSignals(host.ws, codec).filter((row) => row.signal === "cascade:start:auto-relay").length, 2);
  assert.equal(first.ws.inbox.some((bytes) => bytes[0] === 4), false);
  assert.equal(second.ws.inbox.some((bytes) => bytes[0] === 4), false);
});

test("pair ICE failure cannot relay applications when allowRelay is false", async (t) => {
  const h = harness(t);
  const { host, guests } = await startCascade(h, 2, false);
  const guest = guests[0];
  for (const pc of h.world.pcs) pc.fail();
  await h.waitUntil(() => host.socket.readyState === 3 && guest.socket.readyState === 3, "pair closed");
  assert.deepEqual(host.routes, []);
  assert.deepEqual(guest.routes, []);
  assert.throws(() => guest.socket.send(new WireCodec().encode({ type: "auth", ticket: guest.grant, protocol: 1 })), /Not admitted/);
  assert.equal(host.messages.length, 0);
  assert.equal(guest.messages.length, 0);
});

test("3-player ICE failure cannot relay applications when allowRelay is false", async (t) => {
  const h = harness(t);
  const { host, guests } = await startCascade(h, 3, false);
  for (const pc of h.world.pcs) pc.fail();
  await h.waitUntil(() => host.socket.readyState === 3 && guests.every((guest) => guest.socket.readyState === 3), "room closed");
  assert.deepEqual(host.routes, []);
  for (const guest of guests) {
    assert.deepEqual(guest.routes, []);
    assert.throws(() => guest.socket.send(new WireCodec().encode({ type: "auth", ticket: guest.grant, protocol: 1 })), /Not admitted/);
    assert.equal(guest.messages.length, 0);
  }
  assert.equal(host.messages.length, 0);
});

test("pair Auto accepts relay after ICE failure and carries applications", async (t) => {
  const h = harness(t);
  const { host, guests, codec } = await startCascade(h, 2, true);
  const guest = guests[0];
  for (const pc of h.world.pcs) pc.fail();
  await h.waitUntil(() => host.routes.includes("relay") && guest.routes.includes("relay"), "auto relay");
  assert.equal(guest.socket.readyState, 1);
  assert.equal(host.socket.readyState, 1);
  guest.socket.send(new WireCodec().encode({ type: "auth", ticket: guest.grant, protocol: 1 }));
  await h.waitUntil(() => guest.messages.length >= 1, "guest schema");
  const schema = codec.decode(guest.messages[0]);
  assert.equal(schema.type, "schema");
  assert.equal(schema.matchId, ROOM);
  assert.equal(guest.ws.inbox.some((bytes) => bytes[0] === 4), true);
});

test("3-player Auto accepts relay after ICE failure and carries applications", async (t) => {
  const h = harness(t);
  const { host, guests, codec } = await startCascade(h, 3, true);
  for (const pc of h.world.pcs) pc.fail();
  await h.waitUntil(() => host.routes.includes("relay") && guests.every((guest) => guest.routes.includes("relay")), "auto relay");
  for (const guest of guests) {
    assert.equal(guest.socket.readyState, 1);
    guest.socket.send(new WireCodec().encode({ type: "auth", ticket: guest.grant, protocol: 1 }));
  }
  await h.waitUntil(() => guests.every((guest) => guest.messages.length >= 1), "guest schemas");
  for (const guest of guests) {
    const schema = codec.decode(guest.messages[0]);
    assert.equal(schema.type, "schema");
    assert.equal(schema.matchId, ROOM);
    assert.equal(guest.ws.inbox.some((bytes) => bytes[0] === 4), true);
  }
  assert.equal(host.socket.readyState, 1);
});

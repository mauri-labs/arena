import test from "node:test";
import assert from "node:assert/strict";
import { PROTOBUF, WireCodec } from "./match-v1.js";
import { discoveryBroker } from "./discovery-broker.js";

const ORIGIN = "https://arena.test";
const PATH = "/discovery";
const PHONE = "http://127.0.0.1:4288";
const TOPIC = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const OTHER = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
const SCHEMA = { Input: {}, View: {}, Result: {} };
const PREAUTH_MS = 5000;
const EXPIRY_MS = 30 * 60 * 1000;

function pin(codec) {
  codec.schema = { Input: {}, View: {}, Result: {} };
  codec.matchId = undefined;
  codec.round = undefined;
  return codec;
}

function clientCodec() {
  const codec = pin(new WireCodec());
  return {
    schema: () => {
      const bytes = codec.encode({ type: "schema", wireSchema: SCHEMA });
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

function headerMap(values) {
  return {
    get(name) {
      const key = String(name).toLowerCase();
      return Object.prototype.hasOwnProperty.call(values, key) ? values[key] : null;
    },
  };
}

function makeReq({
  url = ORIGIN + PATH,
  origin = ORIGIN,
  protocol = PROTOBUF,
} = {}) {
  const values = {};
  if (origin != null) values.origin = origin;
  if (protocol != null) values["sec-websocket-protocol"] = protocol;
  return { url, headers: headerMap(values) };
}

function makeServer() {
  return {
    calls: [],
    upgrade(req, opts) {
      this.calls.push({ req, opts });
      return true;
    },
  };
}

function makeWs(data = { discovery: true }) {
  return {
    data,
    readyState: 1,
    bufferedAmount: 0,
    sent: [],
    closed: null,
    send(bytes) {
      this.sent.push(bytes);
      return bytes.byteLength ?? bytes.length;
    },
    close(code, reason) {
      this.closed = { code, reason };
      this.readyState = 3;
    },
  };
}

function broker(overrides = {}) {
  return discoveryBroker({
    origin: ORIGIN,
    path: PATH,
    WireCodec,
    ...overrides,
  });
}

function connect(b, req = makeReq()) {
  const server = makeServer();
  const result = b.upgrade(req, server);
  assert.equal(result, undefined);
  assert.equal(server.calls.length, 1);
  assert.equal(server.calls[0].opts.data.discovery, true);
  const ws = makeWs({ ...server.calls[0].opts.data });
  const codec = clientCodec();
  b.websocket.open(ws);
  return { ws, codec, server };
}

function signalsOf(ws, codec, from = 0) {
  return ws.sent.slice(from).map((bytes) => codec.decode(bytes));
}

test("upgrade accepts same-origin and phone, marks discovery and selects protobuf", () => {
  const b = broker();
  const server = makeServer();
  assert.equal(b.upgrade(makeReq(), server), undefined);
  assert.equal(server.calls[0].opts.data.discovery, true);
  assert.equal(server.calls[0].opts.headers["Sec-WebSocket-Protocol"], PROTOBUF);

  const phone = makeServer();
  assert.equal(b.upgrade(makeReq({ origin: PHONE, url: "http://127.0.0.1:4288" + PATH }), phone), undefined);
  assert.equal(phone.calls[0].opts.data.discovery, true);
});

test("upgrade rejects foreign origin, query, wrong path, credentials and json protocol", () => {
  const b = broker();
  const cases = [
    makeReq({ origin: "https://evil.test" }),
    makeReq({ origin: null }),
    makeReq({ origin: "http://localhost:4288" }),
    makeReq({ url: ORIGIN + PATH + "?topic=" + TOPIC }),
    makeReq({ url: ORIGIN + PATH + "/" }),
    makeReq({ url: ORIGIN + "/other" }),
    makeReq({ url: "https://user:pass@arena.test" + PATH }),
    makeReq({ protocol: "arena.json.v1" }),
    makeReq({ protocol: null }),
  ];
  for (const req of cases) {
    const server = makeServer();
    const result = b.upgrade(req, server);
    assert.equal(server.calls.length, 0);
    assert.notEqual(result, undefined);
  }
});

test("open marks routing flag, sends empty schema and expires idle preauth sockets", (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const waiting = [];
  const b = broker({ onWaiting: () => waiting.push(1) });
  const { ws, codec } = connect(b);
  assert.equal(ws.data.discovery, true);
  assert.deepEqual(codec.decode(ws.sent[0]), { type: "schema", wireSchema: SCHEMA });
  t.mock.timers.tick(PREAUTH_MS - 1);
  assert.equal(ws.closed, null);
  t.mock.timers.tick(1);
  assert.ok(ws.closed);
  assert.deepEqual(waiting, []);
});

test("watch sends ready, notifies existing members with peer and calls onWaiting", () => {
  const waiting = [];
  const b = broker({ onWaiting: () => waiting.push(1) });
  const a = connect(b);
  const bPeer = connect(b);
  a.codec.decode(a.ws.sent[0]);
  bPeer.codec.decode(bPeer.ws.sent[0]);

  b.websocket.message(a.ws, a.codec.signal("watch:" + TOPIC));
  assert.deepEqual(signalsOf(a.ws, a.codec, 1), [{ type: "signal", signal: "ready" }]);
  assert.deepEqual(waiting, [1]);

  b.websocket.message(bPeer.ws, bPeer.codec.signal("watch:" + TOPIC));
  assert.deepEqual(signalsOf(bPeer.ws, bPeer.codec, 1), [{ type: "signal", signal: "ready" }]);
  assert.deepEqual(signalsOf(a.ws, a.codec, 2), [{ type: "signal", signal: "peer" }]);
  assert.deepEqual(waiting, [1, 1]);
});

test("relays opaque printable msg frames only to other members of the same topic", () => {
  const b = broker();
  const a = connect(b);
  const c = connect(b);
  const outsider = connect(b);
  for (const peer of [a, c, outsider]) peer.codec.decode(peer.ws.sent[0]);
  b.websocket.message(a.ws, a.codec.signal("watch:" + TOPIC));
  b.websocket.message(c.ws, c.codec.signal("watch:" + TOPIC));
  b.websocket.message(outsider.ws, outsider.codec.signal("watch:" + OTHER));

  const payload = "msg:rtc:offer sdp=v=0";
  const beforeA = a.ws.sent.length;
  const beforeC = c.ws.sent.length;
  const beforeOut = outsider.ws.sent.length;
  b.websocket.message(a.ws, a.codec.signal(payload));
  assert.equal(a.ws.sent.length, beforeA);
  assert.deepEqual(signalsOf(c.ws, c.codec, beforeC), [{ type: "signal", signal: payload }]);
  assert.equal(outsider.ws.sent.length, beforeOut);

  const maxPayload = "msg:" + "a".repeat(24576);
  const beforeMax = c.ws.sent.length;
  b.websocket.message(a.ws, a.codec.signal(maxPayload));
  assert.equal(a.ws.closed, null);
  assert.deepEqual(signalsOf(c.ws, c.codec, beforeMax), [{ type: "signal", signal: maxPayload }]);
});

test("late joiners receive no history and closed members leave the topic", () => {
  const b = broker();
  const a = connect(b);
  const c = connect(b);
  a.codec.decode(a.ws.sent[0]);
  c.codec.decode(c.ws.sent[0]);
  b.websocket.message(a.ws, a.codec.signal("watch:" + TOPIC));
  b.websocket.message(a.ws, a.codec.signal("msg:hello"));
  b.websocket.message(c.ws, c.codec.signal("watch:" + TOPIC));
  assert.deepEqual(signalsOf(c.ws, c.codec, 1), [{ type: "signal", signal: "ready" }]);

  b.websocket.close(a.ws);
  const late = connect(b);
  late.codec.decode(late.ws.sent[0]);
  const beforeC = c.ws.sent.length;
  b.websocket.message(late.ws, late.codec.signal("watch:" + TOPIC));
  assert.deepEqual(signalsOf(late.ws, late.codec, 1), [{ type: "signal", signal: "ready" }]);
  assert.deepEqual(signalsOf(c.ws, c.codec, beforeC), [{ type: "signal", signal: "peer" }]);
});

test("rejects invalid watch topics, text frames, preauth messages and non-msg relays", () => {
  const b = broker();
  const badTopic = connect(b);
  badTopic.codec.decode(badTopic.ws.sent[0]);
  b.websocket.message(badTopic.ws, badTopic.codec.signal("watch:" + TOPIC.toUpperCase()));
  assert.ok(badTopic.ws.closed);

  const text = connect(b);
  text.codec.decode(text.ws.sent[0]);
  b.websocket.message(text.ws, "watch:" + TOPIC);
  assert.ok(text.ws.closed);

  const early = connect(b);
  early.codec.decode(early.ws.sent[0]);
  b.websocket.message(early.ws, early.codec.signal("msg:nope"));
  assert.ok(early.ws.closed);

  const live = connect(b);
  live.codec.decode(live.ws.sent[0]);
  b.websocket.message(live.ws, live.codec.signal("watch:" + TOPIC));
  b.websocket.message(live.ws, live.codec.signal("msg:bad\n"));
  assert.ok(live.ws.closed);
});

test("limits a topic to 12 sockets and expires watched sockets at 30 minutes", (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const b = broker();
  const members = [];
  for (let i = 0; i < 12; i++) {
    const peer = connect(b);
    peer.codec.decode(peer.ws.sent[0]);
    b.websocket.message(peer.ws, peer.codec.signal("watch:" + TOPIC));
    members.push(peer);
    assert.equal(peer.ws.closed, null);
  }
  const extra = connect(b);
  extra.codec.decode(extra.ws.sent[0]);
  b.websocket.message(extra.ws, extra.codec.signal("watch:" + TOPIC));
  assert.ok(extra.ws.closed);

  t.mock.timers.tick(EXPIRY_MS - 1);
  assert.equal(members[0].ws.closed, null);
  t.mock.timers.tick(1);
  assert.ok(members[0].ws.closed);
});

test("closes sockets that exceed rate, backpressure or oversized msg bounds", () => {
  const b = broker();
  const slow = connect(b);
  slow.codec.decode(slow.ws.sent[0]);
  b.websocket.message(slow.ws, slow.codec.signal("watch:" + TOPIC));
  slow.ws.bufferedAmount = 70000;
  const other = connect(b);
  other.codec.decode(other.ws.sent[0]);
  b.websocket.message(other.ws, other.codec.signal("watch:" + TOPIC));
  b.websocket.message(other.ws, other.codec.signal("msg:stall"));
  assert.ok(slow.ws.closed);

  const flood = connect(b);
  flood.codec.decode(flood.ws.sent[0]);
  b.websocket.message(flood.ws, flood.codec.signal("watch:" + TOPIC));
  for (let i = 0; i < 80 && !flood.ws.closed; i++) {
    b.websocket.message(flood.ws, flood.codec.signal("msg:x"));
  }
  assert.ok(flood.ws.closed);

  const huge = connect(b);
  huge.codec.decode(huge.ws.sent[0]);
  b.websocket.message(huge.ws, huge.codec.signal("watch:" + TOPIC));
  b.websocket.message(huge.ws, huge.codec.signal("msg:" + "a".repeat(24577)));
  assert.ok(huge.ws.closed);
});

test("rejects a 65th socket and constructor arguments that are not exact", () => {
  assert.throws(() => discoveryBroker({ origin: ORIGIN + "/", path: PATH, WireCodec }), TypeError);
  assert.throws(() => discoveryBroker({ origin: ORIGIN, path: PATH + "?x=1", WireCodec }), TypeError);
  const b = broker();
  const held = [];
  for (let i = 0; i < 64; i++) held.push(connect(b).ws);
  const server = makeServer();
  const result = b.upgrade(makeReq(), server);
  assert.equal(server.calls.length, 0);
  assert.notEqual(result, undefined);
  b.websocket.close(held[0]);
  const again = makeServer();
  assert.equal(b.upgrade(makeReq(), again), undefined);

  const pending = broker();
  for (let i = 0; i < 64; i++) {
    const server = makeServer();
    assert.equal(pending.upgrade(makeReq(), server), undefined);
    assert.equal(server.calls.length, 1);
  }
  const blocked = makeServer();
  const denied = pending.upgrade(makeReq(), blocked);
  assert.equal(blocked.calls.length, 0);
  assert.notEqual(denied, undefined);
});

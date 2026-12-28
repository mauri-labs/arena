import test from "node:test";
import assert from "node:assert/strict";
import { PROTOBUF, WireCodec } from "./match-v1.js";
import { discoverPeers, webSocketSource } from "./grid-discovery.js";

const TOPIC = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const URL = "wss://arena.test/discovery";
const SCHEMA = { Input: {}, View: {}, Result: {} };
const flush = () => new Promise((resolve) => setImmediate(resolve));

function pin(codec) {
  codec.schema = { Input: {}, View: {}, Result: {} };
  codec.matchId = undefined;
  codec.round = undefined;
  return codec;
}

function serverCodec() {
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

function fakeSource(log) {
  return ({ message, available, closed }) => {
    const handle = {
      sent: [],
      closed: 0,
      send(text) { handle.sent.push(text); },
      close() { handle.closed++; closed(); },
      message,
      available,
      gone: closed,
    };
    log.push(handle);
    return handle;
  };
}

test("discoverPeers fans out bounded ASCII text to available sources", () => {
  const handles = [];
  const got = [];
  let available = 0;
  const peers = discoverPeers({
    sources: [fakeSource(handles), fakeSource(handles)],
    onMessage: (text) => got.push(text),
    onAvailable: () => { available++; },
  });
  peers.send("hello");
  assert.deepEqual(handles.map((h) => h.sent), [[], []]);
  handles[0].available();
  handles[0].available();
  assert.equal(available, 2);
  peers.send("hello");
  assert.deepEqual(handles[0].sent, ["hello"]);
  assert.deepEqual(handles[1].sent, []);
  handles[1].available();
  peers.send("both");
  assert.deepEqual(handles[0].sent, ["hello", "both"]);
  assert.deepEqual(handles[1].sent, ["both"]);
  handles[0].gone();
  peers.send("after-close");
  assert.deepEqual(handles[0].sent, ["hello", "both"]);
  assert.deepEqual(handles[1].sent, ["both", "after-close"]);
  handles[0].available();
  peers.send("again");
  assert.deepEqual(handles[0].sent, ["hello", "both", "again"]);
  handles[0].message("from-a");
  handles[1].message("from-b");
  assert.deepEqual(got, ["from-a", "from-b"]);
  peers.send("x".repeat(24576));
  assert.equal(handles[0].sent.at(-1).length, 24576);
  assert.equal(peers.send("x".repeat(24577)), false);
  assert.equal(peers.send("caf\u00e9"), false);
  handles[0].message("caf\u00e9");
  handles[0].message("x".repeat(24577));
  assert.deepEqual(got, ["from-a", "from-b"]);
  peers.close();
  peers.close();
  peers.send("after");
  handles[0].available();
  handles[0].message("late");
  assert.equal(handles[0].closed, 1);
  assert.equal(handles[1].closed, 1);
  assert.deepEqual(got, ["from-a", "from-b"]);
  assert.equal(available, 4);
});

test("discoverPeers isolates source and callback errors", () => {
  const handles = [];
  const got = [];
  const peers = discoverPeers({
    sources: [
      () => { throw Error("boom"); },
      fakeSource(handles),
      ({ available }) => {
        const handle = {
          send() { throw Error("send"); },
          close() { throw Error("close"); },
        };
        handles.push(handle);
        available();
        return handle;
      },
      fakeSource(handles),
    ],
    onMessage: (text) => {
      got.push(text);
      throw Error("message");
    },
    onAvailable: () => { throw Error("available"); },
  });
  handles[0].available();
  handles[2].available();
  assert.equal(peers.send("ok"), true);
  assert.deepEqual(handles[0].sent, ["ok"]);
  assert.deepEqual(handles[2].sent, ["ok"]);
  handles[0].message("kept");
  assert.deepEqual(got, ["kept"]);
  peers.close();
  peers.close();
});

test("webSocketSource rejects credentials, query and invalid topics", () => {
  assert.throws(() => webSocketSource({ url: "wss://user:pass@arena.test/discovery", topic: TOPIC }), /Credentials/);
  assert.throws(() => webSocketSource({ url: "wss://arena.test/discovery?ticket=1", topic: TOPIC }), /Credentials/);
  assert.throws(() => webSocketSource({ url: URL, topic: "ABC" }), /topic/);
  assert.throws(() => webSocketSource({ url: URL, topic: TOPIC.toUpperCase() }), /topic/);
});

test("webSocketSource watches with protobuf signals and retries only on events", async (t) => {
  const sockets = installSockets(t);
  const events = new EventTarget();
  const srv = serverCodec();
  const got = [];
  let available = 0;
  const peers = discoverPeers({
    sources: [webSocketSource({ url: URL, topic: TOPIC, events })],
    onMessage: (text) => got.push(text),
    onAvailable: () => { available++; },
  });
  t.after(() => peers.close());

  assert.equal(sockets.length, 1);
  const ws = sockets[0];
  assert.equal(ws.url.includes("?"), false);
  assert.equal(ws.url.includes("@"), false);
  assert.equal([].concat(ws.protocols).includes(PROTOBUF), true);
  assert.equal(ws.binaryType, "arraybuffer");
  ws.open();
  assert.deepEqual(srv.decode(ws.sent[0]), { type: "signal", signal: "watch:" + TOPIC });
  peers.send("early");
  assert.equal(ws.sent.length, 1);
  events.dispatchEvent(new Event("online"));
  events.dispatchEvent(new Event("mauri-discovery"));
  assert.equal(sockets.length, 1);

  ws.deliver(srv.schema());
  ws.deliver(srv.signal("ready"));
  assert.equal(available, 1);
  ws.deliver(srv.signal("peer"));
  assert.equal(available, 2);
  peers.send("sdp");
  assert.deepEqual(srv.decode(ws.sent.at(-1)), { type: "signal", signal: "msg:sdp" });
  ws.deliver(srv.signal("msg:offer"));
  ws.deliver(srv.signal("msg:caf\u00e9"));
  assert.deepEqual(got, ["offer"]);

  ws.close();
  await flush();
  assert.equal(sockets.length, 1);
  peers.send("offline");
  events.dispatchEvent(new Event("online"));
  assert.equal(sockets.length, 2);
  const again = sockets[1];
  again.open();
  assert.deepEqual(srv.decode(again.sent[0]), { type: "signal", signal: "watch:" + TOPIC });
  again.deliver(srv.signal("ready"));
  assert.equal(available, 3);
  peers.send("back");
  assert.deepEqual(srv.decode(again.sent.at(-1)), { type: "signal", signal: "msg:back" });

  again.close();
  await flush();
  events.dispatchEvent(new Event("online"));
  sockets[2].close();
  await flush();
  assert.equal(sockets.length, 3);
  events.dispatchEvent(new Event("mauri-discovery"));
  assert.equal(sockets.length, 4);
  sockets[3].open("arena.json.v1");
  await flush();
  assert.equal(sockets.length, 4);

  peers.close();
  peers.close();
  events.dispatchEvent(new Event("online"));
  events.dispatchEvent(new Event("mauri-discovery"));
  await flush();
  assert.equal(sockets.length, 4);
});

test("webSocketSource stays disconnected until a retry event", async (t) => {
  const sockets = installSockets(t);
  const events = new EventTarget();
  const source = webSocketSource({ url: "https://arena.test/discovery", topic: TOPIC, events });
  const handle = source({ message() {}, available() {}, closed() {} });
  t.after(() => handle.close());
  assert.equal(sockets[0].url, "wss://arena.test/discovery");
  sockets[0].close();
  await flush();
  assert.equal(sockets.length, 1);
  events.dispatchEvent(new Event("online"));
  assert.equal(sockets.length, 2);
  sockets[1].open();
  events.dispatchEvent(new Event("mauri-discovery"));
  assert.equal(sockets.length, 2);
});

test("webSocketSource drops bad frames and waits for a retry event", async (t) => {
  const sockets = installSockets(t);
  const events = new EventTarget();
  const srv = serverCodec();
  let available = 0;
  let downs = 0;
  const source = webSocketSource({ url: URL, topic: TOPIC, events });
  const handle = source({
    message() {},
    available() { available++; },
    closed() { downs++; },
  });
  t.after(() => handle.close());
  sockets[0].open();
  sockets[0].deliver(srv.schema());
  sockets[0].deliver(srv.signal("ready"));
  assert.equal(available, 1);
  assert.equal(handle.send("ok"), true);
  sockets[0].onmessage?.({ data: "watch:" + TOPIC });
  await flush();
  assert.equal(downs, 1);
  assert.equal(sockets.length, 1);
  assert.equal(handle.send("late"), false);
  events.dispatchEvent(new Event("online"));
  assert.equal(sockets.length, 2);
  sockets[1].open();
  const bad = pin(new WireCodec());
  sockets[1].deliver(bad.encode({
    type: "schema",
    matchId: "m1",
    wireSchema: SCHEMA,
  }));
  await flush();
  assert.equal(downs, 2);
  assert.equal(sockets.length, 2);
  events.dispatchEvent(new Event("mauri-discovery"));
  assert.equal(sockets.length, 3);
});

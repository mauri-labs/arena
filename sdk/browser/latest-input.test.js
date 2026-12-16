import test from "node:test";
import assert from "node:assert/strict";
import {
  connectMatch,
  WireCodec,
  PROTOBUF,
  JSON_PROTOCOL,
} from "./match-v1.js";

const SCHEMA = {
  Input: { x: [1, "sint32"] },
  View: { n: [1, "uint32"] },
  Result: { ok: [1, "bool"] },
};

const flush = () => new Promise((r) => setImmediate(r));
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

function frame(bytes) {
  const out = new Uint8Array(4 + bytes.length);
  new DataView(out.buffer).setUint32(0, bytes.length);
  out.set(bytes, 4);
  return out;
}

function be32(n) {
  const out = new Uint8Array(4);
  new DataView(out.buffer).setUint32(0, n);
  return out;
}

function serverCodec() {
  const codec = new WireCodec();
  return {
    schema() {
      return codec.encode({
        type: "schema",
        matchId: "m",
        release: "r1",
        wireSchema: SCHEMA,
      });
    },
    state(processedAck = 0) {
      return codec.encode({
        type: "state",
        matchId: "m",
        tick: 1,
        processedAck,
        view: { n: 0 },
      });
    },
    decodeInput(bytes) {
      return codec.decode(bytes);
    },
  };
}

function installTransport(
  t,
  { reply = 3, maxDatagramSize = 1200, gateDatagrams = false, wtFails = false } = {},
) {
  const sessions = [];
  const sockets = [];
  const previous = [globalThis.WebSocket, globalThis.WebTransport];
  t.after(() => {
    [globalThis.WebSocket, globalThis.WebTransport] = previous;
  });

  globalThis.WebSocket = class {
    static OPEN = 1;
    readyState = 1;
    protocol = "";
    constructor(url, protocols) {
      this.url = String(url);
      const list = protocols == null ? [] : [].concat(protocols);
      this.requested = list;
      this.protocol = list.length === 1 ? list[0] : JSON_PROTOCOL;
      sockets.push(this);
      queueMicrotask(() => this.onopen?.());
    }
    send(data) {
      (this.sent ||= []).push(data);
    }
    close(code = 1000) {
      if (this.readyState === 3) return;
      this.readyState = 3;
      this.onclose?.({ code });
    }
  };

  globalThis.WebTransport = class {
    constructor() {
      if (wtFails) {
        this.ready = Promise.reject(new Error("WebTransport unavailable"));
        this.closed = new Promise(() => {});
        sessions.push(this);
        return;
      }
      this.offers = [];
      this.streamWrites = [];
      this.datagramWrites = [];
      this.holdDatagrams = gateDatagrams;
      this.releaseDatagrams = () => {};
      this.closed = new Promise((resolve) => {
        this.end = resolve;
      });
      this.ready = Promise.resolve();
      this.calls = 0;
      let unlock = () => {};
      const blocked = gateDatagrams
        ? new Promise((r) => {
            unlock = r;
            this.releaseDatagrams = () => {
              this.holdDatagrams = false;
              r();
            };
          })
        : null;
      this.datagrams = {
        maxDatagramSize,
        writable: new WritableStream({
          write: async (data) => {
            this.datagramWrites.push(Uint8Array.from(data));
            if (this.holdDatagrams) await blocked;
          },
        }),
        readable: new ReadableStream({
          start: (c) => {
            this.dgIn = c;
          },
        }),
      };
      this.stream = {
        writable: new WritableStream({
          write: (data) => {
            const bytes = Uint8Array.from(data);
            this.streamWrites.push(bytes);
            if (bytes.length === 1) this.offers.push(bytes[0]);
          },
        }),
        readable: new ReadableStream({
          start: (c) => {
            this.rx = c;
            queueMicrotask(() => c.enqueue(Uint8Array.of(reply)));
          },
        }),
      };
      sessions.push(this);
      void unlock;
    }
    createBidirectionalStream() {
      return this.stream;
    }
    close() {
      this.calls++;
      this.end?.({ closeCode: 0 });
    }
  };

  return { sessions, sockets };
}

async function connectWsOnly(t, { encoding = "auto" } = {}) {
  const env = installTransport(t);
  const codec = new WireCodec();
  const client = connectMatch({
    encoding,
    context: {
      matchId: "m",
      ticket: "t",
      release: "r1",
      wsUrl: "wss://example.org/ws/m",
    },
  });
  t.after(() => client.dispose());
  await flush();
  return { client, ws: env.sockets[0], codec, env };
}

async function syncLatest(t, opts) {
  const env = installTransport(t, opts);
  const wire = serverCodec();
  const sent = [];
  const acks = [];
  const client = connectMatch({
    inputDelivery: "latest",
    context: {
      matchId: "m",
      ticket: "t",
      release: "r1",
      wtUrl: "https://example.org/wt/m",
      wsUrl: "wss://example.org/ws/m",
    },
    onInputSent: (seq, mode) => sent.push([seq, mode]),
    onAck: (seq, mode) => acks.push([seq, mode]),
  });
  t.after(() => client.dispose());
  await flush();
  const wt = env.sessions[0];
  assert.ok(wt);
  await flush();
  wt.rx.enqueue(frame(wire.schema()));
  await flush();
  wt.rx.enqueue(frame(wire.state(0)));
  await flush();
  return { client, wt, wire, sent, acks, sockets: env.sockets };
}

test("latest negotiates offer 3 and delivers replaceable datagrams with ordered acks", async (t) => {
  const { client, wt, wire, sent, acks } = await syncLatest(t);
  assert.deepEqual(wt.offers, [3]);
  assert.equal(client.sendInput({ x: 1 }), true);
  assert.equal(client.sendInput({ x: 2 }), true);
  await flush();
  assert.deepEqual(sent, [
    [1, "latest"],
    [2, "latest"],
  ]);
  assert.ok(wt.datagramWrites.length >= 1);
  const last = wire.decodeInput(wt.datagramWrites.at(-1));
  assert.equal(last.type, "input");
  assert.equal(last.seq, 2);
  assert.equal(last.payload.x, 2);
  wt.dgIn.enqueue(be32(0));
  wt.dgIn.enqueue(be32(2));
  wt.dgIn.enqueue(be32(1));
  wt.dgIn.enqueue(be32(2));
  await flush();
  assert.deepEqual(
    acks.filter((a) => a[1] === "latest"),
    [[2, "latest"]],
  );
  assert.deepEqual(acks, [[2, "latest"]]);
});

test("latest retries absolute value after loss while unacked", async (t) => {
  const { client, wt, wire } = await syncLatest(t);
  assert.equal(client.sendInput({ x: 9 }), true);
  await flush();
  const before = wt.datagramWrites.length;
  assert.ok(before >= 1);
  await wait(120);
  await flush();
  assert.ok(wt.datagramWrites.length > before);
  const again = wire.decodeInput(wt.datagramWrites.at(-1));
  assert.equal(again.seq, 1);
  assert.equal(again.payload.x, 9);
  wt.dgIn.enqueue(be32(1));
  await flush();
  const mid = wt.datagramWrites.length;
  await wait(120);
  await flush();
  assert.equal(wt.datagramWrites.length, mid);
});

test("dispose clears retries and ignores late datagram acks", async (t) => {
  const { client, wt, acks } = await syncLatest(t);
  assert.equal(client.sendInput({ x: 3 }), true);
  await flush();
  client.dispose();
  const marked = acks.length;
  wt.dgIn.enqueue(be32(1));
  await wait(120);
  await flush();
  assert.equal(acks.length, marked);
  assert.ok(wt.calls >= 1);
});

test("server mode 2 keeps reliable inputs without datagrams", async (t) => {
  const { client, wt, sent } = await syncLatest(t, { reply: 2 });
  assert.deepEqual(wt.offers, [3]);
  assert.equal(client.sendInput({ x: 4 }), true);
  await flush();
  assert.deepEqual(sent, [[1, undefined]]);
  assert.equal(wt.datagramWrites.length, 0);
  assert.ok(wt.streamWrites.some((b) => b.length > 4));
});

test("unsolicited codec 3 rejects direct session and opens WebSocket", async (t) => {
  const env = installTransport(t, { reply: 3 });
  const client = connectMatch({
    context: {
      matchId: "m",
      ticket: "t",
      wtUrl: "https://example.org/wt/m",
      wsUrl: "wss://example.org/ws/m",
    },
  });
  t.after(() => client.dispose());
  await flush();
  await wait(20);
  await flush();
  assert.deepEqual(env.sessions[0].offers, [2]);
  assert.ok(env.sockets.length >= 1);
});

test("one in-flight datagram plus replaceable latest keeps newest payload", async (t) => {
  const { client, wt, wire, sent } = await syncLatest(t, { gateDatagrams: true });
  assert.equal(client.sendInput({ x: 1 }), true);
  await flush();
  assert.equal(client.sendInput({ x: 2 }), true);
  assert.equal(client.sendInput({ x: 3 }), true);
  await flush();
  assert.deepEqual(sent, [
    [1, "latest"],
    [2, "latest"],
    [3, "latest"],
  ]);
  assert.equal(wt.datagramWrites.length, 1);
  assert.equal(wire.decodeInput(wt.datagramWrites[0]).payload.x, 1);
  wt.releaseDatagrams();
  await flush();
  await flush();
  assert.ok(wt.datagramWrites.length >= 2);
  const newest = wire.decodeInput(wt.datagramWrites.at(-1));
  assert.equal(newest.seq, 3);
  assert.equal(newest.payload.x, 3);
});

test("a lost direct connection restores an acknowledged target over WS without a sequence gap", async (t) => {
  const { client, wt, sockets } = await syncLatest(t);
  assert.ok(client.sendInput({ x: 81 }));
  await flush();
  wt.dgIn.enqueue(be32(1));
  await flush();
  wt.rx.close();
  await wait(450);
  assert.equal(sockets.length, 1);
  const ws = sockets[0];
  ws.onmessage({ data: JSON.stringify({type:"state",matchId:"m",processedAck:0,view:{n:1}}) });
  assert.ok(client.sendInput({x:82}));
  const inputs = ws.sent.map(x=>JSON.parse(x)).filter(x=>x.type==="input");
  assert.deepEqual(inputs.map(x=>[x.seq,x.payload.x]), [[1,81],[2,82]]);
});

test("encoding protobuf WebSocket offers only PROTOBUF subprotocol", async (t) => {
  const { ws, codec } = await connectWsOnly(t, { encoding: "protobuf" });
  assert.deepEqual(ws.requested, [PROTOBUF]);
  assert.equal(ws.protocol, PROTOBUF);
  const auth = codec.decode(new Uint8Array(ws.sent[0]));
  assert.equal(auth.type, "auth");
  assert.equal(auth.protocol, 1);
});

test("encoding json WebSocket offers only JSON_PROTOCOL subprotocol", async (t) => {
  const { ws } = await connectWsOnly(t, { encoding: "json" });
  assert.deepEqual(ws.requested, [JSON_PROTOCOL]);
  assert.equal(ws.protocol, JSON_PROTOCOL);
});

test("encoding auto WebSocket offers PROTOBUF and JSON_PROTOCOL", async (t) => {
  const { ws } = await connectWsOnly(t, { encoding: "auto" });
  assert.deepEqual(ws.requested, [PROTOBUF, JSON_PROTOCOL]);
});

test("WebSocket login auth sends protocol version 1", async (t) => {
  const { ws } = await connectWsOnly(t, { encoding: "json" });
  assert.equal(ws.sent.length, 1);
  const parsed = JSON.parse(ws.sent[0]);
  assert.equal(parsed.type, "auth");
  assert.equal(parsed.ticket, "t");
  assert.equal(parsed.protocol, 1);
});

test("WebTransport failure falls back to WebSocket with strict protobuf subprotocol", async (t) => {
  const env = installTransport(t, { wtFails: true });
  const client = connectMatch({
    encoding: "protobuf",
    context: {
      matchId: "m",
      ticket: "t",
      wtUrl: "https://example.org/wt/m",
      wsUrl: "wss://example.org/ws/m",
    },
  });
  t.after(() => client.dispose());
  await flush();
  await flush();
  assert.equal(env.sessions.length, 1);
  assert.ok(env.sockets.length >= 1);
  const ws = env.sockets[0];
  assert.deepEqual(ws.requested, [PROTOBUF]);
  assert.equal(ws.protocol, PROTOBUF);
});

import test from "node:test";
import assert from "node:assert/strict";
import { PROTOBUF, WireCodec } from "./match-v1.js";
import { ABSENT_AXES, GRID_SCHEMA, connectGrid, pairOwner, validInput } from "./grid.js";

const MATCH = "m-grid", RELEASE = "r-grid", TICKET = "ticket-grid";
const COUNT = 4, SEAT = 1;
const GO = { steer: 10, gas: 20, brake: 0, hand: 0 };
const NEUTRAL = { steer: 0, gas: 0, brake: 0, hand: 0 };

function axes(count = COUNT, fill) {
  const out = [];
  for (let i = 0; i < count; i++) out.push(...(fill ? fill(i) : ABSENT_AXES));
  return out;
}

function serverCodec() {
  const codec = new WireCodec();
  return {
    schema: (schema = GRID_SCHEMA, matchId = MATCH, release = RELEASE) =>
      codec.encode({ type: "schema", matchId, release, wireSchema: schema }),
    seat: (seat = SEAT, n = COUNT, frontier = 0) =>
      codec.encode({ type: "signal", matchId: MATCH, signal: "seat:9a8ca462-bf41-4ba3-95c4-6af360ab64d6", seat, tick: n, seq: frontier }),
    state: (tick, viewAxes = axes(), seq = tick) =>
      codec.encode({ type: "state", matchId: MATCH, seq, tick, view: { axes: viewAxes } }),
    risk: (from, other, ms, tick) =>
      codec.encode({ type: "signal", matchId: MATCH, signal: "risk:" + other + ":" + ms, seat: from, tick }),
    signal: (fields) => codec.encode({ type: "signal", matchId: MATCH, ...fields }),
    decode: (bytes) => codec.decode(bytes),
  };
}

function install(t) {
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

function last(ws) {
  return ws.sent[ws.sent.length - 1];
}

function decoded(ws, srv) {
  return ws.sent.map((b) => srv.decode(b));
}

function boot(t, extra = {}) {
  const sockets = extra.sockets || install(t);
  const seats = [], steps = [], risks = [];
  let closed = 0;
  const client = connectGrid({
    wsUrl: extra.wsUrl || "wss://arena.test/grid/" + RELEASE + "/room",
    ticket: extra.ticket || TICKET,
    cursor: extra.cursor, direct: extra.direct,
    matchId: extra.matchId || MATCH,
    release: extra.release || RELEASE,
    count: extra.count || COUNT,
    onSeat: extra.onSeat || ((seat, count) => seats.push([seat, count])),
    onStep: extra.onStep || ((step) => steps.push(step)),
    onRisk: extra.onRisk || ((risk) => risks.push(risk)),
    onClose: extra.onClose || (() => { closed++; }),
  });
  t.after(() => client.close());
  return { sockets, client, seats, steps, risks, get closed() { return closed; } };
}

function admit(ws, srv, { seat = SEAT, count = COUNT, frontier = 0, ready = true, client } = {}) {
  ws.open();
  ws.deliver(srv.schema());
  ws.deliver(srv.seat(seat, count, frontier));
  if (ready) client.ready();
}

function ownedPairs(owner, tick, count) {
  const out = [];
  for (let i = 0; i < count; i++)
    for (let j = i + 1; j < count; j++)
      if (pairOwner(i, j, tick, count) === owner) out.push([i, j]);
  return out;
}

function otherOf(pair, seat) {
  return pair[0] === seat ? pair[1] : pair[0];
}

test("connectGrid uses protobuf, in-band auth, schema and seat", (t) => {
  const { sockets, client, seats } = boot(t);
  client.ready();
  const ws = sockets[0];
  assert.equal(ws.url.includes(TICKET), false);
  assert.deepEqual(ws.protocols, [PROTOBUF]);
  assert.equal(ws.binaryType, "arraybuffer");
  const srv = serverCodec();
  ws.open();
  assert.deepEqual(srv.decode(ws.sent[0]), { type: "auth", ticket: TICKET, protocol: 1 });
  ws.deliver(srv.schema());
  ws.deliver(srv.seat(SEAT, COUNT, 0));
  assert.deepEqual(seats, [[SEAT, COUNT]]);
  assert.equal(srv.decode(last(ws)).signal, "ready");
  client.ready();
  assert.equal(decoded(ws, srv).filter((m) => m.signal === "ready").length, 1);
});

test("holds latest input until ready and sends only the newest sample", (t) => {
  const { sockets, client } = boot(t);
  const ws = sockets[0];
  const srv = serverCodec();
  client.ready();
  ws.open();
  ws.deliver(srv.schema());
  client.input(NEUTRAL);
  client.input(GO);
  assert.equal(decoded(ws, srv).some((m) => m.type === "input"), false);
  assert.equal(srv.decode(last(ws)).type, "auth");
  ws.deliver(srv.seat(SEAT, COUNT, 0));
  assert.equal(decoded(ws,srv).at(-2).signal, "ready");
  const input = decoded(ws, srv).filter((m) => m.type === "input");
  assert.equal(input.length, 1);
  assert.equal(input[0].seq, 1);
  assert.deepEqual(input[0].payload, GO);
  client.input(GO);
  assert.equal(decoded(ws, srv).filter((m) => m.type === "input").length, 1);
});

test("ordered steps, latest input after ready, ack every 30 played ticks", (t) => {
  const { sockets, client, steps } = boot(t);
  const ws = sockets[0];
  const srv = serverCodec();
  admit(ws, srv, { client });
  client.input(NEUTRAL);
  client.input(GO);
  const sent = decoded(ws, srv).filter((m) => m.type === "input");
  assert.equal(sent.length, 2);
  assert.equal(sent[0].seq, 1);
  assert.deepEqual(sent[1].payload, GO);
  const view = axes(COUNT, (i) => i === SEAT ? [GO.steer, GO.gas, GO.brake, GO.hand] : ABSENT_AXES);
  for (let n = 1; n <= 30; n++) ws.deliver(srv.state(n, view));
  assert.equal(steps.length, 30);
  assert.deepEqual(steps[0], { tick: 1, axes: view });
  assert.equal(client.played(30), true);
  assert.deepEqual(srv.decode(last(ws)), { type: "signal", matchId: MATCH, signal: "ack", tick: 30 });
  assert.equal(client.played(29), false);
  assert.equal(client.played(31), false);
  for (let n = 31; n <= 60; n++) ws.deliver(srv.state(n, view));
  assert.equal(client.played(60), true);
  assert.deepEqual(srv.decode(last(ws)), { type: "signal", matchId: MATCH, signal: "ack", tick: 60 });
});

test("replay holds outbound input until the frontier is caught up", (t) => {
  const { sockets, client, steps } = boot(t);
  const ws = sockets[0];
  const srv = serverCodec();
  admit(ws, srv, { client, frontier: 3 });
  client.input(GO);
  assert.equal(decoded(ws, srv).some((m) => m.type === "input"), false);
  ws.deliver(srv.state(1));
  ws.deliver(srv.state(2));
  assert.equal(decoded(ws, srv).some((m) => m.type === "input"), false);
  ws.deliver(srv.state(3));
  assert.equal(steps.length, 3);
  assert.equal(srv.decode(last(ws)).signal,"ready");
  assert(client.played(3));
  const input = srv.decode(last(ws));
  assert.equal(input.type, "input");
  assert.equal(input.seq, 1);
  assert.deepEqual(input.payload, GO);
  client.input(NEUTRAL);
  assert.equal(srv.decode(last(ws)).seq, 2);
});

test("returning ticket replays from tick 1 and acks applied physics", (t) => {
  const first = boot(t);
  const ws1 = first.sockets[0];
  const srv1 = serverCodec();
  admit(ws1, srv1, { client: first.client });
  for (let n = 1; n <= 4; n++) {
    ws1.deliver(srv1.state(n));
    first.client.played(n);
  }
  first.client.close();

  const second = boot(t, { sockets: first.sockets });
  const ws2 = first.sockets[1];
  const srv2 = serverCodec();
  admit(ws2, srv2, { client: second.client, frontier: 4 });
  second.client.input(GO);
  assert.equal(decoded(ws2, srv2).some((m) => m.type === "input"), false);
  for (let n = 1; n <= 4; n++) {
    ws2.deliver(srv2.state(n));
    second.client.played(n);
  }
  assert.equal(second.steps.length, 4);
  assert.equal(srv2.decode(last(ws2)).type, "input");
});

test("replay acks every 30 applied ticks before outbound input", (t) => {
  const { sockets, client } = boot(t);
  const ws = sockets[0];
  const srv = serverCodec();
  admit(ws, srv, { client, frontier: 40 });
  client.input(GO);
  for (let n = 1; n <= 30; n++) {
    ws.deliver(srv.state(n));
    assert.equal(client.played(n), true);
  }
  assert.deepEqual(srv.decode(last(ws)), { type: "signal", matchId: MATCH, signal: "ack", tick: 30 });
  assert.equal(decoded(ws, srv).some((m) => m.type === "input"), false);
  for (let n = 31; n <= 40; n++) {
    ws.deliver(srv.state(n));
    client.played(n);
  }
  const input = srv.decode(last(ws));
  assert.equal(input.type, "input");
  assert.deepEqual(input.payload, GO);
});

test("advisory risk is owner-assigned every 6 ticks and never required", (t) => {
  const { sockets, client, risks } = boot(t);
  const ws = sockets[0];
  const srv = serverCodec();
  admit(ws, srv, { client });
  for (let n = 1; n <= 6; n++) ws.deliver(srv.state(n));
  assert(client.played(6));
  const owned = ownedPairs(SEAT, 6, COUNT);
  assert.ok(owned.length);
  const other = otherOf(owned[0], SEAT);
  assert.equal(client.risk(other, 80, 6), true);
  assert.deepEqual(srv.decode(last(ws)), {
    type: "signal", matchId: MATCH, signal: "risk:" + other + ":80", tick: 6,
  });
  assert.equal(client.risk(other, 90, 6), false);
  assert.equal(client.risk(other, 15000, 6), false);
  if (owned.length > 1) {
    const remote = otherOf(owned[1], owned[1][0] === SEAT || owned[1][1] === SEAT ? SEAT : owned[1][0]);
    assert.equal(client.risk(remote, 70, 6), true);
  }
  let reporter = null, pairOther = null;
  for (let s = 0; s < COUNT && reporter == null; s++) {
    if (s === SEAT) continue;
    for (const pair of ownedPairs(s, 6, COUNT)) {
      if (pair[0] !== SEAT && pair[1] !== SEAT) continue;
      reporter = s;
      pairOther = otherOf(pair, SEAT);
    }
  }
  assert.equal(typeof reporter, "number");
  ws.deliver(srv.risk(reporter, pairOther, 40, 6));
  assert.deepEqual(risks, [{ seat: reporter, otherSeat: pairOther, ms: 40, tick: 6 }]);
  ws.deliver(srv.risk(reporter, pairOther, 41, 6));
  assert.equal(risks.length, 2);
});

test("risk stays advisory: reject off-cycle, unowned, replay and foreign pairs", (t) => {
  const { sockets, client, risks } = boot(t);
  const ws = sockets[0];
  const srv = serverCodec();
  admit(ws, srv, { client, frontier: 6 });
  for (let n = 1; n <= 5; n++) ws.deliver(srv.state(n));
  assert.equal(client.risk(0, 40, 5), false);
  ws.deliver(srv.state(6));
  assert.equal(client.risk(0, 40, 5), false);
  assert(client.played(6));
  const owned = ownedPairs(SEAT, 6, COUNT);
  const other = otherOf(owned[0], SEAT);
  assert.equal(client.risk(other, 40, 6), true);
  let foreign = null;
  for (let s = 0; s < COUNT; s++) {
    for (let k = 0; k < COUNT; k++) {
      if (s === k) continue;
      const pair = (() => {
        for (let i = 0; i < COUNT; i++)
          for (let j = i + 1; j < COUNT; j++)
            if (pairOwner(i, j, 6, COUNT) === s && (i === k || j === k)) return [i, j];
        return null;
      })();
      if (pair && pair[0] !== SEAT && pair[1] !== SEAT) {
        foreign = { s, k };
        break;
      }
    }
    if (foreign) break;
  }
  assert.ok(foreign);
  const before = ws.sent.length;
  ws.deliver(srv.risk(foreign.s, foreign.k, 40, 6));
  assert.equal(risks.length, 0);
  assert.equal(client.played(6), false); // duplicate cursor
  assert.equal(ws.sent.length, before);
});

test("fail closed on JSON, schema, seat, gaps, callback abort and disconnect", (t) => {
  let closed = 0;
  const onClose = () => { closed++; };
  const sockets = install(t);

  const a = connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT,
    onClose, onStep: () => false,
  });
  t.after(() => a.close());
  const wa = sockets[0], srva = serverCodec();
  admit(wa, srva, { client: a });
  wa.deliver(srva.state(1));
  assert.equal(closed, 1);

  const b = connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT, onClose,
  });
  t.after(() => b.close());
  sockets[1].open();
  sockets[1].onmessage?.({ data: "{\"type\":\"schema\"}" });
  assert.equal(closed, 2);

  const c = connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT, onClose,
  });
  t.after(() => c.close());
  const wc = sockets[2];
  wc.open();
  wc.deliver(serverCodec().schema({ Input: { x: [1, "sint32"] }, View: { n: [1, "uint32"] }, Result: {} }));
  assert.equal(closed, 3);

  const d = connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT, onClose,
  });
  t.after(() => d.close());
  const wd = sockets[3], srvd = serverCodec();
  wd.open();
  wd.deliver(srvd.schema());
  wd.deliver(srvd.seat(9, COUNT, 0));
  assert.equal(closed, 4);

  const e = connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT, onClose,
  });
  t.after(() => e.close());
  const we = sockets[4], srve = serverCodec();
  admit(we, srve, { client: e });
  we.deliver(srve.state(2));
  assert.equal(closed, 5);

  const f = connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT,
    onSeat: () => false, onClose,
  });
  t.after(() => f.close());
  const wf = sockets[5], srvf = serverCodec();
  wf.open();
  wf.deliver(srvf.schema());
  wf.deliver(srvf.seat());
  assert.equal(closed, 6);

  const g = connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT, onClose,
  });
  t.after(() => g.close());
  sockets[6].open();
  sockets[6].close();
  assert.equal(closed, 7);
});

test("rejects invalid admission, credentials, count and input", () => {
  assert.equal(validInput(GO), true);
  assert.equal(validInput({ steer: 0, gas: 0, brake: 0 }), false);
  assert.throws(() => connectGrid({
    wsUrl: "wss://arena.test/grid/r/room?ticket=secret", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT,
  }));
  assert.throws(() => connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: 2,
  }));
});

test("return preserves the room choice for both full replay and warm resume", (t) => {
  const previous = globalThis.RTCPeerConnection;
  globalThis.RTCPeerConnection = class { constructor() { assert.fail("no peer before Arena approval"); } };
  t.after(() => {
    if (previous === undefined) delete globalThis.RTCPeerConnection;
    else globalThis.RTCPeerConnection = previous;
  });
  const sockets = install(t);
  for (const [direct, cursor, expected] of [[true, 0, "peer"], [true, 90, "resume-peer"],
    [false, 0, "ready"], [false, 90, "resume"]]) {
    const srv = serverCodec();
    const {client} = boot(t, {sockets, direct, cursor});
    const ws = sockets.at(-1);
    admit(ws, srv, {client, frontier: 120});
    const ready = srv.decode(last(ws));
    assert.equal(ready.signal, expected);
    if (cursor) assert.equal(ready.tick, cursor);
  }
});

function mockSocket(sockets) {
  return class {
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
}

test("connectGrid opens through an optional socketFactory", (t) => {
  const sockets = [];
  const calls = [];
  const previous = globalThis.WebSocket;
  t.after(() => { globalThis.WebSocket = previous; });
  globalThis.WebSocket = class { constructor() { assert.fail("default WebSocket"); } };
  const Fake = mockSocket(sockets);
  const client = connectGrid({
    wsUrl: "https://arena.test/grid/" + RELEASE + "/room",
    ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT,
    socketFactory(url, protocols) {
      calls.push([url, protocols]);
      return new Fake(url, protocols);
    },
  });
  t.after(() => client.close());
  const href = "wss://arena.test/grid/" + RELEASE + "/room";
  assert.deepEqual(calls, [[href, [PROTOBUF]]]);
  const ws = sockets[0];
  const srv = serverCodec();
  client.ready();
  ws.open();
  assert.deepEqual(srv.decode(ws.sent[0]), { type: "auth", ticket: TICKET, protocol: 1 });
  ws.deliver(srv.schema());
  ws.deliver(srv.seat(SEAT, COUNT, 0));
  assert.equal(srv.decode(last(ws)).signal, "ready");
  assert.equal(ws.binaryType, "arraybuffer");
  assert.deepEqual(ws.protocols, [PROTOBUF]);
});

test("connectGrid defaults to the real WebSocket constructor", (t) => {
  const sockets = install(t);
  const href = "wss://arena.test/grid/" + RELEASE + "/room";
  const client = connectGrid({
    wsUrl: href, ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT,
  });
  t.after(() => client.close());
  assert.equal(sockets.length, 1);
  assert.equal(sockets[0].url, href);
  assert.deepEqual(sockets[0].protocols, [PROTOBUF]);
});

test("connectGrid rejects a non-function socketFactory", () => {
  assert.throws(() => connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT,
    socketFactory: "WebSocket",
  }), /Invalid socket factory/);
});

test("standalone fresh direct grids accept empty or STUN-only iceServers", (t) => {
  const sockets = install(t);
  const accepted = [
    undefined,
    [],
    [{ urls: "stun:stun.example.invalid" }],
    [{ urls: ["stuns:stun.example.invalid", "stun:192.0.2.10:3478"] }],
    [{ urls: "STUN:stun.example.invalid:3478" }],
  ];
  for (const iceServers of accepted) {
    const extra = iceServers === undefined ? {} : { iceServers };
    const client = connectGrid({
      wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT,
      standalone: true, direct: true, ...extra,
    });
    t.after(() => client.close());
    sockets.at(-1).open();
    client.close();
  }
  assert.equal(sockets.length, accepted.length);
});

test("standalone rejects TURN, credentials, relayOnly, recovery and cursor", (t) => {
  install(t);
  const base = {
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT,
    standalone: true, direct: true,
  };
  const rejected = [
    { iceServers: [{ urls: "turn:relay.example.invalid", username: "u", credential: "c" }] },
    { iceServers: [{ urls: "turns:relay.example.invalid", username: "u", credential: "c" }] },
    { iceServers: [{ urls: "turn:relay.example.invalid" }] },
    { iceServers: [{ urls: ["stun:stun.example.invalid", "turn:relay.example.invalid"] }] },
    { iceServers: [{ urls: "stun:stun.example.invalid", username: "u", credential: "c" }] },
    { iceServers: [{ urls: "stun:stun.example.invalid", username: "u" }] },
    { iceServers: [{ urls: "stun:stun.example.invalid", credential: "c" }] },
    { iceServers: [{ urls: "stun:stun.example.invalid" }], relayOnly: true },
    { recovery: {} },
    { cursor: 1 },
    { direct: false },
  ];
  for (const extra of rejected)
    assert.throws(() => connectGrid({ ...base, ...extra }), /Standalone links require a fresh, direct grid/);
});

test("Arena grids still accept TURN iceServers", (t) => {
  const sockets = install(t);
  const client = connectGrid({
    wsUrl: "wss://arena.test/grid/r/room", ticket: TICKET, matchId: MATCH, release: RELEASE, count: COUNT,
    direct: true, iceServers: [{ urls: "turn:relay.example.invalid", username: "u", credential: "c" }],
    relayOnly: true,
  });
  t.after(() => client.close());
  assert.equal(sockets.length, 1);
});

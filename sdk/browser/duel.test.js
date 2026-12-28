import test from "node:test";
import assert from "node:assert/strict";
import { PROTOBUF, WireCodec } from "./match-v1.js";
import { connectDuel, DUEL_SCHEMA, validInput } from "./duel.js";

const MATCH = "m1", RELEASE = "r1", TICKET = "t1";
const NEUTRAL = { steer: 0, gas: 0, brake: 0, hand: 0 };
const GO = { steer: 10, gas: 20, brake: 0, hand: 0 };
const PERIOD = 1000 / 60;

function serverCodec() {
  const codec = new WireCodec();
  return {
    schema: () => codec.encode({ type: "schema", matchId: MATCH, release: RELEASE, wireSchema: DUEL_SCHEMA }),
    seat: (n) => codec.encode({ type: "signal", matchId: MATCH, signal: "seat", seat: n }),
    host: (seat, seq, tick) => codec.encode({ type: "signal", matchId: MATCH, signal: "host", seat, seq, tick }),
    input: (seat, seq, payload) => codec.encode({ type: "input", matchId: MATCH, seat, seq, payload }),
    state: (seq, tick, a, b) => codec.encode({ type: "state", matchId: MATCH, seq, tick, view: { a, b } }),
    signal: fields => codec.encode({ type: "signal", matchId: MATCH, ...fields }),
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

function statesOf(ws, srv) {
  return ws.sent.flatMap((b) => {
    try {
      const m = srv.decode(b);
      return m.type === "state" ? [m] : [];
    } catch { return []; }
  });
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
    jump(ms) { time += ms; },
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
  const previousNow = performance.now;
  const previousSet = globalThis.setTimeout;
  const previousClear = globalThis.clearTimeout;
  Object.defineProperty(performance, "now", { configurable: true, writable: true, value: clock.now });
  globalThis.setTimeout = clock.schedule;
  globalThis.clearTimeout = clock.cancel;
  t.after(() => {
    Object.defineProperty(performance, "now", { configurable: true, writable: true, value: previousNow });
    globalThis.setTimeout = previousSet;
    globalThis.clearTimeout = previousClear;
  });
}

function bootHost(t, { seat = 0, clock, onStep, onClose, onHost, sockets, ...options } = {}) {
  sockets = sockets || install(t);
  if (clock && performance.now !== clock.now) useClock(t, clock);
  const steps = [];
  const client = connectDuel({
    wsUrl: "wss://arena.test/duel", matchId: MATCH, release: RELEASE, ticket: TICKET,
    onHost, onClose, ...options,
    onStep: onStep || ((s) => steps.push(s)),
  });
  t.after(() => client.close());
  const ws = sockets[sockets.length - 1];
  const srv = serverCodec();
  ws.open();
  ws.deliver(srv.schema());
  ws.deliver(srv.seat(seat));
  client.ready();
  return { client, ws, srv, steps, sockets };
}

function drain(clock) {
  clock.advance(0);
}

function enforceServer(clock, hostAt, committed, published) {
  assert.ok(published.tick <= committed + 12);
  assert.ok(published.tick * PERIOD <= clock.now() - hostAt + 1e-6);
}

test("connectDuel uses protobuf, auth in-band, ready before open", async (t) => {
  const sockets = install(t);
  const seats = [];
  const client = connectDuel({
    wsUrl: "wss://arena.test/duel", matchId: MATCH, release: RELEASE, ticket: TICKET,
    onSeat: (n) => seats.push(n),
  });
  t.after(() => client.close());
  client.ready();
  const ws = sockets[0];
  assert.equal(ws.url.includes(TICKET), false);
  assert.deepEqual(ws.protocols, [PROTOBUF]);
  assert.equal(ws.binaryType, "arraybuffer");
  ws.open();
  const srv = serverCodec();
  assert.deepEqual(srv.decode(ws.sent[0]), { type: "auth", ticket: TICKET, protocol: 1 });
  ws.deliver(srv.schema());
  ws.deliver(srv.seat(1));
  assert.deepEqual(seats, [1]);
  assert.equal(srv.decode(last(ws)).signal, "ready");
});

test("host publishes 60Hz state; both seats step only on broadcast", (t) => {
  const clock = fakeClock();
  useClock(t,clock);
  const sockets = install(t);
  const steps = [];
  const hosts = [];
  const client = connectDuel({
    wsUrl: "wss://arena.test/duel", matchId: MATCH, release: RELEASE, ticket: TICKET,
    onHost: (h) => hosts.push(h),
    onStep: (s) => steps.push(s),
  });
  t.after(() => client.close());
  const ws = sockets[0];
  const srv = serverCodec();
  ws.open();
  ws.deliver(srv.schema());
  ws.deliver(srv.seat(0));
  client.ready();
  client.input(NEUTRAL);
  client.input(GO);
  assert.equal(srv.decode(last(ws)).signal, "ready");
  ws.deliver(srv.host(0, 1, 0));
  assert.equal(srv.decode(last(ws)).seq, 1);
  assert.deepEqual(srv.decode(last(ws)).payload, GO);
  assert.deepEqual(hosts, [{ seat: 0, generation: 1, tick: 0 }]);
  assert.equal(steps.length, 0);
  clock.advance(PERIOD);
  const published = srv.decode(ws.sent.find((b) => srv.decode(b).type === "state"));
  assert.equal(published.seq, 1);
  assert.equal(published.tick, 1);
  assert.deepEqual(published.view, { a: NEUTRAL, b: NEUTRAL });
  assert.equal(steps.length, 0);
  ws.deliver(srv.input(0, 1, GO));
  ws.deliver(srv.state(1, 1, GO, NEUTRAL));
  assert.equal(steps.length, 1);
  assert.deepEqual(steps[0], { tick: 1, a: GO, b: NEUTRAL, generation: 1 });
});

test("guest never sends state; yield rotates host and keeps inputs", (t) => {
  const clock = fakeClock();
  useClock(t,clock);
  const sockets = install(t);
  const client = connectDuel({
    wsUrl: "wss://arena.test/duel", matchId: MATCH, release: RELEASE, ticket: TICKET,
  });
  t.after(() => client.close());
  const ws = sockets[0];
  const srv = serverCodec();
  ws.open();
  ws.deliver(srv.schema());
  ws.deliver(srv.seat(1));
  client.ready();
  ws.deliver(srv.host(0, 1, 0));
  clock.advance(40);
  assert.equal(ws.sent.some((b) => { try { return srv.decode(b).type === "state"; } catch { return false; } }), false);
  ws.deliver(srv.input(0, 1, GO));
  ws.deliver(srv.state(1, 1, GO, NEUTRAL));
  ws.deliver(srv.host(1, 2, 1));
  clock.advance(PERIOD);
  const published = srv.decode(ws.sent.find((b) => srv.decode(b).type === "state"));
  assert.equal(published.seq, 2);
  assert.equal(published.tick, 2);
  assert.deepEqual(published.view.a, GO);
  client.yieldHost();
  assert.equal(srv.decode(last(ws)).signal, "yield");
});

test("fail closed on gaps, JSON, schema mismatch, disconnect, onStep false", async (t) => {
  const sockets = install(t);
  let closed = 0;
  const boot = () => connectDuel({
    wsUrl: "wss://arena.test/duel", matchId: MATCH, release: RELEASE, ticket: TICKET,
    onStep: () => false,
    onClose: () => { closed++; },
  });
  const a = boot();
  t.after(() => a.close());
  const wa = sockets[0];
  const srv = serverCodec();
  wa.open();
  wa.deliver(srv.schema());
  wa.deliver(srv.seat(0));
  a.ready();
  wa.deliver(srv.host(0, 1, 0));
  wa.deliver(srv.state(1, 2, NEUTRAL, NEUTRAL));
  assert.equal(closed, 1);

  const b = boot();
  t.after(() => b.close());
  const wb = sockets[1];
  wb.open();
  wb.onmessage?.({ data: "{\"type\":\"schema\"}" });
  assert.equal(closed, 2);

  const c = boot();
  t.after(() => c.close());
  const wc = sockets[2];
  const bad = new WireCodec();
  wc.open();
  wc.deliver(bad.encode({
    type: "schema", matchId: MATCH, release: RELEASE,
    wireSchema: { Input: { x: [1, "sint32"] }, View: { n: [1, "uint32"] }, Result: {} },
  }));
  assert.equal(closed, 3);

  const d = boot();
  t.after(() => d.close());
  const wd = sockets[3];
  wd.open();
  wd.close();
  assert.equal(closed, 4);

  const e = connectDuel({
    wsUrl: "wss://arena.test/duel", matchId: MATCH, release: RELEASE, ticket: TICKET,
    onStep: () => false,
    onClose: () => { closed++; },
  });
  t.after(() => e.close());
  const we = sockets[4];
  const srv2 = serverCodec();
  we.open();
  we.deliver(srv2.schema());
  we.deliver(srv2.seat(0));
  e.ready();
  we.deliver(srv2.host(1, 1, 0));
  we.deliver(srv2.state(1, 1, NEUTRAL, NEUTRAL));
  assert.equal(closed, 5);
});

test("rejects URL credentials and invalid input bounds", () => {
  assert.equal(validInput(GO), true);
  assert.equal(validInput({ steer: 0, gas: 0, brake: 0 }), false);
  assert.equal(validInput({ steer: 1001, gas: 0, brake: 0, hand: 0 }), false);
  assert.throws(() => connectDuel({
    wsUrl: "wss://arena.test/duel?ticket=secret", matchId: MATCH, release: RELEASE, ticket: TICKET,
  }));
});

test("host pipelines 60Hz states up to 8 in flight and pauses", (t) => {
  const clock = fakeClock();
  let closed = 0;
  const { ws, srv } = bootHost(t, { clock, onClose: () => { closed++; } });
  ws.deliver(srv.host(0, 1, 0));
  const hostAt = clock.now();
  assert.equal(statesOf(ws, srv).length, 0);
  clock.advance(PERIOD - 0.01);
  assert.equal(statesOf(ws, srv).length, 0);
  for (let n = 1; n <= 8; n++) {
    clock.advance(n === 1 ? 0.01 : PERIOD);
    const published = statesOf(ws, srv);
    assert.equal(published.length, n);
    assert.equal(published[n - 1].tick, n);
    enforceServer(clock, hostAt, 0, published[n - 1]);
  }
  clock.advance(PERIOD * 6);
  assert.equal(statesOf(ws, srv).length, 8);
  assert.equal(clock.pending, 1); // Only the connection deadline remains.
  assert.equal(closed, 0);
});

test("echo resumes a paused window with one state and no catchup burst", (t) => {
  const clock = fakeClock();
  const { ws, srv, steps } = bootHost(t, { clock });
  ws.deliver(srv.host(0, 1, 0));
  clock.advance(PERIOD * 8);
  assert.equal(statesOf(ws, srv).length, 8);
  clock.advance(PERIOD * 10);
  assert.equal(statesOf(ws, srv).length, 8);
  ws.deliver(srv.state(1, 1, NEUTRAL, NEUTRAL));
  assert.equal(steps.length, 1);
  drain(clock);
  assert.equal(statesOf(ws, srv).length, 9);
  assert.equal(statesOf(ws, srv)[8].tick, 9);
  clock.advance(0);
  assert.equal(statesOf(ws, srv).length, 9);
  clock.advance(PERIOD);
  assert.equal(statesOf(ws, srv).length, 9);
  ws.deliver(srv.state(1, 2, NEUTRAL, NEUTRAL));
  drain(clock);
  assert.equal(statesOf(ws, srv).length, 10);
  assert.equal(statesOf(ws, srv)[9].tick, 10);
});

test("late timer skips missed deadlines without a catchup burst", (t) => {
  const clock = fakeClock();
  const { ws, srv } = bootHost(t, { clock });
  ws.deliver(srv.host(0, 1, 0));
  clock.jump(PERIOD * 3.5);
  clock.advance(0);
  const published = statesOf(ws, srv);
  assert.equal(published.length, 1);
  assert.equal(published[0].tick, 1);
  clock.advance(0);
  assert.equal(statesOf(ws, srv).length, 1);
  clock.advance(PERIOD);
  assert.equal(statesOf(ws, srv).length, 2);
});

test("yield and generation cutover cancel the host timer", (t) => {
  const sockets = install(t);
  const clock = fakeClock();
  const { client, ws, srv } = bootHost(t, { clock, sockets });
  ws.deliver(srv.host(0, 1, 0));
  clock.advance(PERIOD);
  assert.equal(statesOf(ws, srv).length, 1);
  assert.equal(client.yieldHost(), true);
  assert.equal(clock.pending, 1); // Only the connection deadline remains.
  clock.advance(PERIOD * 4);
  assert.equal(statesOf(ws, srv).length, 1);

  const hosted = bootHost(t, { clock, sockets });
  hosted.ws.deliver(hosted.srv.host(0, 1, 0));
  clock.advance(PERIOD);
  assert.equal(statesOf(hosted.ws, hosted.srv).length, 1);
  hosted.ws.deliver(hosted.srv.state(1, 1, NEUTRAL, NEUTRAL));
  hosted.ws.deliver(hosted.srv.host(1, 2, 1));
  assert.equal(clock.pending, 2); // Only the connection deadline remains.
  clock.advance(PERIOD * 4);
  assert.equal(statesOf(hosted.ws, hosted.srv).length, 1);
});

test("echoed steps stay inside server 12-ahead and 60Hz elapsed bounds", (t) => {
  const clock = fakeClock();
  const { ws, srv } = bootHost(t, { clock });
  ws.deliver(srv.host(0, 1, 0));
  const hostAt = clock.now();
  let committed = 0, seen = 0;
  for (let i = 0; i < 20; i++) {
    clock.advance((i + 1) * PERIOD - clock.now());
    const published = statesOf(ws, srv);
    while (seen < published.length) {
      enforceServer(clock, hostAt, committed, published[seen]);
      seen++;
    }
    assert.ok(published.length - committed <= 8);
    if (published.length > committed) {
      committed++;
      const step = published[committed - 1];
      ws.deliver(srv.state(1, step.tick, step.view.a, step.view.b));
    }
  }
  assert.equal(committed, 20);
  assert.equal(statesOf(ws, srv).length, 20);
});

test("host timer error and bad echo close the socket", (t) => {
  const clock = fakeClock();
  let closed = 0;
  const { ws, srv } = bootHost(t, {
    clock,
    onClose: () => { closed++; },
    onStep: () => { throw new Error("step"); },
  });
  ws.deliver(srv.host(0, 1, 0));
  clock.advance(PERIOD);
  assert.equal(statesOf(ws, srv).length, 1);
  ws.deliver(srv.state(1, 1, NEUTRAL, NEUTRAL));
  assert.equal(closed, 1);
  assert.equal(ws.readyState, 3);
  assert.equal(clock.pending, 0);
  clock.advance(PERIOD * 3);
  assert.equal(statesOf(ws, srv).length, 1);
});

test("finish is a single notification without scores or new inputs", t => {
  const clock = fakeClock();
  const {client, ws, srv} = bootHost(t, {clock});
  assert.equal(client.finished(), false);
  ws.deliver(srv.host(0, 1, 0));
  assert.equal(client.finished(), true);
  assert.equal(srv.decode(last(ws)).signal, "finished");
  assert.equal(client.finished(), false);
  assert.equal(client.input(GO), false);
  clock.advance(PERIOD);
  assert.equal(statesOf(ws,srv).length, 1);
});

test("silent guest expires even if the last disconnect event is lost", t => {
  const clock = fakeClock();
  const {ws, srv} = bootHost(t,{clock,seat:1});
  ws.deliver(srv.host(0, 1, 0));
  clock.advance(7999);
  ws.deliver(srv.state(1, 1, NEUTRAL, NEUTRAL));
  clock.advance(7999);
  assert.equal(ws.readyState,1);
  clock.advance(1);
  assert.equal(ws.readyState,3);
  assert.equal(clock.pending,0);
});

test("repeated pairs refer only to the last confirmed step in this generation", t => {
  const clock = fakeClock();
  const {ws, srv, steps} = bootHost(t,{clock,seat:1});
  const same = (seq, tick) => srv.signal({signal:'same', seq, tick});
  ws.deliver(srv.host(0, 1, 0));
  ws.deliver(srv.state(1, 1, GO, NEUTRAL));
  ws.deliver(srv.input(0, 1, NEUTRAL));
  ws.deliver(same(1, 2));
  assert.deepEqual(steps[1].a, GO);
  ws.deliver(srv.host(1, 2, 2));
  ws.deliver(same(2, 3));
  assert.equal(ws.readyState,3);
});

test("authority loss at a committed tick promotes the backup, rejects a second loss", t => {
  const clock = fakeClock();
  const {ws, srv, client} = bootHost(t,{clock,seat:1});
  const gone = srv.signal({signal:'departed',seat:0,tick:1});
  ws.deliver(srv.host(0,1,0));
  ws.deliver(srv.state(1,1,GO,NEUTRAL));
  ws.deliver(gone);
  ws.deliver(srv.host(1,2,1));
  assert.equal(client.yieldHost(),false);
  clock.advance(PERIOD);
  const next = srv.decode(last(ws));
  assert.equal(next.tick,2);
  assert.equal(next.seq,2);
  assert.equal(next.view.a.brake,1000);
  ws.deliver(gone);
  assert.equal(ws.readyState,3);
});

for (const cause of ["disconnect","silent"]) test("offline-only takeover after " + cause, t => {
  const clock = fakeClock(), transitions = [], roles = [], routes = [];
  const {ws, srv, client, steps} = bootHost(t, {
    seat:1, clock, offlineContinuation:true,
    onDeparted: state => transitions.push(state),
    onHost: state => roles.push(state),
    onRoute: route => routes.push(route),
  });
  ws.deliver(srv.host(0,1,0));
  ws.deliver(srv.state(1,1,GO,NEUTRAL));
  const stale = ws.onclose;
  if (cause === "silent") clock.advance(8000);
  else ws.close();
  stale();
  assert.deepEqual(transitions,[{seat:0,tick:1}]);
  assert.deepEqual(routes,["solo"]);
  assert.deepEqual(roles.at(-1),{seat:1,generation:2,tick:1});
  const count = ws.sent.length;
  assert(client.input(GO));
  clock.advance(100);
  assert.equal(steps.at(-1).tick,7);
  assert.deepEqual(steps.at(-1).b,GO);
  assert.equal(steps.at(-1).a.brake,1000);
  assert.equal(ws.sent.length,count);
  assert.equal(client.yieldHost(),false);
  assert(client.finished());
  assert.equal(ws.sent.length,count);
  assert.equal(clock.pending,0);
});

test("local close or loss before first tick cannot enter a local race", t => {
  const clock = fakeClock(), transitions = [];
  for (const active of [true,false]) {
    const {ws,srv,client} = bootHost(t,{clock, offlineContinuation:true,onDeparted:x=>transitions.push(x)});
    ws.deliver(srv.host(0,1,0));
    if (active) {
      ws.deliver(srv.state(1,1,GO,NEUTRAL));
      client.close();
    } else ws.close();
    clock.advance(10000);
    assert.deepEqual(transitions,[]);
    assert.equal(clock.pending,0);
  }
});

test("one late relay slot is recovered on a separate deadline", (t) => {
  const clock = fakeClock();
  const { ws, srv } = bootHost(t, {clock});
  ws.deliver(srv.host(0, 1, 0));
  clock.jump(PERIOD * 2.2);
  clock.advance(0);
  assert.equal(statesOf(ws,srv).length,1);
  clock.advance(1);
  assert.deepEqual(statesOf(ws,srv).map(state=>state.tick),[1,2]);
});

test("injected scheduler publishes relay host ticks without patching globals", (t) => {
  const scheduler = fakeClock();
  const { ws, srv } = bootHost(t, { scheduler });
  ws.deliver(srv.host(0, 1, 0));
  assert.equal(statesOf(ws, srv).length, 0);
  scheduler.advance(PERIOD - 0.01);
  assert.equal(statesOf(ws, srv).length, 0);
  scheduler.advance(0.01);
  assert.equal(statesOf(ws, srv).length, 1);
  assert.equal(statesOf(ws, srv)[0].tick, 1);
  scheduler.advance(PERIOD);
  assert.equal(statesOf(ws, srv).length, 2);
});

test("injected scheduler cancels relay host work on yield and close", (t) => {
  const scheduler = fakeClock();
  const { client, ws, srv } = bootHost(t, { scheduler });
  ws.deliver(srv.host(0, 1, 0));
  scheduler.advance(PERIOD);
  assert.equal(statesOf(ws, srv).length, 1);
  assert.equal(client.yieldHost(), true);
  assert.equal(scheduler.pending, 1);
  scheduler.advance(PERIOD * 4);
  assert.equal(statesOf(ws, srv).length, 1);
  client.close();
  assert.equal(scheduler.pending, 0);
});

test("injected scheduler cancels relay timer on peer handoff and rearms on relay", (t) => {
  const scheduler = fakeClock();
  const { ws, srv } = bootHost(t, { scheduler });
  ws.deliver(srv.host(0, 1, 0));
  scheduler.advance(PERIOD);
  ws.deliver(srv.state(1, 1, NEUTRAL, NEUTRAL));
  assert.equal(statesOf(ws, srv).length, 1);
  ws.deliver(srv.signal({ signal: "peer", seq: 1, tick: 1 }));
  scheduler.advance(PERIOD * 3);
  assert.equal(statesOf(ws, srv).length, 1);
  ws.deliver(srv.signal({ signal: "relay", seq: 1, tick: 1 }));
  // The resumed authority waits for fresh authenticated input from both seats.
  ws.deliver(srv.input(0, 1, NEUTRAL));
  scheduler.advance(PERIOD);
  assert.equal(statesOf(ws, srv).length, 1);
  ws.deliver(srv.input(1, 1, GO));
  scheduler.advance(PERIOD);
  const published = statesOf(ws, srv);
  assert.equal(published.length, 2);
  assert.equal(published[1].tick, 2);
});

test("injected scheduler drives solo directClock and close cancels it", (t) => {
  const scheduler = fakeClock();
  const steps = [];
  const { client, ws, srv } = bootHost(t, {
    scheduler, seat: 1, offlineContinuation: true,
    onDeparted() {},
    onStep: (s) => steps.push(s),
  });
  ws.deliver(srv.host(0, 1, 0));
  ws.deliver(srv.state(1, 1, GO, NEUTRAL));
  assert.equal(steps.length, 1);
  ws.close();
  scheduler.advance(PERIOD);
  assert.equal(steps.at(-1).tick, 2);
  scheduler.advance(PERIOD * 3);
  assert.equal(steps.at(-1).tick, 5);
  client.close();
  assert.equal(scheduler.pending, 0);
  scheduler.advance(PERIOD * 4);
  assert.equal(steps.at(-1).tick, 5);
});

test("injected scheduler expires a silent guest", (t) => {
  const scheduler = fakeClock();
  const { ws, srv } = bootHost(t, { scheduler, seat: 1 });
  ws.deliver(srv.host(0, 1, 0));
  scheduler.advance(7999);
  ws.deliver(srv.state(1, 1, NEUTRAL, NEUTRAL));
  scheduler.advance(7999);
  assert.equal(ws.readyState, 1);
  scheduler.advance(1);
  assert.equal(ws.readyState, 3);
  assert.equal(scheduler.pending, 0);
});

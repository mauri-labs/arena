import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { WireCodec } from "./match-v1.js";
import { GRID_SCHEMA, validInput } from "./grid.js";
import { peerRoom, peerClock } from "./peer-room.js";

const ROOM = "room-peer", RELEASE = "rel-peer";
const PERIOD = 1000 / 60;
const GO = { steer: 10, gas: 20, brake: 0, hand: 0 };
const NEUTRAL = { steer: 0, gas: 0, brake: 0, hand: 0 };

function ticketsFor(count) {
  return Array.from({ length: count }, (_, i) => "ticket-" + i);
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

function player(room, { local = false, sendOk = () => true } = {}) {
  const sent = [];
  const codec = new WireCodec();
  let closed = 0, open = true;
  const conn = room.attach({
    local,
    send(bytes) {
      if (!open) return false;
      const copy = bytes instanceof Uint8Array ? bytes.slice() : new Uint8Array(bytes);
      sent.push(copy);
      return sendOk();
    },
    close() {
      if (!open) return;
      open = false;
      closed++;
    },
  });
  return {
    conn, sent, codec,
    get closed() { return closed; },
    messages() {
      return sent.map((bytes) => codec.decode(bytes));
    },
    auth(ticket, protocol = 1) {
      conn.receive(codec.encode({ type: "auth", ticket, protocol }));
      if (sent.length) this.messages();
    },
    ready(seq) {
      const msg = { type: "signal", signal: "ready" };
      if (seq !== undefined) msg.seq = seq;
      conn.receive(codec.encode(msg));
    },
    peer(seq) {
      const msg = { type: "signal", signal: "peer" };
      if (seq !== undefined) msg.seq = seq;
      conn.receive(codec.encode(msg));
    },
    signal(fields) {
      conn.receive(codec.encode({ type: "signal", ...fields }));
    },
    signals(name) {
      return this.messages().filter((m) => m.type === "signal" && (name == null || m.signal === name || m.signal?.startsWith(name)));
    },
    input(seq, payload = GO) {
      conn.receive(codec.encode({ type: "input", seq, payload }));
    },
    states() {
      return this.messages().filter((m) => m.type === "state");
    },
  };
}

function boot(t, count = 2, extra = {}) {
  const clock = extra.clock || fakeClock();
  useClock(t, clock);
  const ended = [];
  const tickets = extra.tickets || ticketsFor(count);
  const room = peerRoom({
    count,
    release: extra.release || RELEASE,
    room: extra.room || ROOM,
    tickets,
    onEnd: extra.onEnd || (() => { ended.push(true); }),
  });
  t.after(() => room.stop());
  return { clock, room, tickets, ended };
}

function joinAll(room, tickets, { ready = true } = {}) {
  return tickets.map((ticket, i) => {
    const p = player(room, { local: i === 0 });
    p.auth(ticket);
    if (ready) p.ready();
    return p;
  });
}

function joinPeer(room, tickets, costs) {
  return tickets.map((ticket, i) => {
    const p = player(room, { local: i === 0 });
    p.auth(ticket);
    p.peer(costs ? costs[i] : undefined);
    return p;
  });
}

test("peerRoom rejects invalid construction", () => {
  assert.throws(() => peerRoom({ count: 1, release: RELEASE, room: ROOM, tickets: ["a"] }), TypeError);
  assert.throws(() => peerRoom({ count: 9, release: RELEASE, room: ROOM, tickets: ticketsFor(9) }), TypeError);
  assert.throws(() => peerRoom({ count: 2, release: RELEASE, room: ROOM, tickets: ["a"] }), TypeError);
  assert.throws(() => peerRoom({ count: 2, release: RELEASE, room: ROOM, tickets: ["a", "a"] }), TypeError);
  assert.throws(() => peerRoom({ count: 2, release: "", room: ROOM, tickets: ticketsFor(2) }), TypeError);
});

test("handshake uses protobuf auth, GRID_SCHEMA, and seat tick=count", (t) => {
  const { room, tickets } = boot(t, 2);
  const host = player(room, { local: true });
  host.auth(tickets[0]);
  const got = host.messages();
  assert.equal(got[0].type, "schema");
  assert.equal(got[0].matchId, ROOM);
  assert.equal(got[0].release, RELEASE);
  assert.deepEqual(got[0].wireSchema.Input, GRID_SCHEMA.Input);
  assert.deepEqual(got[0].wireSchema.View, GRID_SCHEMA.View);
  assert.equal(got[1].type, "signal");
  assert.equal(got[1].signal, "seat");
  assert.equal(got[1].seat, 0);
  assert.equal(got[1].tick, 2);
  const guest = player(room, { local: false });
  guest.auth(tickets[1]);
  assert.equal(guest.messages()[1].seat, 1);
  assert.equal(guest.messages()[1].tick, 2);
});

test("waits for ready from all seats before 60Hz states", (t) => {
  const { clock, room, tickets } = boot(t, 2);
  const host = player(room, { local: true });
  host.auth(tickets[0]);
  host.ready();
  clock.advance(PERIOD * 3);
  assert.equal(host.states().length, 0);
  const guest = player(room);
  guest.auth(tickets[1]);
  clock.advance(PERIOD * 3);
  assert.equal(host.states().length, 0);
  guest.ready();
  clock.advance(PERIOD);
  const state = host.states()[0];
  assert.equal(state.type, "state");
  assert.equal(state.tick, 1);
  assert.equal(state.seq, 1);
  assert.deepEqual(state.view.axes, [0, 0, 0, 0, 0, 0, 0, 0]);
  assert.equal(guest.states().length, 1);
});

test("holds ready input until every seat is ready, then steps at 60Hz", (t) => {
  const { clock, room, tickets } = boot(t, 2);
  const host = player(room, { local: true });
  host.auth(tickets[0]);
  host.ready();
  host.input(1, GO);
  clock.advance(PERIOD * 2);
  assert.equal(host.states().length, 0);
  const guest = player(room);
  guest.auth(tickets[1]);
  guest.ready();
  clock.advance(PERIOD);
  assert.deepEqual(host.states()[0].view.axes, [10, 20, 0, 0, 0, 0, 0, 0]);
});

test("applies validated sequential input into ordered 4*count axes", (t) => {
  const { clock, room, tickets } = boot(t, 2);
  const [host, guest] = joinAll(room, tickets);
  host.input(1, GO);
  guest.input(1, { steer: -1000, gas: 1000, brake: 1000, hand: 640 });
  clock.advance(PERIOD);
  assert.deepEqual(host.states()[0].view.axes, [10, 20, 0, 0, -1000, 1000, 1000, 640]);
  host.input(2, { steer: 1001, gas: 0, brake: 0, hand: 0 });
  host.input(2, { steer: 0, gas: 0, brake: 0, hand: 1001 });
  host.input(3, NEUTRAL);
  clock.advance(PERIOD);
  assert.deepEqual(host.states()[1].view.axes, [10, 20, 0, 0, -1000, 1000, 1000, 640]);
  assert.equal(validInput({ steer: 1001, gas: 0, brake: 0, hand: 0 }), false);
});

test("supports 8 seats and keeps full ordered axes each tick", (t) => {
  const { clock, room, tickets } = boot(t, 8);
  const players = joinAll(room, tickets);
  players[7].input(1, { steer: -5, gas: 6, brake: 7, hand: 8 });
  clock.advance(PERIOD);
  const axes = players[0].states()[0].view.axes;
  assert.equal(axes.length, 32);
  assert.deepEqual(axes.slice(28), [-5, 6, 7, 8]);
  for (const p of players) assert.equal(p.states().length, 1);
});

test("host ticket requires local attach; remote host ticket is unauthorized", (t) => {
  const { room, tickets, ended } = boot(t, 2);
  const remoteHost = player(room, { local: false });
  remoteHost.auth(tickets[0]);
  assert.equal(remoteHost.closed, 1);
  assert.equal(ended.length, 0);
  const localGuest = player(room, { local: true });
  localGuest.auth(tickets[1]);
  assert.equal(localGuest.closed, 0);
  assert.equal(localGuest.messages()[1].seat, 1);
  const host = player(room, { local: true });
  host.auth(tickets[0]);
  assert.equal(host.messages()[1].seat, 0);
  assert.equal(ended.length, 0);
});

test("rejects unauthorized tickets without ending the game", (t) => {
  const { clock, room, tickets, ended } = boot(t, 2);
  const stranger = player(room);
  stranger.auth("nope");
  assert.equal(stranger.closed, 1);
  const badProto = player(room, { local: true });
  badProto.auth(tickets[0], 2);
  assert.equal(badProto.closed, 1);
  const junk = player(room);
  junk.conn.receive(Uint8Array.of(1, 2, 3, 4));
  assert.equal(junk.closed, 1);
  assert.equal(ended.length, 0);
  const players = joinAll(room, tickets);
  clock.advance(PERIOD);
  assert.equal(players[0].states().length, 1);
  assert.equal(ended.length, 0);
});

test("duplicate seat ticket is rejected without ending", (t) => {
  const { room, tickets, ended } = boot(t, 2);
  const host = player(room, { local: true });
  host.auth(tickets[0]);
  const again = player(room, { local: true });
  again.auth(tickets[0]);
  assert.equal(again.closed, 1);
  assert.equal(host.closed, 0);
  assert.equal(ended.length, 0);
});

test("ends cleanly on admitted disconnect", (t) => {
  const { room, tickets, ended } = boot(t, 2);
  const players = joinAll(room, tickets);
  players[1].conn.detach();
  assert.equal(ended.length, 1);
  assert.equal(players[0].closed, 1);
});

test("stop ends the room once", (t) => {
  const { room, tickets, ended } = boot(t, 2);
  const players = joinAll(room, tickets);
  room.stop();
  assert.equal(ended.length, 1);
  assert.equal(players[0].closed, 1);
  room.stop();
  assert.equal(ended.length, 1);
});

test("send backpressure ends the room", (t) => {
  const { clock, room, tickets, ended } = boot(t, 2);
  let allow = true;
  const host = player(room, { local: true, sendOk: () => allow });
  host.auth(tickets[0]);
  const guest = player(room);
  guest.auth(tickets[1]);
  host.ready();
  guest.ready();
  allow = false;
  clock.advance(PERIOD);
  assert.equal(ended.length, 1);
});

test("unauthorized detach does not end the room", (t) => {
  const { room, ended } = boot(t, 2);
  const stranger = player(room);
  stranger.conn.detach();
  assert.equal(ended.length, 0);
});

test("auth and start timeouts end or reject as specified", (t) => {
  const { clock, room, tickets, ended } = boot(t, 2);
  const idle = player(room, { local: true });
  clock.advance(5000);
  assert.equal(idle.closed, 1);
  assert.equal(ended.length, 0);
  const host = player(room, { local: true });
  host.auth(tickets[0]);
  clock.advance(10000);
  assert.equal(ended.length, 0);
  clock.advance(300000);
  assert.equal(ended.length, 1);
});

test("oversized packets and spam are bounded", (t) => {
  const { room, tickets, ended } = boot(t, 2);
  const stranger = player(room);
  stranger.conn.receive(new Uint8Array(16385));
  assert.equal(stranger.closed, 1);
  assert.equal(ended.length, 0);
  const host = player(room, { local: true });
  host.auth(tickets[0]);
  const guest = player(room);
  guest.auth(tickets[1]);
  host.ready();
  guest.ready();
  for (let i = 0; i < 130; i++) host.conn.receive(host.codec.encode({ type: "signal", signal: "ready" }));
  assert.equal(ended.length, 1);
});

test("source stays local: no polling, sockets, or game titles", () => {
  const src = readFileSync(new URL("./peer-room.js", import.meta.url), "utf8");
  assert.equal(/setInterval|WebSocket|fetch\(|XMLHttpRequest|RTCPeerConnection/.test(src), false);
  assert.equal(/\bpoll(?:ing)?\b/.test(src), false);
  assert.match(src, /from "\.\/match-v1\.js"/);
  assert.match(src, /GRID_SCHEMA/);
});

test("a shared invitation fills only guest seats and count>=3 keeps the creator clock", t => {
  const clock = fakeClock()
  useClock(t, clock)
  const tickets = ticketsFor(3)
  const room = peerRoom({ count:3, room:ROOM, release:RELEASE, tickets, sharedTicket:"share" })
  t.after(()=>room.stop())
  const host=player(room,{local:true}), guest=player(room), other=player(room)
  host.auth(tickets[0]);guest.auth("share");other.auth("share")
  assert.equal(guest.messages()[1].seat,1)
  assert.equal(other.messages()[1].seat,2)
  const extra=player(room);extra.auth("share");assert.equal(extra.closed,1)
  for (const [p,seq] of [[host,45],[guest,8],[other,40]]) p.ready(seq)
  assert.equal(host.signals("relay").length, 1)
  host.input(1)
  clock.advance(PERIOD)
  assert.deepEqual(host.states()[0].view.axes.slice(0,4),[10,20,0,0])
  guest.signal({signal:"step",tick:2,view:{axes:[1,1,1]}})
  assert.equal(host.states().length,1)
})

test("two seats still elect a faster guest clock from ready cost", (t) => {
  const { clock, room, tickets } = boot(t, 2);
  const host = player(room, { local: true });
  const guest = player(room);
  host.auth(tickets[0]);
  guest.auth(tickets[1]);
  host.ready(45);
  guest.ready(8);
  assert.equal(host.messages().at(-1).signal, "owner");
  assert.equal(host.messages().at(-1).seat, 1);
  host.input(1);
  clock.advance(PERIOD);
  assert.equal(host.states().length, 0);
  guest.signal({ signal: "step", tick: 1, view: { axes: [1, 0] } });
  assert.deepEqual(host.states()[0].view.axes.slice(0, 4), [10, 20, 0, 0]);
});

test("count>=3 unanimous peer starts star instead of ticks and elects the cheaper owner", (t) => {
  const { clock, room, tickets } = boot(t, 3);
  const players = joinPeer(room, tickets, [45, 8, 40]);
  clock.advance(PERIOD * 3);
  for (const p of players) {
    assert.equal(p.states().length, 0);
    const star = p.signals("star:").at(-1);
    assert.equal(star.signal, "star:7");
    assert.equal(star.seq, 1);
    assert.equal(star.seat, 1);
  }
});

test("mesh signaling rewrites the authenticated source and ignores self edges", (t) => {
  const { room, tickets } = boot(t, 3);
  const [host, guest, other] = joinPeer(room, tickets);
  host.signal({ signal: "edge:1:2:rtc:offer" });
  host.signal({ signal: "edge:1:0:rtc:loop" });
  guest.signal({ signal: "edge:1:0:rtc:answer" });
  assert.equal(other.signals("edge:").at(-1).signal, "edge:1:0:rtc:offer");
  assert.equal(host.signals("edge:").at(-1).signal, "edge:1:1:rtc:answer");
  assert.equal(host.signals("edge:1:0:").length, 0);
});

test("all linked:1 commits direct at tick 0 without starting the relay clock", (t) => {
  const { clock, room, tickets, ended } = boot(t, 3);
  const players = joinPeer(room, tickets, [20, 20, 20]);
  for (const p of players) p.signal({ signal: "linked:1" });
  clock.advance(PERIOD * 4);
  for (const p of players) {
    const direct = p.signals("direct").at(-1);
    assert.equal(direct.seq, 1);
    assert.equal(direct.seat, 0);
    assert.equal(direct.tick, 0);
    assert.equal(p.states().length, 0);
  }
  assert.equal(ended.length, 0);
});

test("closing the first socket after commit still delivers direct to remaining seats", (t) => {
  const { room, tickets, ended } = boot(t, 3);
  const players = [];
  for (let i = 0; i < 3; i++) {
    const p = player(room, {
      local: i === 0,
      sendOk() {
        if (i === 0 && p.messages().at(-1)?.signal === "direct") p.conn.detach();
        return true;
      },
    });
    players.push(p);
    p.auth(tickets[i]);
    p.peer();
  }
  for (const p of players) p.signal({ signal: "linked:1" });
  assert.equal(players[0].closed, 0);
  assert.equal(ended.length, 0);
  assert.equal(players[1].signals("direct").length, 1);
  assert.equal(players[2].signals("direct").length, 1);
  assert.equal(players[1].closed, 0);
  assert.equal(players[2].closed, 0);
  players[1].conn.detach();
  assert.equal(ended.length, 0);
  players[2].conn.detach();
  assert.equal(ended.length, 1);
});

test("post-commit drain deadline finishes remaining seats", (t) => {
  const { clock, room, tickets, ended } = boot(t, 3);
  const players = joinPeer(room, tickets);
  for (const p of players) p.signal({ signal: "linked:1" });
  players[0].conn.detach();
  assert.equal(ended.length, 0);
  clock.advance(9000);
  assert.equal(ended.length, 1);
  assert.equal(players[1].closed, 1);
});

test("missing RTC, lost:1, relay and mesh timeout fall back to creator state", (t) => {
  const missing = boot(t, 3);
  const mixed = missing.tickets.map((ticket, i) => {
    const p = player(missing.room, { local: i === 0 });
    p.auth(ticket);
    return p;
  });
  mixed[0].peer();
  mixed[1].peer();
  mixed[2].ready();
  missing.clock.advance(PERIOD);
  assert.equal(mixed[0].signals("relay").length, 1);
  assert.equal(mixed[0].states().length, 1);

  const lost = boot(t, 3);
  const mesh = joinPeer(lost.room, lost.tickets);
  mesh[1].signal({ signal: "lost:1" });
  lost.clock.advance(PERIOD);
  assert.equal(mesh[0].signals("relay").length, 1);
  assert.equal(mesh[2].states().length, 1);
  mesh[0].signal({ signal: "step", tick: 2, view: { axes: [0, 0, 0] } });
  assert.equal(mesh[0].states().length, 1);

  const withdrawn = boot(t, 3);
  const peers = joinPeer(withdrawn.room, withdrawn.tickets);
  peers[0].signal({ signal: "relay" });
  withdrawn.clock.advance(PERIOD);
  assert.equal(peers[1].signals("relay").length, 1);
  assert.equal(peers[1].states().length, 1);

  const timed = boot(t, 3);
  const waiting = joinPeer(timed.room, timed.tickets);
  timed.clock.advance(8999);
  assert.equal(waiting[0].signals("relay").length, 0);
  assert.equal(waiting[0].states().length, 0);
  timed.clock.advance(1);
  assert.equal(waiting[0].signals("relay").length, 1);
  timed.clock.advance(PERIOD);
  assert.equal(waiting[0].states().length, 1);
});

test("guest advances only after the complete input frontier and stops on revocation", t => {
  const clock = fakeClock()
  useClock(t, clock)
  const steps = []
  const guest = peerClock({count:2,send:msg=>steps.push(msg)})
  guest.lead(4)
  assert(guest.controls(1,0))
  clock.advance(100)
  assert.equal(steps.length,0)
  assert(guest.controls(0,4))
  assert.equal(guest.controls(0,7),false)
  clock.advance(18)
  assert.deepEqual(steps[0].view.axes,[4,0])
  assert.equal(steps[0].tick,5)
  guest.stop()
  clock.advance(100)
  assert.equal(steps.length,1)
})

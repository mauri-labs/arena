import test from "node:test";
import assert from "node:assert/strict";
import { createDuelPeer } from "./duel-peer.js";
import { gridStar } from "./grid-star.js";

const flush = () => new Promise((resolve) => setImmediate(resolve));

function installTimers(t) {
  const jobs = [];
  const previousSet = globalThis.setTimeout;
  const previousClear = globalThis.clearTimeout;
  globalThis.setTimeout = (fn, ms) => {
    const job = { fn, ms, cleared: false };
    jobs.push(job);
    return job;
  };
  globalThis.clearTimeout = (id) => {
    if (id && typeof id === "object") id.cleared = true;
  };
  t.after(() => {
    globalThis.setTimeout = previousSet;
    globalThis.clearTimeout = previousClear;
  });
  return {
    jobs,
    fire(ms) {
      for (const job of jobs) {
        if (!job.cleared && job.ms === ms) {
          job.cleared = true;
          job.fn();
        }
      }
    },
  };
}

function mockPeerFactory(log) {
  return function createPeer(opts) {
    const peer = {
      opts,
      started: false,
      closed: false,
      sent: [],
      received: [],
      start() {
        peer.started = true;
        log.starts.push(opts.seat);
        return Promise.resolve();
      },
      receive(text) {
        peer.received.push(text);
        return Promise.resolve();
      },
      send(bytes, latest) {
        if (peer.closed || !peer.started) return false;
        peer.sent.push([Array.from(bytes), latest === true]);
        if (typeof log.onSend === "function") log.onSend(peer, bytes, latest === true);
        return true;
      },
      close() {
        if (peer.closed) return;
        peer.closed = true;
        log.closes++;
        try { opts.onClose?.(); } catch {}
      },
      open() { opts.onOpen?.(); },
      frame(bytes, latest) { opts.onFrame?.(bytes, latest === true); },
    };
    log.peers.push(peer);
    return peer;
  };
}

function starOptions(overrides = {}) {
  const log = overrides.log || { peers: [], starts: [], closes: 0, signals: [], frames: [], opens: 0, closed: 0 };
  const star = gridStar({
    seat: 0,
    count: 4,
    owner: 0,
    sendSignal(to, text) {
      log.signals.push([to, text]);
      return true;
    },
    onFrame(from, bytes, latest) {
      log.frames.push([from, Array.from(bytes), latest]);
    },
    onOpen() { log.opens++; },
    onClose() { log.closed++; },
    createPeer: mockPeerFactory(log),
    ...overrides,
    log: undefined,
  });
  return { star, log };
}

test("caller start creates owner dialers and a leaf answerer", async (t) => {
  installTimers(t);
  const ownerLog = { peers: [], starts: [], closes: 0, signals: [], frames: [], opens: 0, closed: 0 };
  const { star: owner } = starOptions({ log: ownerLog, seat: 2, count: 4, owner: 2 });
  assert.equal(ownerLog.peers.length, 0);
  owner.start();
  await flush();
  assert.equal(ownerLog.peers.length, 3);
  assert.deepEqual(ownerLog.starts, [0, 0, 0]);
  assert.deepEqual(ownerLog.peers.map((peer) => peer.opts.seat), [0, 0, 0]);
  assert.equal(ownerLog.peers.every((peer) => peer.opts.mesh !== true), true);

  const leafLog = { peers: [], starts: [], closes: 0, signals: [], frames: [], opens: 0, closed: 0 };
  const { star: leaf } = starOptions({ log: leafLog, seat: 3, count: 4, owner: 2 });
  leaf.start();
  await flush();
  assert.equal(leafLog.peers.length, 1);
  assert.equal(leafLog.peers[0].opts.seat, 1);
  assert.equal(leafLog.peers[0].opts.mesh !== true, true);
  owner.close();
  leaf.close();
});

test("sendSignal carries the exact rtc string and onOpen waits for every local link", async (t) => {
  installTimers(t);
  const { star, log } = starOptions({ count: 3, seat: 0, owner: 0 });
  star.start();
  await flush();
  log.peers[0].opts.signal("rtc:offer:v=0");
  assert.deepEqual(log.signals, [[1, "rtc:offer:v=0"]]);
  log.peers[0].open();
  assert.equal(log.opens, 0);
  log.peers[1].open();
  assert.equal(log.opens, 1);
  log.peers[0].open();
  assert.equal(log.opens, 1);
  star.close();
  assert.equal(log.closed, 1);
});

test("owner and leaf exchange binary frames only on allowed destinations", async (t) => {
  installTimers(t);
  const ownerLog = { peers: [], starts: [], closes: 0, signals: [], frames: [], opens: 0, closed: 0 };
  const leafLog = { peers: [], starts: [], closes: 0, signals: [], frames: [], opens: 0, closed: 0 };
  const otherLog = { peers: [], starts: [], closes: 0, signals: [], frames: [], opens: 0, closed: 0 };
  const owner = starOptions({ log: ownerLog, seat: 0, count: 3, owner: 0 }).star;
  const leaf = starOptions({ log: leafLog, seat: 1, count: 3, owner: 0 }).star;
  const other = starOptions({ log: otherLog, seat: 2, count: 3, owner: 0 }).star;
  ownerLog.onSend = (_peer, bytes, latest) => leafLog.peers[0].frame(bytes, latest);
  leafLog.onSend = (_peer, bytes, latest) => ownerLog.peers[0].frame(bytes, latest);
  owner.start();
  leaf.start();
  other.start();
  await flush();
  ownerLog.peers[0].open();
  ownerLog.peers[1].open();
  leafLog.peers[0].open();
  otherLog.peers[0].open();
  assert.equal(owner.send(1, Uint8Array.of(1, 2, 3)), true);
  assert.equal(leaf.send(0, Uint8Array.of(9), true), true);
  assert.equal(leaf.send(2, Uint8Array.of(4)), false);
  assert.equal(owner.send(0, Uint8Array.of(5)), false);
  assert.equal(owner.send(8, Uint8Array.of(5)), false);
  assert.deepEqual(leafLog.frames, [[0, [1, 2, 3], false]]);
  assert.deepEqual(ownerLog.frames, [[1, [9], true]]);
  owner.close();
  leaf.close();
  other.close();
});

test("forged links, JSON signals and stale callbacks tear down once", async (t) => {
  installTimers(t);
  const { star, log } = starOptions({ seat: 1, count: 4, owner: 0 });
  star.start();
  await flush();
  star.receive(2, "rtc:offer:v=0");
  assert.equal(log.closed, 1);
  assert.equal(log.peers[0].closed, true);
  log.peers[0].frame(Uint8Array.of(1), false);
  log.peers[0].open();
  star.receive(0, "rtc:ice:");
  star.close();
  assert.equal(log.closed, 1);
  assert.deepEqual(log.frames, []);
  assert.equal(log.opens, 0);

  const json = starOptions({ seat: 0, count: 2, owner: 0 });
  json.star.start();
  await flush();
  json.star.receive(1, '{"description":{"type":"offer"}}');
  assert.equal(json.log.closed, 1);

  const late = starOptions({ seat: 0, count: 2, owner: 0 });
  late.star.start();
  await flush();
  late.star.close();
  late.log.peers[0].opts.signal("rtc:offer:late");
  late.log.peers[0].open();
  late.log.peers[0].frame(Uint8Array.of(7), false);
  assert.equal(late.log.closed, 1);
  assert.deepEqual(late.log.signals, []);
  assert.deepEqual(late.log.frames, []);
  assert.equal(late.log.opens, 0);
});

test("signal and frame floods or oversized payloads close the star", async (t) => {
  installTimers(t);
  const huge = starOptions({ seat: 0, count: 2, owner: 0 });
  huge.star.start();
  await flush();
  huge.star.receive(1, "rtc:offer:" + "x".repeat(12000));
  assert.equal(huge.log.closed, 1);

  const flood = starOptions({ seat: 0, count: 2, owner: 0 });
  flood.star.start();
  await flush();
  for (let i = 0; i < 64; i++) flood.star.receive(1, "rtc:ice:");
  flood.star.receive(1, "rtc:ice:");
  assert.equal(flood.log.closed, 1);

  const frames = starOptions({ seat: 0, count: 2, owner: 0 });
  frames.star.start();
  await flush();
  frames.log.peers[0].open();
  frames.log.peers[0].frame(new Uint8Array(1025), false);
  assert.equal(frames.log.closed, 1);
  assert.deepEqual(frames.log.frames, []);

  const burst = starOptions({ seat: 0, count: 2, owner: 0 });
  burst.star.start();
  await flush();
  burst.log.peers[0].open();
  for (let i = 0; i < 200; i++) burst.log.peers[0].frame(Uint8Array.of(i), false);
  assert.equal(burst.log.frames.length, 200);
  burst.log.peers[0].frame(Uint8Array.of(1), false);
  assert.equal(burst.log.closed, 1);
});

test("edge failure and the 8s timeout tear down the whole star for fallback", async (t) => {
  const timers = installTimers(t);
  const timeout = starOptions({ seat: 0, count: 3, owner: 0 });
  timeout.star.start();
  await flush();
  timeout.log.peers[0].open();
  assert.equal(timeout.log.opens, 0);
  timers.fire(8000);
  assert.equal(timeout.log.closed, 1);
  assert.equal(timeout.log.peers.every((peer) => peer.closed), true);
  assert.equal(timeout.star.send(1, Uint8Array.of(1)), false);

  const drop = starOptions({ seat: 1, count: 3, owner: 0 });
  drop.star.start();
  await flush();
  drop.log.peers[0].open();
  drop.log.peers[0].close();
  assert.equal(drop.log.closed, 1);
  assert.equal(drop.star.send(0, Uint8Array.of(1)), false);
});

test("missing WebRTC falls back through the default peer", async (t) => {
  installTimers(t);
  const previous = globalThis.RTCPeerConnection;
  delete globalThis.RTCPeerConnection;
  t.after(() => {
    if (previous) globalThis.RTCPeerConnection = previous;
    else delete globalThis.RTCPeerConnection;
  });
  let closed = 0;
  const star = gridStar({
    seat: 0,
    count: 2,
    owner: 0,
    sendSignal() { return true; },
    onClose() { closed++; },
    createPeer: createDuelPeer,
  });
  star.start();
  await flush();
  await flush();
  assert.equal(closed, 1);
  star.close();
  assert.equal(closed, 1);
});

test("full 8-seat star routes owner and leaf frames", async (t) => {
  installTimers(t);
  const count = 8;
  const owner = 3;
  const nodes = [];
  for (let seat = 0; seat < count; seat++) {
    const log = { peers: [], starts: [], closes: 0, signals: [], frames: [], opens: 0, closed: 0 };
    const node = { seat, log };
    node.star = gridStar({
      seat,
      count,
      owner,
      sendSignal(to, text) {
        log.signals.push([to, text]);
        nodes[to].star.receive(seat, text);
        return true;
      },
      onFrame(from, bytes, latest) {
        log.frames.push([from, Array.from(bytes), latest]);
      },
      onOpen() { log.opens++; },
      onClose() { log.closed++; },
      createPeer: mockPeerFactory(log),
    });
    nodes.push(node);
  }
  for (const node of nodes) node.star.start();
  await flush();
  const ownerNode = nodes[owner];
  assert.equal(ownerNode.log.peers.length, 7);
  for (let seat = 0; seat < count; seat++) {
    if (seat === owner) continue;
    assert.equal(nodes[seat].log.peers.length, 1);
    const destIndex = seat < owner ? seat : seat - 1;
    ownerNode.log.peers[destIndex].opts.signal("rtc:offer:" + seat);
    nodes[seat].log.peers[0].opts.signal("rtc:answer:" + seat);
  }
  await flush();
  for (const node of nodes) {
    for (const peer of node.log.peers) peer.open();
  }
  assert.equal(nodes.every((node) => node.log.opens === 1), true);
  for (let seat = 0; seat < count; seat++) {
    if (seat === owner) continue;
    const destIndex = seat < owner ? seat : seat - 1;
    const ownerPeer = ownerNode.log.peers[destIndex];
    const leafPeer = nodes[seat].log.peers[0];
    ownerPeer.send = function send(bytes, latest) {
      leafPeer.frame(bytes, latest === true);
      return true;
    };
    leafPeer.send = function send(bytes, latest) {
      ownerPeer.frame(bytes, latest === true);
      return true;
    };
    assert.equal(ownerNode.star.send(seat, Uint8Array.of(seat, 1)), true);
    assert.equal(nodes[seat].star.send(owner, Uint8Array.of(seat, 2), true), true);
    if (seat !== 0) {
      const other = seat === 7 ? 1 : seat + 1;
      if (other !== owner) assert.equal(nodes[seat].star.send(other, Uint8Array.of(3)), false);
    }
  }
  for (let seat = 0; seat < count; seat++) {
    if (seat === owner) continue;
    assert.deepEqual(nodes[seat].log.frames, [[owner, [seat, 1], false]]);
  }
  assert.equal(ownerNode.log.frames.length, 7);
  for (let seat = 0; seat < count; seat++) {
    if (seat === owner) continue;
    assert.equal(ownerNode.log.frames.some((row) => row[0] === seat && row[1][0] === seat && row[1][1] === 2 && row[2] === true), true);
  }
  ownerNode.star.receive(owner, "rtc:ice:");
  assert.equal(ownerNode.log.closed, 1);
  for (const node of nodes) node.star.close();
});

test("invalid admission throws and ice options pass through", async (t) => {
  installTimers(t);
  assert.throws(() => gridStar({ seat: 0, count: 1, owner: 0, sendSignal() {} }), /Invalid star admission/);
  assert.throws(() => gridStar({ seat: 0, count: 9, owner: 0, sendSignal() {} }), /Invalid star admission/);
  assert.throws(() => gridStar({ seat: 0, count: 4, owner: 4, sendSignal() {} }), /Invalid star admission/);
  const iceServers = [{ urls: "turn:relay.example.invalid" }];
  const { star, log } = starOptions({
    seat: 0, count: 2, owner: 0, iceServers, relayOnly: true,
  });
  star.start();
  await flush();
  assert.deepEqual(log.peers[0].opts.iceServers, iceServers);
  assert.equal(log.peers[0].opts.relayOnly, true);
  star.close();
});

test("queued rtc signals drain once after each peer starts", async (t) => {
  installTimers(t);
  const { star, log } = starOptions({ seat: 1, count: 3, owner: 0 });
  star.start();
  star.receive(0, "rtc:offer:v=0");
  star.receive(0, "rtc:ice:");
  await flush();
  assert.deepEqual(log.peers[0].received, ["rtc:offer:v=0", "rtc:ice:"]);
  assert.equal(log.closed, 0);
  star.close();
});

test("owner frame floods are limited per edge", async (t) => {
  installTimers(t);
  const { star, log } = starOptions({ seat: 0, count: 3, owner: 0 });
  star.start();
  await flush();
  log.peers[0].open();
  log.peers[1].open();
  for (let i = 0; i < 200; i++) log.peers[0].frame(Uint8Array.of(i), false);
  for (let i = 0; i < 50; i++) log.peers[1].frame(Uint8Array.of(i), true);
  assert.equal(log.frames.length, 250);
  assert.equal(log.closed, 0);
  log.peers[0].frame(Uint8Array.of(1), false);
  assert.equal(log.closed, 1);
});

function liveSeats(count, mask) {
  const seats = [];
  for (let seat = 0; seat < count; seat++) if (mask & (1 << seat)) seats.push(seat);
  return seats;
}

function destIndex(owner, mask, seat) {
  let index = 0;
  for (let i = 0; i < seat; i++) if (i !== owner && (mask & (1 << i))) index++;
  return index;
}

async function openMaskedStar(t, { count, owner, mask }) {
  installTimers(t);
  const seats = liveSeats(count, mask);
  const nodes = [];
  for (let seat = 0; seat < count; seat++) {
    const log = { peers: [], starts: [], closes: 0, signals: [], frames: [], opens: 0, closed: 0 };
    const node = { seat, log, star: null };
    if (mask & (1 << seat)) {
      node.star = gridStar({
        seat,
        count,
        owner,
        activeMask: mask,
        sendSignal(to, text) {
          log.signals.push([to, text]);
          nodes[to].star.receive(seat, text);
          return true;
        },
        onFrame(from, bytes, latest) {
          log.frames.push([from, Array.from(bytes), latest]);
        },
        onOpen() { log.opens++; },
        onClose() { log.closed++; },
        createPeer: mockPeerFactory(log),
      });
    }
    nodes.push(node);
  }
  for (const seat of seats) nodes[seat].star.start();
  await flush();
  const ownerNode = nodes[owner];
  assert.equal(ownerNode.log.peers.length, seats.length - 1);
  for (const seat of seats) {
    if (seat === owner) continue;
    assert.equal(nodes[seat].log.peers.length, 1);
    const index = destIndex(owner, mask, seat);
    ownerNode.log.peers[index].opts.signal("rtc:offer:" + seat);
    nodes[seat].log.peers[0].opts.signal("rtc:answer:" + seat);
  }
  await flush();
  for (const seat of seats) {
    for (const peer of nodes[seat].log.peers) peer.open();
  }
  assert.equal(seats.every((seat) => nodes[seat].log.opens === 1), true);
  for (const seat of seats) {
    if (seat === owner) continue;
    const ownerPeer = ownerNode.log.peers[destIndex(owner, mask, seat)];
    const leafPeer = nodes[seat].log.peers[0];
    ownerPeer.send = function send(bytes, latest) {
      leafPeer.frame(bytes, latest === true);
      return true;
    };
    leafPeer.send = function send(bytes, latest) {
      ownerPeer.frame(bytes, latest === true);
      return true;
    };
  }
  return { nodes, seats, ownerNode };
}

test("3-seat mask dials only active peers and rejects inactive signaling", async (t) => {
  const count = 3;
  const owner = 2;
  const mask = (1 << 0) | (1 << 2);
  const { nodes, ownerNode } = await openMaskedStar(t, { count, owner, mask });
  assert.deepEqual(ownerNode.log.starts, [0]);
  assert.equal(nodes[1].star, null);
  assert.equal(ownerNode.star.send(0, Uint8Array.of(1, 2)), true);
  assert.equal(nodes[0].star.send(owner, Uint8Array.of(9), true), true);
  assert.equal(ownerNode.star.send(1, Uint8Array.of(3)), false);
  assert.equal(nodes[0].star.send(1, Uint8Array.of(4)), false);
  assert.deepEqual(nodes[0].log.frames, [[owner, [1, 2], false]]);
  assert.deepEqual(ownerNode.log.frames, [[0, [9], true]]);
  assert.equal(ownerNode.log.signals.every(([to]) => to === 0), true);
  ownerNode.star.receive(1, "rtc:ice:");
  assert.equal(ownerNode.log.closed, 1);
  for (const node of nodes) node.star?.close();
});

test("8-seat mask keeps an arbitrary owner and skips inactive seats", async (t) => {
  const count = 8;
  const owner = 5;
  const mask = (1 << 1) | (1 << 3) | (1 << 5) | (1 << 7);
  const { nodes, seats, ownerNode } = await openMaskedStar(t, { count, owner, mask });
  assert.deepEqual(seats, [1, 3, 5, 7]);
  assert.deepEqual(ownerNode.log.starts, [0, 0, 0]);
  for (const seat of [0, 2, 4, 6]) {
    assert.equal(nodes[seat].star, null);
    assert.equal(ownerNode.star.send(seat, Uint8Array.of(seat)), false);
  }
  for (const seat of seats) {
    if (seat === owner) continue;
    assert.equal(ownerNode.star.send(seat, Uint8Array.of(seat, 1)), true);
    assert.equal(nodes[seat].star.send(owner, Uint8Array.of(seat, 2), true), true);
    assert.deepEqual(nodes[seat].log.frames, [[owner, [seat, 1], false]]);
  }
  assert.equal(ownerNode.log.frames.length, 3);
  assert.equal(ownerNode.log.signals.every(([to]) => mask & (1 << to)), true);
  ownerNode.star.receive(0, "rtc:offer:v=0");
  assert.equal(ownerNode.log.closed, 1);
  for (const node of nodes) node.star?.close();
});

test("migration rebuilds a star around a nonzero owner", async (t) => {
  const count = 8;
  const first = await openMaskedStar(t, { count, owner: 3, mask: (1 << count) - 1 });
  for (const node of first.nodes) node.star?.close();

  const owner = 6;
  const mask = (1 << 2) | (1 << 3) | (1 << 6);
  const { nodes, seats, ownerNode } = await openMaskedStar(t, { count, owner, mask });
  assert.deepEqual(seats, [2, 3, 6]);
  assert.equal(ownerNode.log.peers.length, 2);
  assert.deepEqual(ownerNode.log.starts, [0, 0]);
  assert.equal(nodes[2].log.peers[0].opts.seat, 1);
  assert.equal(nodes[3].log.peers[0].opts.seat, 1);
  assert.equal(ownerNode.star.send(2, Uint8Array.of(2)), true);
  assert.equal(nodes[3].star.send(owner, Uint8Array.of(3), true), true);
  assert.equal(ownerNode.star.send(0, Uint8Array.of(0)), false);
  assert.deepEqual(nodes[2].log.frames, [[owner, [2], false]]);
  assert.deepEqual(ownerNode.log.frames, [[3, [3], true]]);
  ownerNode.star.receive(7, "rtc:ice:");
  assert.equal(ownerNode.log.closed, 1);
  for (const node of nodes) node.star?.close();
});

test("invalid masks throw without widening admission", async (t) => {
  installTimers(t);
  const admit = (fields) => gridStar({ sendSignal() {}, ...fields });
  assert.throws(() => admit({ seat: 0, count: 3, owner: 0, activeMask: 0 }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 0, count: 3, owner: 0, activeMask: 1 }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 1, count: 3, owner: 0, activeMask: 0b101 }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 0, count: 3, owner: 2, activeMask: 0b011 }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 0, count: 3, owner: 0, activeMask: 0b1111 }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 0, count: 8, owner: 5, activeMask: 1 << 8 }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 0, count: 4, owner: 0, activeMask: 1.5 }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 0, count: 4, owner: 0, activeMask: -1 }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 0, count: 4, owner: 0, activeMask: NaN }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 0, count: 4, owner: 0, activeMask: null }), /Invalid star admission/);
  assert.throws(() => admit({ seat: 0, count: 4, owner: 0, activeMask: "3" }), /Invalid star admission/);
  const omitted = starOptions({ seat: 2, count: 3, owner: 2 });
  omitted.star.start();
  await flush();
  assert.equal(omitted.log.peers.length, 2);
  omitted.star.close();
  const { star, log } = starOptions({ seat: 0, count: 3, owner: 0, activeMask: 0b111 });
  star.start();
  await flush();
  assert.equal(log.peers.length, 2);
  star.close();
});

function meshLog() {
  return { peers: [], starts: [], closes: 0, signals: [], frames: [], opens: 0, closed: 0, drops: [] };
}

function meshRtcSeat(seat, dest) {
  return seat < dest ? 0 : 1;
}

function meshDests(count, mask, seat) {
  const dests = [];
  for (let i = 0; i < count; i++) if (i !== seat && (mask & (1 << i))) dests.push(i);
  return dests;
}

function meshPeer(node, dest) {
  const dests = meshDests(node.count, node.mask, node.seat);
  return node.log.peers[dests.indexOf(dest)];
}

async function openMesh(t, { count, owner, mask, mesh = true }) {
  const timers = installTimers(t);
  const seats = liveSeats(count, mask);
  const nodes = [];
  for (let seat = 0; seat < count; seat++) {
    const log = meshLog();
    const node = { seat, count, mask, log, star: null, timers };
    if (mask & (1 << seat)) {
      node.star = gridStar({
        seat,
        count,
        owner,
        activeMask: mask,
        mesh,
        sendSignal(to, text) {
          log.signals.push([to, text]);
          nodes[to].star.receive(seat, text);
          return true;
        },
        onFrame(from, bytes, latest) {
          log.frames.push([from, Array.from(bytes), latest]);
        },
        onOpen() { log.opens++; },
        onClose() { log.closed++; },
        onDrop(from) { log.drops.push(from); },
        createPeer: mockPeerFactory(log),
      });
    }
    nodes.push(node);
  }
  for (const seat of seats) nodes[seat].star.start();
  await flush();
  for (const seat of seats) {
    const dests = meshDests(count, mask, seat);
    assert.equal(nodes[seat].log.peers.length, dests.length);
    assert.deepEqual(nodes[seat].log.peers.map((peer) => peer.opts.seat), dests.map((dest) => meshRtcSeat(seat, dest)));
    assert.equal(nodes[seat].log.peers.every((peer) => peer.opts.mesh === true), true);
  }
  for (const seat of seats) {
    for (const dest of meshDests(count, mask, seat)) {
      meshPeer(nodes[seat], dest).opts.signal("rtc:offer:" + seat + ":" + dest);
    }
  }
  await flush();
  for (const seat of seats) {
    for (const peer of nodes[seat].log.peers) peer.open();
  }
  assert.equal(seats.every((seat) => nodes[seat].log.opens === 1), true);
  for (const seat of seats) {
    for (const dest of meshDests(count, mask, seat)) {
      const local = meshPeer(nodes[seat], dest);
      const remote = meshPeer(nodes[dest], seat);
      local.send = function send(bytes, latest) {
        remote.frame(bytes, latest === true);
        return true;
      };
    }
  }
  return { nodes, seats, timers };
}

test("mesh dials every other active seat with the lower index as offerer", async (t) => {
  installTimers(t);
  const { star, log } = starOptions({ seat: 2, count: 4, owner: 0, mesh: true });
  star.start();
  await flush();
  assert.equal(log.peers.length, 3);
  assert.deepEqual(log.peers.map((peer) => peer.opts.seat), [1, 1, 0]);
  assert.deepEqual(log.starts, [1, 1, 0]);
  assert.equal(log.peers.every((peer) => peer.opts.mesh === true), true);
  log.peers[0].open();
  log.peers[1].open();
  assert.equal(log.opens, 0);
  log.peers[2].open();
  assert.equal(log.opens, 1);
  star.close();
});

test("mesh stays closed until every edge opens", async (t) => {
  const { nodes, seats } = await (async () => {
    const timers = installTimers(t);
    const count = 4;
    const owner = 1;
    const mask = 0b1111;
    const nodes = [];
    for (let seat = 0; seat < count; seat++) {
      const log = meshLog();
      const node = { seat, count, mask, log };
      node.star = gridStar({
        seat, count, owner, activeMask: mask, mesh: true,
        sendSignal() { return true; },
        onOpen() { log.opens++; },
        onClose() { log.closed++; },
        onDrop(from) { log.drops.push(from); },
        createPeer: mockPeerFactory(log),
      });
      nodes.push(node);
    }
    for (const node of nodes) node.star.start();
    await flush();
    nodes[0].log.peers[0].open();
    nodes[0].log.peers[1].open();
    assert.equal(nodes[0].log.opens, 0);
    nodes[0].log.peers[2].open();
    assert.equal(nodes[0].log.opens, 1);
    for (const node of nodes) node.star.close();
    return { nodes, seats: liveSeats(count, mask), timers };
  })();
  assert.equal(seats.length, 4);
  assert.equal(nodes.every((node) => node.log.closed === 1), true);
});

test("mesh isolated loss after open drops one edge and keeps the rest", async (t) => {
  const { nodes } = await openMesh(t, { count: 4, owner: 0, mask: 0b1111 });
  assert.equal(nodes[1].star.send(2, Uint8Array.of(2)), true);
  assert.equal(nodes[1].star.send(3, Uint8Array.of(3)), true);
  meshPeer(nodes[1], 2).close();
  assert.deepEqual(nodes[1].log.drops, [2]);
  assert.equal(nodes[1].log.closed, 0);
  assert.equal(meshPeer(nodes[1], 0).closed, false);
  assert.equal(meshPeer(nodes[1], 3).closed, false);
  meshPeer(nodes[1], 2).close();
  assert.deepEqual(nodes[1].log.drops, [2]);
  assert.equal(nodes[1].star.send(2, Uint8Array.of(9)), false);
  assert.equal(nodes[1].star.send(8, Uint8Array.of(9)), false);
  assert.equal(nodes[1].star.send(0, Uint8Array.of(1)), true);
  assert.equal(nodes[1].star.send(3, Uint8Array.of(4)), true);
  assert.equal(nodes[0].star.send(1, Uint8Array.of(5)), true);
  assert.equal(nodes[3].star.send(1, Uint8Array.of(6), true), true);
  assert.deepEqual(nodes[0].log.frames.at(-1), [1, [1], false]);
  assert.deepEqual(nodes[3].log.frames.at(-1), [1, [4], false]);
  assert.equal(nodes[0].log.closed, 0);
  assert.equal(nodes[2].log.closed, 0);
  assert.equal(nodes[3].log.closed, 0);
  for (const node of nodes) node.star.close();
});

test("mesh drop fences one edge without onDrop", async (t) => {
  const { nodes, timers } = await openMesh(t, { count: 3, owner: 2, mask: 0b111 });
  const jobs = timers.jobs.length;
  nodes[0].star.drop(1);
  assert.deepEqual(nodes[0].log.drops, []);
  assert.equal(nodes[0].log.closed, 0);
  assert.equal(nodes[0].star.send(1, Uint8Array.of(1)), false);
  assert.equal(nodes[0].star.send(2, Uint8Array.of(2)), true);
  assert.deepEqual(nodes[2].log.frames.at(-1), [0, [2], false]);
  nodes[0].star.drop(1);
  nodes[0].star.receive(1, "rtc:ice:");
  assert.equal(nodes[0].log.closed, 0);
  assert.equal(timers.jobs.length, jobs);
  for (const node of nodes) node.star.close();
});

test("8-way sparse mesh routes only live seats", async (t) => {
  const count = 8;
  const owner = 5;
  const mask = (1 << 1) | (1 << 3) | (1 << 5) | (1 << 7);
  const { nodes, seats, timers } = await openMesh(t, { count, owner, mask });
  assert.deepEqual(seats, [1, 3, 5, 7]);
  const jobs = timers.jobs.length;
  for (const seat of [0, 2, 4, 6]) {
    assert.equal(nodes[seat].star, null);
    assert.equal(nodes[1].star.send(seat, Uint8Array.of(seat)), false);
  }
  for (const from of seats) {
    for (const to of seats) {
      if (from === to) {
        assert.equal(nodes[from].star.send(to, Uint8Array.of(from, to)), false);
        continue;
      }
      assert.equal(nodes[from].star.send(to, Uint8Array.of(from, to), from < to), true);
    }
  }
  for (const to of seats) {
    for (const from of seats) {
      if (from === to) continue;
      assert.equal(nodes[to].log.frames.some((row) =>
        row[0] === from && row[1][0] === from && row[1][1] === to && row[2] === (from < to)), true);
    }
  }
  assert.equal(nodes[1].log.signals.every(([to]) => mask & (1 << to)), true);
  nodes[1].star.receive(0, "rtc:offer:v=0");
  assert.equal(nodes[1].log.closed, 1);
  assert.equal(timers.jobs.length, jobs);
  for (const node of nodes) node.star?.close();
});

test("mesh open clears the deadline and does not arm later timers", async (t) => {
  const timers = installTimers(t);
  const { star, log } = starOptions({ seat: 0, count: 2, owner: 0, mesh: true });
  star.start();
  await flush();
  log.peers[0].open();
  assert.equal(log.opens, 1);
  const jobs = timers.jobs.length;
  timers.fire(8000);
  assert.equal(log.closed, 0);
  assert.equal(star.send(1, Uint8Array.of(1)), true);
  star.drop(1);
  assert.equal(timers.jobs.length, jobs);
  star.close();
});

test("mesh permits 12kiB reliable control and keeps latest at 1024", async (t) => {
  installTimers(t);
  const { star, log } = starOptions({ seat: 0, count: 2, owner: 0, mesh: true });
  star.start();
  await flush();
  log.peers[0].open();
  assert.equal(log.opens, 1);
  assert.equal(log.peers[0].opts.mesh, true);
  const control = new Uint8Array(12 * 1024);
  control[0] = 7;
  assert.equal(star.send(1, control), true);
  assert.equal(star.send(1, new Uint8Array(12 * 1024 + 1)), false);
  assert.equal(star.send(1, new Uint8Array(1024), true), true);
  assert.equal(star.send(1, new Uint8Array(1025), true), false);
  log.peers[0].frame(control, false);
  log.peers[0].frame(new Uint8Array(1024), true);
  assert.equal(log.frames.length, 2);
  assert.equal(log.frames[0][1].length, 12 * 1024);
  assert.equal(log.frames[1][2], true);
  log.peers[0].frame(new Uint8Array(1025), true);
  assert.equal(log.closed, 1);

  const starDefault = starOptions({ seat: 0, count: 2, owner: 0 });
  starDefault.star.start();
  await flush();
  starDefault.log.peers[0].open();
  assert.equal(starDefault.star.send(1, new Uint8Array(1025)), false);
  starDefault.star.close();
});

test("mesh loss before open still tears down once", async (t) => {
  const timers = installTimers(t);
  const { star, log } = starOptions({
    seat: 1, count: 3, owner: 0, mesh: true,
    onDrop(from) { log.drops.push(from); },
  });
  log.drops = [];
  star.start();
  await flush();
  log.peers[0].open();
  assert.equal(log.opens, 0);
  log.peers[1].close();
  assert.equal(log.closed, 1);
  assert.deepEqual(log.drops, []);
  assert.equal(star.send(0, Uint8Array.of(1)), false);
  timers.fire(8000);
  assert.equal(log.closed, 1);
});

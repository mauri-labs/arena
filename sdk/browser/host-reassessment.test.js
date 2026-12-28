import test from "node:test";
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {controlSampleCost, createHostReassessment} from "./host-reassessment.js";

const LOCAL = 0;
const PEER = 1;

function clock(start = 0) {
  let time = start;
  return {
    now: () => time,
    advance(ms) { time += ms; },
    set(ms) { time = ms; },
  };
}

function setup(overrides = {}) {
  const time = overrides.clock ?? clock();
  const calls = [];
  let yieldImpl = overrides.yieldHost;
  const api = createHostReassessment({
    now: overrides.now ?? time.now,
    yieldHost: () => {
      calls.push(time.now());
      if (typeof yieldImpl === "function") return yieldImpl();
      return true;
    },
  });
  return {
    api,
    time,
    calls,
    setYield(fn) { yieldImpl = fn; },
    host(seat = LOCAL, generation = 1, tick = 0, localSeat = LOCAL) {
      return api.host({seat, generation, tick}, localSeat);
    },
    sample(tick, extra = {}) {
      return api.sample({
        tick,
        lagMs: 80,
        backlog: 4,
        peerLagMs: 20,
        peerBacklog: 0,
        ...extra,
      });
    },
  };
}

function fillWorse(s, startTick, count) {
  for (let i = 0; i < count; i++) s.sample(startTick + i);
}

test("controlSampleCost combines lag and backlog and rejects bad bounds", () => {
  assert.equal(controlSampleCost({lagMs: 20, backlog: 0}), 21);
  assert.equal(controlSampleCost({lagMs: 20.4, backlog: 2}), 53);
  assert.equal(controlSampleCost({lagMs: 0, backlog: 0}), 1);
  assert.equal(controlSampleCost(), undefined);
  assert.equal(controlSampleCost(null), undefined);
  assert.equal(controlSampleCost({lagMs: -1, backlog: 0}), undefined);
  assert.equal(controlSampleCost({lagMs: NaN, backlog: 0}), undefined);
  assert.equal(controlSampleCost({lagMs: 10001, backlog: 0}), undefined);
  assert.equal(controlSampleCost({lagMs: 10, backlog: -1}), undefined);
  assert.equal(controlSampleCost({lagMs: 10, backlog: 1.5}), undefined);
  assert.equal(controlSampleCost({lagMs: 10, backlog: 257}), undefined);
  assert.equal(controlSampleCost({lagMs: "20", backlog: 0}), undefined);
});

test("createHostReassessment requires now and yieldHost functions", () => {
  assert.throws(() => createHostReassessment(), TypeError);
  assert.throws(() => createHostReassessment({now: () => 0}), TypeError);
  assert.throws(() => createHostReassessment({yieldHost() {}, now: 1}), TypeError);
  const api = createHostReassessment({yieldHost() { return false; }});
  assert.equal(typeof api.host, "function");
  assert.equal(typeof api.sample, "function");
  assert.equal(typeof api.visibility, "function");
});

test("host rejects invalid assignment and stale generations", () => {
  const s = setup();
  assert.equal(s.api.host(null, LOCAL), false);
  assert.equal(s.api.host({seat: 2, generation: 1, tick: 0}, LOCAL), false);
  assert.equal(s.api.host({seat: 0, generation: 0, tick: 0}, LOCAL), false);
  assert.equal(s.api.host({seat: 0, generation: 1, tick: -1}, LOCAL), false);
  assert.equal(s.api.host({seat: 0, generation: 1.5, tick: 0}, LOCAL), false);
  assert.equal(s.api.host({seat: 0, generation: 1, tick: 0}, 3), false);
  assert.equal(s.host(), true);
  assert.equal(s.api.host({seat: 1, generation: 1, tick: 4}, LOCAL), true);
  assert.equal(s.api.host({seat: 0, generation: 0, tick: 4}, LOCAL), false);
  assert.equal(s.api.host({seat: 0, generation: 1, tick: 4}, LOCAL), true);
});

test("sample is ignored unless this seat is the active local host", () => {
  const s = setup();
  assert.equal(s.sample(1), false);
  assert.equal(s.host(PEER), true);
  s.time.advance(4000);
  fillWorse(s, 1, 6);
  assert.equal(s.calls.length, 0);
  assert.equal(s.host(LOCAL, 2, 6), true);
  assert.equal(s.sample(6, {lagMs: 10, backlog: 0, peerLagMs: 90, peerBacklog: 5}), true);
  assert.equal(s.calls.length, 0);
});

test("invalid or stale samples never change the decision or flood yieldHost", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  assert.equal(s.api.sample(null), false);
  assert.equal(s.sample(0, {lagMs: -4}), false);
  assert.equal(s.sample(0, {backlog: 1.2}), false);
  assert.equal(s.sample(0, {peerLagMs: Infinity}), false);
  assert.equal(s.sample(0, {peerBacklog: 999}), false);
  assert.equal(s.sample(-1), false);
  fillWorse(s, 1, 3);
  assert.equal(s.sample(3), false);
  assert.equal(s.sample(2), false);
  assert.equal(s.calls.length, 0);
  s.sample(4);
  assert.equal(s.calls.length, 1);
  s.sample(5);
  assert.equal(s.calls.length, 1);
});

test("hysteresis ignores a single spike and a margin-sized lead", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  s.sample(1, {lagMs: 20, backlog: 0, peerLagMs: 18, peerBacklog: 0});
  s.sample(2, {lagMs: 20, backlog: 0, peerLagMs: 18, peerBacklog: 0});
  s.sample(3, {lagMs: 90, backlog: 8, peerLagMs: 10, peerBacklog: 0});
  s.sample(4, {lagMs: 20, backlog: 0, peerLagMs: 18, peerBacklog: 0});
  s.sample(5, {lagMs: 40, backlog: 1, peerLagMs: 24, peerBacklog: 1});
  s.sample(6, {lagMs: 40, backlog: 1, peerLagMs: 24, peerBacklog: 1});
  s.sample(7, {lagMs: 40, backlog: 1, peerLagMs: 24, peerBacklog: 1});
  s.sample(8, {lagMs: 40, backlog: 1, peerLagMs: 24, peerBacklog: 1});
  assert.equal(s.calls.length, 0);
});

test("sustained worse telemetry yields once after the sample window", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  fillWorse(s, 1, 3);
  assert.equal(s.calls.length, 0);
  assert.equal(s.sample(4), true);
  assert.equal(s.calls.length, 1);
  fillWorse(s, 5, 6);
  assert.equal(s.calls.length, 1);
});

test("recovery of the last sample holds the yield even if the median is worse", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  fillWorse(s, 1, 3);
  s.sample(4, {lagMs: 10, backlog: 0, peerLagMs: 80, peerBacklog: 4});
  assert.equal(s.calls.length, 0);
  fillWorse(s, 5, 4);
  assert.equal(s.calls.length, 1);
});

test("cooldown after host assignment blocks elective yield until now advances", () => {
  const s = setup();
  s.host();
  fillWorse(s, 1, 8);
  assert.equal(s.calls.length, 0);
  s.time.advance(2999);
  s.sample(9);
  assert.equal(s.calls.length, 0);
  s.time.advance(1);
  s.sample(10);
  assert.equal(s.calls.length, 1);
});

test("a later generation reset starts a new cooldown and clears the window", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  fillWorse(s, 1, 4);
  assert.equal(s.calls.length, 1);
  assert.equal(s.host(LOCAL, 2, 4), true);
  s.sample(5);
  s.sample(6);
  s.sample(7);
  s.sample(8);
  assert.equal(s.calls.length, 1);
  s.time.advance(3000);
  s.sample(9);
  assert.equal(s.calls.length, 2);
});

test("visibility hide yields once without waiting for cooldown", () => {
  const s = setup();
  s.host();
  assert.equal(s.api.visibility(true), true);
  assert.equal(s.calls.length, 1);
  assert.equal(s.api.visibility(true), false);
  assert.equal(s.calls.length, 1);
  assert.equal(s.api.visibility("hidden"), false);
  assert.equal(s.api.visibility(false), true);
  assert.equal(s.api.visibility(true), false);
  assert.equal(s.calls.length, 1);
  assert.equal(s.api.visibility(false), true);
  assert.equal(s.host(LOCAL, 2, 0), true);
  assert.equal(s.calls.length, 1);
  assert.equal(s.api.visibility(true), true);
  assert.equal(s.calls.length, 2);
});

test("failed hide yield stays one-shot until the page is shown again", () => {
  const s = setup();
  s.host();
  s.setYield(() => false);
  assert.equal(s.api.visibility(true), false);
  assert.equal(s.calls.length, 1);
  assert.equal(s.api.visibility(true), false);
  assert.equal(s.calls.length, 1);
  assert.equal(s.api.visibility(false), true);
  assert.equal(s.api.visibility(true), false);
  assert.equal(s.calls.length, 2);
});

test("hide does not yield when this seat is not hosting", () => {
  const s = setup();
  assert.equal(s.api.visibility(true), false);
  s.host(PEER);
  assert.equal(s.api.visibility(true), false);
  assert.equal(s.calls.length, 0);
});

test("a local host assignment while hidden yields once and samples stay idle", () => {
  const s = setup();
  s.host(PEER);
  assert.equal(s.api.visibility(true), false);
  assert.equal(s.host(LOCAL, 2, 0), true);
  assert.equal(s.calls.length, 1);
  s.time.advance(4000);
  fillWorse(s, 1, 6);
  assert.equal(s.calls.length, 1);
  assert.equal(s.api.visibility(false), true);
  fillWorse(s, 7, 4);
  assert.equal(s.calls.length, 1);
});

test("an exact gain margin still needs a full stable window", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  const edge = {lagMs: 52, backlog: 0, peerLagMs: 20, peerBacklog: 0};
  s.sample(1, edge);
  s.sample(2, edge);
  s.sample(3, edge);
  assert.equal(s.calls.length, 0);
  s.sample(4, edge);
  assert.equal(s.calls.length, 1);
});

test("yieldHost exceptions fail closed and stay retryable later", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  s.setYield(() => { throw Error("busy"); });
  fillWorse(s, 1, 4);
  assert.equal(s.calls.length, 1);
  s.setYield(() => true);
  s.time.advance(1000);
  s.sample(5);
  assert.equal(s.calls.length, 2);
});

test("reentrant sample, host and visibility inside yieldHost do not flood", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  let nested = 0;
  s.setYield(() => {
    nested += 1;
    s.sample(20);
    s.api.visibility(true);
    s.host(LOCAL, 1, 0);
    return true;
  });
  fillWorse(s, 1, 4);
  assert.equal(nested, 1);
  assert.equal(s.calls.length, 1);
});

test("failed yieldHost can retry only after the retry interval and a new event", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  s.setYield(() => false);
  fillWorse(s, 1, 4);
  assert.equal(s.calls.length, 1);
  s.sample(5);
  assert.equal(s.calls.length, 1);
  s.time.advance(1000);
  s.sample(6);
  assert.equal(s.calls.length, 2);
  s.setYield(() => true);
  s.time.advance(1000);
  s.sample(7);
  assert.equal(s.calls.length, 3);
  s.sample(8);
  assert.equal(s.calls.length, 3);
});

test("a throwing or non-finite clock fails closed for elective yield", () => {
  const throwing = setup({now() { throw Error("clock"); }});
  throwing.host();
  fillWorse(throwing, 1, 6);
  assert.equal(throwing.calls.length, 0);
  assert.equal(throwing.api.visibility(true), false);

  let n = 0;
  const bad = setup({now() { return n++ === 0 ? 0 : NaN; }});
  bad.host();
  fillWorse(bad, 1, 6);
  assert.equal(bad.calls.length, 0);
});

test("host reassessment uses no timers or polling", () => {
  const src = readFileSync(new URL("./host-reassessment.js", import.meta.url), "utf8");
  assert.equal(/\bsetTimeout\b|\bsetInterval\b|\brequestAnimationFrame\b/.test(src), false);
});

test("controlSampleCost accepts inclusive lag and backlog bounds", () => {
  assert.equal(controlSampleCost({lagMs: 10000, backlog: 256}), 14097);
  assert.equal(controlSampleCost({lagMs: 10000, backlog: 0}), 10001);
  assert.equal(controlSampleCost({lagMs: 0, backlog: 256}), 4097);
});

test("seat 1 can reassess as the local host and ignores a better peer", () => {
  const s = setup();
  assert.equal(s.host(PEER, 1, 0, PEER), true);
  s.time.advance(4000);
  for (let i = 1; i <= 6; i++) {
    s.sample(i, {lagMs: 12, backlog: 0, peerLagMs: 90, peerBacklog: 6});
  }
  assert.equal(s.calls.length, 0);
  fillWorse(s, 7, 8);
  assert.equal(s.calls.length, 1);
});

test("samples older than the assignment tick are ignored", () => {
  const s = setup();
  s.host(LOCAL, 1, 10);
  s.time.advance(4000);
  fillWorse(s, 6, 4);
  assert.equal(s.calls.length, 0);
  fillWorse(s, 10, 4);
  assert.equal(s.calls.length, 1);
});

test("out-of-range generation and tick values are rejected", () => {
  const s = setup();
  assert.equal(s.api.host({seat: 0, generation: 2147483648, tick: 0}, LOCAL), false);
  assert.equal(s.api.host({seat: 0, generation: 1, tick: 2147483648}, LOCAL), false);
  assert.equal(s.host(), true);
  s.time.advance(4000);
  assert.equal(s.sample(2147483648), false);
  fillWorse(s, 1, 4);
  assert.equal(s.calls.length, 1);
});

test("yieldHost must return true and a window stays bounded after many samples", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  s.setYield(() => 1);
  fillWorse(s, 1, 4);
  assert.equal(s.calls.length, 1);
  s.setYield(() => true);
  s.time.advance(1000);
  for (let i = 5; i <= 20; i++) s.sample(i);
  assert.equal(s.calls.length, 2);
  s.sample(21);
  assert.equal(s.calls.length, 2);
});

test("four consecutive margin samples are required even after an earlier lead", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  fillWorse(s, 1, 3);
  s.sample(4, {lagMs: 21, backlog: 0, peerLagMs: 20, peerBacklog: 0});
  fillWorse(s, 5, 3);
  assert.equal(s.calls.length, 0);
  s.sample(8);
  assert.equal(s.calls.length, 1);
});

test("reentrant host assignment is ignored while yieldHost is running", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  s.setYield(() => {
    assert.equal(s.host(LOCAL, 2, 4), false);
    return true;
  });
  fillWorse(s, 1, 4);
  assert.equal(s.calls.length, 1);
  s.time.advance(4000);
  fillWorse(s, 5, 4);
  assert.equal(s.calls.length, 1);
});

test("a hide observed during a failed elective yield still yields once", () => {
  const s = setup();
  s.host();
  s.time.advance(4000);
  s.setYield(() => {
    s.api.visibility(true);
    return false;
  });
  fillWorse(s, 1, 4);
  assert.equal(s.calls.length, 2);
  assert.equal(s.api.visibility(true), false);
  assert.equal(s.calls.length, 2);
});

import test from "node:test";
import assert from "node:assert/strict";
import { duelClock } from "./duel-clock.js";

const PERIOD = 1000 / 60;

function fakeClock() {
  let time = 0, next = 1;
  const jobs = new Map();
  return {
    now: () => time,
    get pending() { return jobs.size; },
    schedule(fn, delay) {
      const id = next++;
      jobs.set(id, { fn, due: time + delay });
      return id;
    },
    cancel(id) { jobs.delete(id); },
    idle(ms) { time += ms; },
    jump(ms) { time += ms; },
    fire() {
      assert.equal(jobs.size, 1);
      const [id, job] = jobs.entries().next().value;
      jobs.delete(id);
      time = Math.max(time, job.due);
      job.fn();
    },
    fireEarly() {
      assert.equal(jobs.size, 1);
      const [id, job] = jobs.entries().next().value;
      jobs.delete(id);
      job.fn();
    },
    leftover() {
      return [...jobs.values()];
    },
  };
}

function drive(step, clock = fakeClock()) {
  const clocked = duelClock(step, {
    now: clock.now, schedule: clock.schedule, cancel: clock.cancel,
  });
  return { clocked, clock };
}

test("fixed 60Hz ticks only when due, one-shot timer", () => {
  const clock = fakeClock();
  const ticks = [];
  const { clocked } = drive(() => { ticks.push(clock.now()); }, clock);
  clocked.start();
  assert.equal(clock.pending, 1);
  assert.equal(ticks.length, 0);
  clock.idle(PERIOD - 0.01);
  clock.fireEarly();
  assert.equal(ticks.length, 0);
  assert.equal(clock.pending, 1);
  clock.fire();
  assert.equal(ticks.length, 1);
  assert.ok(Math.abs(ticks[0] - PERIOD) < 1e-6);
  clock.fire();
  assert.equal(ticks.length, 2);
  assert.ok(Math.abs(ticks[1] - 2 * PERIOD) < 1e-9);
  clocked.stop();
  assert.equal(clock.pending, 0);
});

test("delayed callback catches up at most four ticks and discards excess", () => {
  const clock = fakeClock();
  let n = 0;
  const { clocked } = drive(() => { n++; }, clock);
  clocked.start();
  clock.jump(PERIOD * 3.5);
  clock.fireEarly();
  assert.equal(n, 3);
  assert.equal(clock.pending, 1);
  clock.fire();
  assert.equal(n, 4);

  n = 0;
  clocked.stop();
  clocked.start();
  const epoch = clock.now();
  clock.jump(PERIOD * 10);
  clock.fireEarly();
  assert.equal(n, 4);
  assert.equal(clock.pending, 1);
  const nextDue = clock.leftover()[0].due;
  assert.ok(Math.abs(nextDue - (epoch + 11 * PERIOD)) < 1e-6);
  clock.idle(0);
  clock.fire();
  assert.equal(n, 5);
  clocked.stop();

  n = 0;
  clocked.start();
  const phaseEpoch = clock.now();
  clock.jump(PERIOD * 5.25);
  clock.fireEarly();
  assert.equal(n, 4);
  assert.equal(clock.pending, 1);
  assert.ok(Math.abs(clock.leftover()[0].due - (phaseEpoch + 6 * PERIOD)) < 1e-6);
  clocked.stop();
});

test("step false or stop during callback ends the clock", () => {
  const clock = fakeClock();
  let n = 0;
  const { clocked } = drive(() => {
    n++;
    return n < 3;
  }, clock);
  clocked.start();
  clock.fire();
  clock.fire();
  clock.fire();
  assert.equal(n, 3);
  assert.equal(clock.pending, 0);
  clock.idle(PERIOD * 8);
  assert.equal(clock.pending, 0);
  assert.equal(n, 3);

  const clock2 = fakeClock();
  let m = 0;
  const inner = duelClock(() => {
    m++;
    inner.stop();
  }, { now: clock2.now, schedule: clock2.schedule, cancel: clock2.cancel });
  inner.start();
  clock2.fire();
  assert.equal(m, 1);
  assert.equal(clock2.pending, 0);
  clock2.idle(PERIOD * 4);
  assert.equal(m, 1);

  const clock3 = fakeClock();
  let k = 0;
  const burst = duelClock(() => {
    k++;
    return k < 2;
  }, { now: clock3.now, schedule: clock3.schedule, cancel: clock3.cancel });
  burst.start();
  clock3.jump(PERIOD * 10);
  clock3.fireEarly();
  assert.equal(k, 2);
  assert.equal(clock3.pending, 0);
});

test("stop leaves no idle work; restart ignores stale timers", () => {
  const clock = fakeClock();
  let n = 0;
  const held = [];
  const clocked = duelClock(() => { n++; }, {
    now: clock.now,
    schedule(fn, delay) {
      const id = clock.schedule(fn, delay);
      held.push(fn);
      return id;
    },
    cancel: clock.cancel,
  });
  clocked.start();
  const stale = held[0];
  clocked.stop();
  assert.equal(clock.pending, 0);
  clock.idle(600000);
  assert.equal(n, 0);
  assert.equal(clock.pending, 0);

  clocked.start();
  assert.equal(clock.pending, 1);
  stale();
  assert.equal(n, 0);
  assert.equal(clock.pending, 1);
  clock.fire();
  assert.equal(n, 1);
  clocked.stop();
  assert.equal(clock.pending, 0);
});

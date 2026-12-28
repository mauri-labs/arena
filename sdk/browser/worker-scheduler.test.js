import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createWorkerScheduler } from "./worker-scheduler.js";

const MAX_JOBS = 32;
const MAX_DELAY = 2147483647;

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function installWorker(t, WorkerImpl) {
  const previous = globalThis.Worker;
  globalThis.Worker = WorkerImpl;
  t.after(() => { globalThis.Worker = previous; });
}

class FakeWorker {
  constructor(url, options) {
    this.url = url;
    this.options = options;
    this.posted = [];
    this.terminated = false;
    FakeWorker.last = this;
  }
  postMessage(data) {
    if (this.terminated) throw Error("Worker terminated");
    this.posted.push(data);
  }
  terminate() { this.terminated = true; }
  deliver(data) { this.onmessage?.({ data }); }
  fail() { this.onerror?.({ message: "fail" }); }
}

test("scheduler sources use one-shot timers and no polling", () => {
  for (const name of ["./worker-scheduler.js", "./worker-deadline.js"]) {
    const src = readFileSync(new URL(name, import.meta.url), "utf8");
    assert.equal(src.includes("setInterval"), false);
    assert.equal(src.includes("requestAnimationFrame"), false);
    assert.equal(/setTimeout\([^,]+,\s*0\s*\)\s*;?\s*setTimeout/.test(src), false);
  }
  const worker = readFileSync(new URL("./worker-deadline.js", import.meta.url), "utf8");
  assert.match(worker, /setTimeout\(/);
  assert.equal(worker.includes("while ("), false);
});

test("DOM fallback schedules, fires, cancels late work and closes", async (t) => {
  installWorker(t, undefined);
  const scheduler = createWorkerScheduler();
  t.after(() => scheduler.close());
  assert.equal(typeof scheduler.now(), "number");

  const fired = [];
  const a = scheduler.schedule(() => fired.push("a"), 0);
  const b = scheduler.schedule(() => fired.push("b"), 20);
  scheduler.cancel(b);
  await wait(40);
  assert.deepEqual(fired, ["a"]);
  assert.equal(typeof a, "number");

  const c = scheduler.schedule(() => fired.push("c"), 0);
  scheduler.close();
  await wait(20);
  assert.deepEqual(fired, ["a"]);
  assert.throws(() => scheduler.schedule(() => {}, 0), /closed/);
  scheduler.cancel(c);
  scheduler.close();
});

test("DOM fallback rejects invalid callbacks and bounds pending jobs", (t) => {
  installWorker(t, undefined);
  const scheduler = createWorkerScheduler();
  t.after(() => scheduler.close());
  assert.throws(() => scheduler.schedule(null, 0), TypeError);
  const ids = [];
  for (let i = 0; i < MAX_JOBS; i++) ids.push(scheduler.schedule(() => {}, MAX_DELAY));
  assert.throws(() => scheduler.schedule(() => {}, 0), /full/);
  scheduler.cancel(ids[0]);
  assert.equal(typeof scheduler.schedule(() => {}, 0), "number");
});

test("Worker constructor failure falls back to DOM timers", async (t) => {
  installWorker(t, class { constructor() { throw Error("blocked"); } });
  const scheduler = createWorkerScheduler();
  t.after(() => scheduler.close());
  let fired = false;
  scheduler.schedule(() => { fired = true; }, 0);
  await wait(20);
  assert.equal(fired, true);
});

test("dedicated Worker owns one-shot deadlines and drops late fires", (t) => {
  installWorker(t, FakeWorker);
  const previousTimeout = globalThis.setTimeout;
  let timeouts = 0;
  globalThis.setTimeout = (...args) => {
    timeouts++;
    return previousTimeout(...args);
  };
  t.after(() => { globalThis.setTimeout = previousTimeout; });

  const scheduler = createWorkerScheduler();
  t.after(() => scheduler.close());
  const worker = FakeWorker.last;
  assert.ok(String(worker.url).endsWith("worker-deadline.js"));
  assert.equal(worker.options.type, "module");

  const fired = [];
  const keep = scheduler.schedule(() => fired.push("keep"), 16);
  const drop = scheduler.schedule(() => fired.push("drop"), 16);
  assert.equal(timeouts, 0);
  assert.deepEqual(worker.posted.filter((m) => m.op === "schedule").map((m) => m.id), [keep, drop]);

  scheduler.cancel(drop);
  assert.equal(worker.posted.at(-1).op, "cancel");
  worker.deliver({ op: "fire", id: drop });
  worker.deliver({ op: "fire", id: keep });
  worker.deliver({ op: "fire", id: keep });
  assert.deepEqual(fired, ["keep"]);
});

test("Worker errors migrate pending jobs to DOM timers", async (t) => {
  installWorker(t, FakeWorker);
  const scheduler = createWorkerScheduler();
  t.after(() => scheduler.close());
  const worker = FakeWorker.last;
  let fired = false;
  const id = scheduler.schedule(() => { fired = true; }, 0);
  worker.fail();
  worker.deliver({ op: "fire", id });
  await wait(20);
  assert.equal(fired, true);
  assert.equal(worker.terminated, true);
});

test("close terminates the Worker and ignores later fires", (t) => {
  installWorker(t, FakeWorker);
  const scheduler = createWorkerScheduler();
  const worker = FakeWorker.last;
  let fired = false;
  const id = scheduler.schedule(() => { fired = true; }, 10);
  scheduler.close();
  worker.deliver({ op: "fire", id });
  assert.equal(fired, false);
  assert.equal(worker.terminated, true);
  assert.equal(worker.posted.some((m) => m.op === "close"), true);
  scheduler.close();
  scheduler.cancel(id);
});

test("Worker without postMessage falls back to DOM timers", async (t) => {
  installWorker(t, class { terminate() {} });
  const scheduler = createWorkerScheduler();
  t.after(() => scheduler.close());
  let fired = false;
  scheduler.schedule(() => { fired = true; }, 0);
  await wait(20);
  assert.equal(fired, true);
});

test("postMessage failure migrates pending jobs to DOM timers", async (t) => {
  installWorker(t, class extends FakeWorker {
    postMessage() { throw Error("post failed"); }
  });
  const scheduler = createWorkerScheduler();
  t.after(() => scheduler.close());
  const worker = FakeWorker.last;
  let fired = false;
  scheduler.schedule(() => { fired = true; }, 0);
  await wait(20);
  assert.equal(fired, true);
  assert.equal(worker.terminated, true);
});

test("close survives Worker shutdown errors and drops late fires", (t) => {
  installWorker(t, class extends FakeWorker {
    postMessage(data) {
      super.postMessage(data);
      if (data.op === "close") throw Error("close failed");
    }
  });
  const scheduler = createWorkerScheduler();
  const worker = FakeWorker.last;
  let fired = false;
  const id = scheduler.schedule(() => { fired = true; }, 10);
  scheduler.close();
  worker.deliver({ op: "fire", id });
  assert.equal(fired, false);
  assert.equal(worker.terminated, true);
});

test("onmessageerror migrates pending jobs to DOM timers", async (t) => {
  installWorker(t, FakeWorker);
  const scheduler = createWorkerScheduler();
  t.after(() => scheduler.close());
  const worker = FakeWorker.last;
  let fired = false;
  const id = scheduler.schedule(() => { fired = true; }, 0);
  worker.onmessageerror?.({ message: "decode" });
  worker.deliver({ op: "fire", id });
  await wait(20);
  assert.equal(fired, true);
  assert.equal(worker.terminated, true);
});

test("cancelled zero-delay work never fires", async (t) => {
  installWorker(t, undefined);
  const scheduler = createWorkerScheduler();
  t.after(() => scheduler.close());
  let fired = false;
  const id = scheduler.schedule(() => { fired = true; }, 0);
  scheduler.cancel(id);
  await wait(20);
  assert.equal(fired, false);
});

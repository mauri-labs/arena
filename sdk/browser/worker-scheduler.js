// Browser-only opt-in one-shot scheduler for connectDuel.scheduler.
// A same-origin deadline Worker keeps timers independent of drawing.
// DOM timers are the fallback when the Worker is unavailable or fails.

const MAX_JOBS = 32;
const MAX_DELAY = 2147483647;

function delayOf(ms) {
  const n = Number(ms);
  if (!Number.isFinite(n) || n <= 0) return 0;
  return n > MAX_DELAY ? MAX_DELAY : n;
}

function openWorker() {
  const Ctor = globalThis.Worker;
  if (typeof Ctor !== "function") return null;
  try {
    const worker = new Ctor(new URL("./worker-deadline.js", import.meta.url), { type: "module" });
    if (!worker || typeof worker.postMessage !== "function") {
      try { worker?.terminate?.(); } catch {}
      return null;
    }
    return worker;
  } catch {
    return null;
  }
}

export function createWorkerScheduler() {
  const now = () => performance.now();
  const jobs = new Map();
  let seq = 1, closed = false, worker = openWorker(), usingDom = !worker;

  function post(message) {
    if (!worker || usingDom) return false;
    try {
      worker.postMessage(message);
      return true;
    } catch {
      fallback();
      return false;
    }
  }

  function armDom(id, job) {
    if (closed || job.timer !== undefined) return;
    const wait = Math.max(0, job.due - now());
    job.timer = setTimeout(() => fire(id), wait > MAX_DELAY ? MAX_DELAY : wait);
  }

  function fallback() {
    if (usingDom) return;
    usingDom = true;
    const current = worker;
    worker = null;
    if (current) {
      current.onmessage = current.onerror = current.onmessageerror = null;
      try { current.terminate(); } catch {}
    }
    if (closed) return;
    for (const [id, job] of jobs) armDom(id, job);
  }

  function fire(id) {
    if (!Number.isSafeInteger(id) || id <= 0) return;
    const job = jobs.get(id);
    if (!job || closed) return;
    jobs.delete(id);
    if (job.timer !== undefined) {
      clearTimeout(job.timer);
      job.timer = undefined;
    }
    job.fn();
  }

  if (worker) {
    worker.onmessage = (event) => {
      const data = event?.data;
      if (closed || usingDom || !data || data.op !== "fire") return;
      fire(data.id);
    };
    worker.onerror = worker.onmessageerror = () => fallback();
  }

  return {
    now,
    schedule(callback, ms) {
      if (closed) throw Error("Scheduler closed");
      if (typeof callback !== "function") throw TypeError("Invalid scheduler callback");
      if (jobs.size >= MAX_JOBS) throw Error("Scheduler full");
      if (seq > Number.MAX_SAFE_INTEGER) throw Error("Scheduler exhausted");
      const id = seq++, delay = delayOf(ms);
      const job = { fn: callback, due: now() + delay, timer: undefined };
      jobs.set(id, job);
      if (!post({ op: "schedule", id, ms: delay })) armDom(id, job);
      return id;
    },
    cancel(id) {
      const job = jobs.get(id);
      if (!job) return;
      jobs.delete(id);
      if (job.timer !== undefined) clearTimeout(job.timer);
      if (!usingDom) post({ op: "cancel", id });
    },
    close() {
      if (closed) return;
      closed = true;
      for (const job of jobs.values()) {
        if (job.timer !== undefined) clearTimeout(job.timer);
      }
      jobs.clear();
      usingDom = true;
      const current = worker;
      worker = null;
      if (!current) return;
      try { current.postMessage({ op: "close" }); } catch {}
      current.onmessage = current.onerror = current.onmessageerror = null;
      try { current.terminate(); } catch {}
    },
  };
}

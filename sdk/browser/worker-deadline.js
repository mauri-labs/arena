// Dedicated deadline worker. Owns one-shot timers only. No polling, drawing,
// or host authority. The page scheduler ignores fires after cancel or close.

const MAX_JOBS = 32;
const MAX_DELAY = 2147483647;
const timers = new Map();
let stopped = false;

function validId(id) {
  return Number.isSafeInteger(id) && id > 0;
}

function delayOf(ms) {
  const n = Number(ms);
  if (!Number.isFinite(n) || n <= 0) return 0;
  return n > MAX_DELAY ? MAX_DELAY : n;
}

function clearJob(id) {
  const timer = timers.get(id);
  if (timer === undefined) return;
  clearTimeout(timer);
  timers.delete(id);
}

function onMessage(event) {
  const data = event?.data;
  if (!data || typeof data !== "object" || stopped) return;
  if (data.op === "close") {
    stopped = true;
    for (const id of [...timers.keys()]) clearJob(id);
    return;
  }
  if (data.op === "cancel") {
    if (validId(data.id)) clearJob(data.id);
    return;
  }
  if (data.op !== "schedule" || !validId(data.id) ||
      (timers.size >= MAX_JOBS && !timers.has(data.id)))
    return;
  clearJob(data.id);
  const id = data.id;
  timers.set(id, setTimeout(() => {
    timers.delete(id);
    if (!stopped) globalThis.postMessage({ op: "fire", id });
  }, delayOf(data.ms)));
}

function ownsDeadlines() {
  if (typeof DedicatedWorkerGlobalScope === "function" &&
      globalThis instanceof DedicatedWorkerGlobalScope) return true;
  return typeof WorkerGlobalScope === "function" &&
    globalThis instanceof WorkerGlobalScope &&
    typeof document === "undefined";
}

if (ownsDeadlines()) globalThis.addEventListener("message", onMessage);

import { choosePlacement } from "./placement.js";
export { choosePlacement, measureTicks } from "./placement.js";
export { createSubhosts } from "./subhost.js";
export { discoverPeers, webSocketSource } from "./grid-discovery.js";
export { gridJournal } from "./grid-journal.js";
export { connectGrid, pairOwner } from "./grid.js";
export { createCheckpointStore } from "./confirmed-checkpoint.js";
export { createWorkerScheduler } from "./worker-scheduler.js";
export { validateIceConfig } from "./ice-config.js";
export { createHostReassessment } from "./host-reassessment.js";
export { connectDuel } from "./duel.js";
export { createPeerLink } from "./peer-link.js";

// The embedding service owns admission and the event stream. No credential
// enters the worker. Authorization must check a local, current event projection.
export async function openPlayerHost({
  module, assignment, policy, restore, authorize, signal, onStop, timeoutMs = 5000,
}) {
  if (choosePlacement(policy).mode !== "player") throw Error("Player hosting disallowed");
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 60000)
    throw Error("Invalid worker deadline");
  // Authorize the complete assignment against the coordinator projection,
  // including the release, audience, consent policy and expected digest.
  assignment = structuredClone(assignment);
  policy = structuredClone(policy);
  const { generation, players, tickHz } = assignment;
  const hidden = () => typeof document !== "undefined" && document.hidden;
  function allowed() {
    try {
      return !signal?.aborted && !hidden() && authorize(assignment, policy, module) === true;
    } catch { return false; }
  }
  if (!allowed()) throw Error("Inactive host grant");
  // The coordinator supplies the expected digest over the trusted control path.
  // Copy before the asynchronous digest so a shared buffer cannot be swapped.
  if (restore) {
    if (!(restore.bytes instanceof Uint8Array) || restore.bytes.length > 65536 ||
        typeof assignment.checkpointDigest !== "string") throw Error("Invalid checkpoint");
    const bytes = new Uint8Array(restore.bytes);
    const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
    if (Array.from(hash, b => b.toString(16).padStart(2, "0")).join("") !== assignment.checkpointDigest)
      throw Error("Checkpoint mismatch");
    restore = {bytes, fromGeneration:restore.fromGeneration};
    if (!allowed()) throw Error("Inactive host grant");
  } else if (assignment.checkpointDigest != null) throw Error("Missing checkpoint");
  const worker = new Worker(new URL("./host-worker.js", import.meta.url), { type: "module" });
  let pending, serial = 0, closed = false;
  function stop(reason = "closed") {
    if (closed) return;
    closed = true;
    worker.terminate();
    signal?.removeEventListener("abort", revoke);
    globalThis.removeEventListener?.("pagehide", suspend);
    globalThis.document?.removeEventListener("visibilitychange", visibility);
    if (pending) {
      clearTimeout(pending.timer);
      pending.reject(Error(reason));
      pending = undefined;
    }
    onStop?.(reason);
  }
  const revoke = () => stop("Grant revoked");
  const suspend = () => stop("Device suspended");
  const visibility = () => { if (hidden()) suspend(); };
  signal?.addEventListener("abort", revoke, { once: true });
  globalThis.addEventListener?.("pagehide", suspend);
  globalThis.document?.addEventListener("visibilitychange", visibility);
  worker.onerror = worker.onmessageerror = () => stop("Worker failed");
  worker.onmessage = ({ data }) => {
    if (!allowed()) return revoke();
    if (!pending || data.id !== pending.id) return stop("Unexpected worker reply");
    if (data.error && !data.rejected) return stop(data.error);
    const { reject } = pending;
    const { resolve, timer } = pending;
    clearTimeout(timer);
    pending = undefined;
    if (data.error) reject(Error(data.error));
    else resolve(data.value);
  };
  function request(op, ...args) {
    if (!allowed()) revoke();
    if (closed || pending) return Promise.reject(Error(closed ? "Host closed" : "Host busy"));
    return new Promise((resolve, reject) => {
      const id = ++serial;
      const timer = setTimeout(() => stop("Worker deadline"), timeoutMs);
      pending = { id, resolve, reject, timer };
      try { worker.postMessage({ id, op, args }); }
      catch { stop("Invalid worker request"); }
    });
  }
  const initial = await request("open", module, assignment, restore);
  return {
    initial, generation, players, tickHz, stop,
    baseline: seat => request("baseline", seat),
    snapshot: () => request("snapshot"),
    async step(nowUs, commands = [], project = true) {
      if (!Array.isArray(commands) || commands.length > 128 || !Number.isSafeInteger(nowUs) ||
          typeof project !== "boolean") throw Error("Invalid batch");
      let size = 0;
      const batch = commands.map(({seat,bytes,online}) => {
        if (!Number.isInteger(seat) || seat < 0 || seat >= players) throw Error("Invalid seat");
        if (typeof online === "boolean" && bytes === undefined) return {seat,online};
        if (!(bytes instanceof Uint8Array) || bytes.length > 16384 ||
            (size += bytes.length) > 262144) throw Error("Input budget exceeded");
        return {seat,bytes:new Uint8Array(bytes)};
      });
      return request("step", nowUs, batch, project);
    },
  };
}
export { createSharedDelivery } from "./shared-delivery.js";
export { drivePlayerHost } from "./host-clock.js";
export { InputTimeline } from "./prediction-inputs.js";
export { PredictionLead } from "./prediction-lead.js";
export { predictionIslands } from "./prediction-islands.js";

// Event-driven duel host reassessment from confirmed gameplay telemetry.
// Call host() on assignment, sample() on committed control telemetry, and
// visibility() on page lifecycle. Lower cost is better. Elective yield waits
// for a stable gain margin and a post-transfer cooldown. Hide yields once.
// No timers, polling or network I/O.

const I32_MAX = 2147483647;
const LAG_MAX = 10000;
const BACKLOG_MAX = 256;
const BACKLOG_WEIGHT = 16;
const COST_MARGIN = 32;
const MIN_SAMPLES = 4;
const WINDOW = 8;
const COOLDOWN_MS = 3000;
const RETRY_MS = 1000;

const isSeat = (n) => n === 0 || n === 1;
const isTick = (n) => Number.isSafeInteger(n) && n >= 0 && n <= I32_MAX;
const isGen = (n) => Number.isSafeInteger(n) && n >= 1 && n <= I32_MAX;
const isLag = (n) => typeof n === "number" && Number.isFinite(n) && n >= 0 && n <= LAG_MAX;
const isBacklog = (n) => Number.isSafeInteger(n) && n >= 0 && n <= BACKLOG_MAX;

function median(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  const mid = sorted.length >> 1;
  if (sorted.length % 2) return sorted[mid];
  return (sorted[mid - 1] + sorted[mid]) / 2;
}

function readNow(now) {
  try {
    const t = now();
    return typeof t === "number" && Number.isFinite(t) ? t : undefined;
  } catch {
    return undefined;
  }
}

export function controlSampleCost(input) {
  const opts = input && typeof input === "object" ? input : null;
  if (!opts || !isLag(opts.lagMs) || !isBacklog(opts.backlog)) return undefined;
  return Math.round(1 + opts.lagMs + opts.backlog * BACKLOG_WEIGHT);
}

export function createHostReassessment({
  now = () => performance.now(),
  yieldHost,
} = {}) {
  if (typeof now !== "function" || typeof yieldHost !== "function")
    throw TypeError("Invalid host reassessment");

  let localSeat;
  let hostSeat;
  let generation = 0;
  let hostTick = 0;
  let lastSampleTick = -1;
  let assignedAt;
  let hidden = false;
  let hideYielded = false;
  let yielded = false;
  let busy = false;
  let lastAttemptAt;
  const window = [];

  function localHost() {
    return generation > 0 && localSeat === hostSeat;
  }

  function resetWindow() {
    window.length = 0;
    lastSampleTick = -1;
  }

  function cooledDown(at) {
    if (assignedAt === undefined || at < assignedAt) return false;
    return at - assignedAt >= COOLDOWN_MS;
  }

  function canRetry(at) {
    if (lastAttemptAt === undefined) return true;
    if (at < lastAttemptAt) return false;
    return at - lastAttemptAt >= RETRY_MS;
  }

  function beatsMargin(entry) {
    return entry.local >= entry.peer + COST_MARGIN;
  }

  function attemptYield(hide) {
    if (busy || yielded || !localHost()) return false;
    const at = readNow(now);
    if (at === undefined) return false;
    busy = true;
    lastAttemptAt = at;
    let ok = false;
    try {
      ok = yieldHost() === true;
    } catch {
      ok = false;
    } finally {
      busy = false;
    }
    if (ok) yielded = true;
    if (!hide && !yielded && hidden && !hideYielded && localHost()) {
      hideYielded = true;
      attemptYield(true);
    }
    return ok;
  }

  function peerBetter() {
    if (window.length < MIN_SAMPLES) return false;
    for (let i = window.length - MIN_SAMPLES; i < window.length; i++) {
      if (!beatsMargin(window[i])) return false;
    }
    const local = [];
    const peer = [];
    for (let i = 0; i < window.length; i++) {
      local.push(window[i].local);
      peer.push(window[i].peer);
    }
    const localMed = median(local);
    const peerMed = median(peer);
    const last = window[window.length - 1];
    return localMed >= peerMed + COST_MARGIN && last.local >= last.peer + COST_MARGIN;
  }

  return {
    host(assignment, seat) {
      if (busy) return false;
      if (!assignment || typeof assignment !== "object" || !isSeat(seat)) return false;
      const {seat: nextSeat, generation: nextGen, tick} = assignment;
      if (!isSeat(nextSeat) || !isGen(nextGen) || !isTick(tick)) return false;
      if (generation > 0 && nextGen < generation) return false;
      localSeat = seat;
      hostSeat = nextSeat;
      generation = nextGen;
      hostTick = tick;
      assignedAt = readNow(now);
      yielded = false;
      hideYielded = false;
      lastAttemptAt = undefined;
      resetWindow();
      if (hidden && localHost()) {
        hideYielded = true;
        attemptYield(true);
      }
      return true;
    },
    sample(telemetry) {
      if (busy || yielded || hidden || !localHost()) return false;
      if (!telemetry || typeof telemetry !== "object") return false;
      const {tick, lagMs, backlog, peerLagMs, peerBacklog} = telemetry;
      if (!isTick(tick) || tick < hostTick || tick <= lastSampleTick) return false;
      const local = controlSampleCost({lagMs, backlog});
      const peer = controlSampleCost({lagMs: peerLagMs, backlog: peerBacklog});
      if (local === undefined || peer === undefined) return false;
      lastSampleTick = tick;
      window.push({local, peer});
      if (window.length > WINDOW) window.shift();
      const at = readNow(now);
      if (at === undefined || !cooledDown(at) || !canRetry(at) || !peerBetter()) return true;
      attemptYield(false);
      return true;
    },
    visibility(nextHidden) {
      if (typeof nextHidden !== "boolean") return false;
      if (!nextHidden) {
        hidden = false;
        hideYielded = false;
        return true;
      }
      hidden = true;
      if (hideYielded || yielded || !localHost()) return false;
      if (busy) return false;
      hideYielded = true;
      return attemptYield(true);
    },
  };
}

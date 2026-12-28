// Bounded immutable local confirmed binary snapshots and a restore cursor.
// Restore applies a matching local image, then a contiguous suffix. No remote
// bytes, timers, or polling.

const DEFAULT_CAPACITY = 3;
const DEFAULT_MAX_BYTES = 1048576;
const MAX_CAPACITY = 32;
const MAX_ID = 128;
const DIGEST = /^[0-9a-f]{64}$/;

const isInt = (n) => Number.isSafeInteger(n);
const isId = (v) => typeof v === "string" && v.length > 0 && v.length <= MAX_ID;
const isDigest = (v) => typeof v === "string" && v.length === 64 && DIGEST.test(v);
const isGeneration = (n) => isInt(n) && n >= 1;
const isTick = (n) => isInt(n) && n >= 0;
const isRecord = (v) => !!v && typeof v === "object" && !Array.isArray(v);

function copyBytes(bytes, maxBytes) {
  if (!(bytes instanceof Uint8Array)) return null;
  const n = bytes.byteLength;
  if (n < 1 || n > maxBytes) return null;
  const out = new Uint8Array(n);
  out.set(bytes);
  return out;
}


function viewOf(entry) {
  return Object.freeze({
    generation: entry.generation,
    tick: entry.tick,
    digest: entry.digest,
    bytes: copyBytes(entry.bytes, entry.bytes.byteLength),
  });
}

function settled(value) {
  if (value === false) return false;
  if (value != null && typeof value.then === "function") return false;
  return true;
}

export function createCheckpointStore(opts = {}) {
  if (!isRecord(opts)) throw TypeError("Invalid checkpoint store");
  const matchId = opts.matchId;
  const release = opts.release;
  const capacity = opts.capacity === undefined ? DEFAULT_CAPACITY : opts.capacity;
  const maxBytes = opts.maxBytes === undefined ? DEFAULT_MAX_BYTES : opts.maxBytes;
  if (
    !isId(matchId) ||
    !isId(release) ||
    !isInt(capacity) ||
    capacity < 1 ||
    capacity > MAX_CAPACITY ||
    !isInt(maxBytes) ||
    maxBytes < 1 ||
    maxBytes > DEFAULT_MAX_BYTES
  ) {
    throw TypeError("Invalid checkpoint store");
  }

  const items = [];
  let generation = null;
  let cursor = null;

  function latestLocal(gen, tick) {
    let found = null;
    for (let i = 0; i < items.length; i++) {
      const item = items[i];
      if (item.generation === gen && item.tick <= tick) found = item;
    }
    return found;
  }

  return {
    put(entry) {
      try {
        if (!isRecord(entry)) return false;
        const gen = entry.generation;
        const tick = entry.tick;
        const digest = entry.digest;
        if (!isGeneration(gen) || !isTick(tick) || !isDigest(digest)) return false;
        const bytes = copyBytes(entry.bytes, maxBytes);
        if (!bytes) return false;
        if (generation !== null && gen < generation) return false;
        if (cursor && gen === cursor.generation && tick <= cursor.tick) return false;
        if (generation !== null && gen > generation) items.length = 0;
        generation = gen;
        items.push({
          generation: gen,
          tick,
          digest,
          bytes, // private copy; typed arrays cannot be frozen
        });
        if (items.length > capacity) items.shift();
        cursor = Object.freeze({ generation: gen, tick, digest });
        return true;
      } catch {
        return false;
      }
    },
    latest(query) {
      try {
        if (!isRecord(query)) return undefined;
        const gen = query.generation;
        const tick = query.tick;
        if (!isGeneration(gen) || !isTick(tick)) return undefined;
        if (generation === null || gen !== generation) return undefined;
        const found = latestLocal(gen, tick);
        return found ? viewOf(found) : undefined;
      } catch {
        return undefined;
      }
    },
    restore(request) {
      try {
        if (!isRecord(request)) return false;
        if ("bytes" in request) return false;
        if (request.matchId !== matchId || request.release !== release) return false;
        const gen = request.generation;
        const tick = request.tick;
        const digest = request.digest;
        if (!isGeneration(gen) || !isTick(tick) || !isDigest(digest)) return false;
        if (generation === null || gen !== generation) return false;
        if (typeof request.apply !== "function") return false;
        const found = latestLocal(gen, tick);
        if (!found || found.digest !== digest) return false;
        const bytes = copyBytes(found.bytes, maxBytes);
        if (!bytes) return false;
        if (!settled(request.apply(bytes))) return false;
        if (tick > found.tick) {
          if (typeof request.replay !== "function") return false;
          if (!settled(request.replay(found.tick, tick))) return false;
        }
        return true;
      } catch {
        return false;
      }
    },
    cursor() {
      return cursor;
    },
  };
}

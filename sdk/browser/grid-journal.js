// Bounded 3..8 seat grid view journal. Rows are contiguous signed i16 axes
// stored in lazy chunks. batch() encodes an inclusive window with grid-tail.
import { encodeGridTail } from "./grid-tail.js";

const MIN_COUNT = 3, MAX_COUNT = 8, MAX_TICK = 108000, MAX_ROWS = 90;
const CHUNK = 1024;

function fail(reason) {
  throw TypeError(reason);
}

function axis(v, lo, hi) {
  return Number.isSafeInteger(v) && v >= lo && v <= hi;
}

function validCount(n) {
  return Number.isSafeInteger(n) && n >= MIN_COUNT && n <= MAX_COUNT;
}

function validTick(n) {
  return Number.isSafeInteger(n) && n >= 1 && n <= MAX_TICK;
}

function readAxes(axes, count) {
  if (!Array.isArray(axes)) return null;
  const width = 4 * count;
  if (axes.length !== width) return null;
  const row = new Array(width);
  for (let i = 0; i < width; i++) {
    const v = axes[i];
    if (!axis(v, i % 4 < 2 ? -1000 : 0, 1000)) return null;
    row[i] = v;
  }
  return row;
}

export function gridJournal(count) {
  if (!validCount(count)) fail("Invalid grid journal");
  const width = 4 * count;
  const chunks = [];
  let first = 0;
  let last = 0;

  function chunkOf(tick) {
    return Math.floor((tick - 1) / CHUNK);
  }

  function offsetOf(tick) {
    return ((tick - 1) % CHUNK) * width;
  }

  function ensure(tick) {
    const i = chunkOf(tick);
    if (!chunks[i]) chunks[i] = new Int16Array(CHUNK * width);
    return chunks[i];
  }

  function rowAt(tick) {
    const buf = chunks[chunkOf(tick)];
    if (!buf) return null;
    const o = offsetOf(tick);
    const row = new Array(width);
    for (let i = 0; i < width; i++) row[i] = buf[o + i];
    return row;
  }

  function append(tick, axes) {
    try {
      if (!validTick(tick)) return false;
      const row = readAxes(axes, count);
      if (!row) return false;
      if (last === 0) {
        if (tick > MAX_TICK) return false;
      } else if (tick !== last + 1) {
        return false;
      }
      const buf = ensure(tick);
      const o = offsetOf(tick);
      for (let i = 0; i < width; i++) buf[o + i] = row[i];
      if (first === 0) first = tick;
      last = tick;
      return true;
    } catch {
      return false;
    }
  }

  function batch(from, to) {
    if (!Number.isSafeInteger(from) || !Number.isSafeInteger(to)) fail("Invalid grid journal");
    if (from < 1 || to < from || to > MAX_TICK) fail("Invalid grid journal");
    const n = to - from + 1;
    if (n > MAX_ROWS) fail("Invalid grid journal");
    if (first === 0 || from < first || to > last) fail("Missing grid journal");
    const rows = new Array(n);
    for (let i = 0; i < n; i++) {
      const row = rowAt(from + i);
      if (!row) fail("Missing grid journal");
      rows[i] = row;
    }
    return encodeGridTail(rows, count);
  }

  function clear() {
    chunks.length = 0;
    first = 0;
    last = 0;
  }

  return {
    append,
    batch,
    get last() {
      return last;
    },
    get first() {
      return first;
    },
    clear,
  };
}

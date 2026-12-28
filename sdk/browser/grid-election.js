import { decodeGridTail, encodeGridTail } from "./grid-tail.js";

const MAX_ROWS = 90;
const MAX_REPORT = 8200;
const DIGEST_INTERVAL = 30;

function fail(reason) {
  throw new TypeError("Grid election: " + reason);
}

function validTick(value) {
  return Number.isSafeInteger(value) && value >= 0;
}

function validDigest(value) {
  return Number.isInteger(value) && (value | 0) === value;
}

export function makeReport({ tick, history, digests, count }) {
  if (!validTick(tick) || !(history instanceof Map) || !(digests instanceof Map))
    fail("invalid local history");

  const rows = [];
  const oldestTick = Math.max(1, tick - MAX_ROWS + 1);
  let beforeHistory = false;
  for (let at = tick; at >= oldestTick; at--) {
    if (!history.has(at)) {
      beforeHistory = true;
      continue;
    }
    if (beforeHistory) fail("gap in local history");
    rows.push(history.get(at));
  }
  if (tick && !rows.length) fail("missing local history");

  const hashes = [];
  for (let at = tick - tick % DIGEST_INTERVAL; at >= oldestTick; at -= DIGEST_INTERVAL) {
    if (!digests.has(at)) continue;
    const digest = digests.get(at);
    if (!validDigest(digest)) fail("invalid local digest");
    hashes.push(at + "=" + digest);
  }

  return tick + ":" + encodeGridTail(rows.reverse(), count) + ":" + hashes.join(",");
}

function parseReport(report, count) {
  if (typeof report !== "string" || report.length > MAX_REPORT) fail("invalid report size");
  const fields = report.split(":");
  if (fields.length !== 3 || !/^(0|[1-9]\d{0,15})$/.test(fields[0])) fail("invalid report header");
  const tick = Number(fields[0]);
  if (!validTick(tick)) fail("invalid report tick");

  const rows = decodeGridTail(fields[1], count);
  if (rows.length > tick || (tick > 0 && !rows.length)) fail("missing report history");

  const digests = new Map();
  let previous = tick;
  for (const field of fields[2] ? fields[2].split(",") : []) {
    const parts = /^([1-9]\d{0,15})=(0|-?[1-9]\d{0,9})$/.exec(field);
    if (!parts) fail("invalid digest format");
    const at = Number(parts[1]);
    const digest = Number(parts[2]);
    if (!validTick(at) || at > previous || digests.has(at) ||
        at % DIGEST_INTERVAL || at <= tick - MAX_ROWS || !validDigest(digest))
      fail("invalid report digest");
    digests.set(at, digest);
    previous = at;
  }

  return { tick, rows, first: tick - rows.length + 1, digests };
}

function seatsIn(mask, count) {
  return Array.from({ length: count }, (_, seat) => seat).filter((seat) => mask & (1 << seat));
}

function compareHistory(a, b) {
  if (a.tick === 0 && b.tick === 0) return;
  const first = Math.max(a.first, b.first);
  const last = Math.min(a.tick, b.tick);
  if (first > last) fail("no overlapping history");
  for (let offset = 0; offset <= last - first; offset++) {
    const rowA = a.rows[first - a.first + offset];
    const rowB = b.rows[first - b.first + offset];
    if (rowA.some((axis, index) => axis !== rowB[index])) fail("divergent history");
  }
  for (const [at, hash] of a.digests) {
    if (b.digests.has(at) && b.digests.get(at) !== hash) fail("divergent digest");
  }
}

export function electGrid({ count, mask, owner, survivors, reports, allowBranches = false }) {
  if (!Number.isInteger(count) || count < 3 || count > 8 ||
      !Number.isInteger(mask) || mask <= 0 || mask >= (1 << count) ||
      !Number.isInteger(owner) || owner < 0 || owner >= count || !(mask & (1 << owner)) ||
      !Number.isInteger(survivors) || survivors <= 0 || survivors > mask || (survivors & ~mask) ||
      (allowBranches !== true && allowBranches !== false))
    fail("invalid roster");

  const voters = seatsIn(survivors, count);
  // Private unrated branches may continue with 1..N exact members.
  const quorum = allowBranches
    ? voters.length >= 1
    : voters.length >= 2 && voters.length * 2 > seatsIn(mask, count).length;
  if (!quorum || !(reports instanceof Map) || reports.size !== voters.length ||
      voters.some((seat) => !reports.has(seat)))
    fail("missing quorum or report coverage");

  const histories = voters.map((seat) => parseReport(reports.get(seat), count));
  let earliest = histories[0].tick;
  let latest = histories[0];
  for (const [index, history] of histories.entries()) {
    for (let other = 0; other < index; other++) compareHistory(history, histories[other]);
    earliest = Math.min(earliest, history.tick);
    if (history.tick > latest.tick) latest = history;
  }

  const rows = new Map();
  for (let offset = 1; offset <= latest.tick - earliest; offset++) {
    const at = earliest + offset;
    const row = latest.rows[at - latest.first];
    if (!row) fail("gap in replay history");
    rows.set(at, row);
  }

  while (!(survivors & (1 << owner))) owner = (owner + 1) % count;
  return { owner, tick: latest.tick, rows };
}

// Isolated whole-service load test, Node 24+, PostgreSQL CLI and AWS CLI.
// Build the host and examples and start local backing stores first. No release,
// room, bucket, or table belonging to the running local playtest is modified.
import assert from "node:assert/strict";
import { createHash, createHmac, randomUUID } from "node:crypto";
import { spawn, execFileSync } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import {
  copyFile,
  link,
  mkdtemp,
  readFile,
  rmdir,
  unlink,
  writeFile,
} from "node:fs/promises";
import {
  availableParallelism,
  totalmem,
  platform,
  arch,
  release,
} from "node:os";
import { fileURLToPath } from "node:url";
import { setTimeout as wait } from "node:timers/promises";
import path from "node:path";
import { JSON_PROTOCOL } from "../sdk/browser/match-v1.js";
import { encode, decode } from "../sdk/browser/msgpack.js";

const root = fileURLToPath(new URL("../", import.meta.url));
const outputPath = process.argv[2];
if (!outputPath) throw Error("pass a path for the JSON measurements");
const envfile = await readFile(path.join(root, ".local/runtime.env"), "utf8");
const defaults = Object.fromEntries(
  envfile
    .trim()
    .split("\n")
    .map((s) => [s.slice(0, s.indexOf("=")), s.slice(s.indexOf("=") + 1)]),
);
const pg = new URL(defaults.DATABASE_URL),
  objectOrigin = new URL(defaults.S3_ENDPOINT);
for (const u of [pg, objectOrigin])
  assert.ok(
    ["localhost", "127.0.0.1", "[::1]"].includes(u.hostname),
    "local backing stores required",
  );
const token = randomUUID().replaceAll("-", ""),
  secret = randomUUID().replaceAll("-", "");
const unique = randomUUID().replaceAll("-", "").slice(0, 12);
const database = "mauri_load_" + unique,
  bucket = "mauri-load-" + unique;
const dbEnv = {
  ...process.env,
  PGHOST: pg.hostname,
  PGPORT: pg.port,
  PGUSER: decodeURIComponent(pg.username),
  PGPASSWORD: decodeURIComponent(pg.password),
};
const awsEnv = {
  ...process.env,
  AWS_ACCESS_KEY_ID: defaults.S3_WRITE_KEY,
  AWS_SECRET_ACCESS_KEY: defaults.S3_WRITE_SECRET,
  AWS_DEFAULT_REGION: defaults.S3_REGION,
  AWS_EC2_METADATA_DISABLED: "true",
};
const aws = (...args) =>
  execFileSync(
    "aws",
    ["--endpoint-url", objectOrigin.origin, "--no-cli-pager", ...args],
    { env: awsEnv, stdio: "pipe" },
  );
const sql = (tool, ...args) =>
  execFileSync(tool, args, { env: dbEnv, stdio: "pipe" }).toString().trim();
const checksum = (bytes) => createHash("sha256").update(bytes).digest("hex");
const p = (a, n) =>
  a.length
    ? [...a].sort((x, y) => x - y)[
        Math.min(a.length - 1, Math.ceil((a.length * n) / 100) - 1)
      ]
    : null;
const summary = (a) => ({
  samples: a.length,
  p50: p(a, 50),
  p95: p(a, 95),
  p99: p(a, 99),
});
const working = { db: false, bucket: false };
const binaryFolder = await mkdtemp(path.join(root, ".local/load-"));
const sourceBinary =
  process.env.MAURI_LOAD_HOST_BINARY ||
  path.join(root, "target/debug/mauri-match-service");
const binary = path.join(binaryFolder, "host");
try {
  await link(sourceBinary, binary);
} catch {
  await copyFile(sourceBinary, binary);
}
const leases = new Map();
const uploaded = new Set();
const sink = createServer((req, res) => {
  req.resume();
  res.writeHead(204).end();
});
sink.listen(0, "127.0.0.1");
await once(sink, "listening");
let host, base, hostExit;
let interrupted = false;
for (const signal of ["SIGINT", "SIGTERM"])
  process.once(signal, () => {
    interrupted = true;
  });
async function start() {
  const reserve = createServer();
  reserve.listen(0, "127.0.0.1");
  await once(reserve, "listening");
  const port = reserve.address().port;
  await new Promise((r) => reserve.close(r));
  pg.pathname = "/" + database;
  base = "http://127.0.0.1:" + port;
  const env = {
    ...process.env,
    ...defaults,
    DATABASE_URL: pg.toString(),
    S3_BUCKET: bucket,
    MAURI_ADMIN_TOKEN: token,
    MAURI_TICKET_SECRET: secret,
    MAURI_MATCH_URL: base,
    MAURI_CLUB_URL: "http://127.0.0.1:" + sink.address().port,
    BIND_ADDR: "127.0.0.1:" + port,
  };
  host = spawn(binary, [], { env, stdio: ["ignore", "pipe", "pipe"] });
  hostExit = once(host, "exit");
  host.stdout.resume();
  host.stderr.resume();
  await until(
    async () => host.exitCode === null && (await fetch(base + "/readyz")).ok,
    15000,
    "starting private service",
  );
}
async function stop() {
  if (!host) return;
  host.kill("SIGTERM");
  await hostExit;
  host = undefined;
}
async function until(fn, ms, why) {
  const end = performance.now() + ms;
  do {
    if (interrupted) throw Error("load test interrupted");
    try {
      if (await fn()) return;
    } catch {}
    await wait(50);
  } while (performance.now() < end);
  throw Error("timeout " + why);
}
function matchControl(endpoint) {
  return (
    endpoint.startsWith("/internal/matches/") || endpoint === "/internal/stats"
  );
}
async function request(endpoint, method = "GET", obj) {
  if (interrupted) throw Error("load test interrupted");
  const binary = Buffer.isBuffer(obj);
  const pack = matchControl(endpoint) && obj !== undefined && !binary;
  const res = await fetch(base + endpoint, {
    method,
    headers: {
      "X-Admin-Token": token,
      ...(obj
        ? {
            "Content-Type": binary
              ? "application/octet-stream"
              : pack
                ? "application/msgpack"
                : "application/json",
          }
        : {}),
    },
    body: obj
      ? binary
        ? obj
        : pack
          ? encode(obj)
          : JSON.stringify(obj)
      : undefined,
  });
  const buf = new Uint8Array(await res.arrayBuffer());
  let hint = "";
  if (buf.length) {
    try {
      hint = (
        matchControl(endpoint)
          ? JSON.stringify(decode(buf))
          : new TextDecoder().decode(buf)
      ).slice(0, 120);
    } catch {
      hint = "undecodable " + buf.length + "B";
    }
  }
  assert.ok(
    res.ok,
    method + " " + endpoint + " " + res.status + " " + hint,
  );
  if (!buf.length) return null;
  if (matchControl(endpoint)) {
    assert.equal(res.headers.get("content-type"), "application/msgpack");
    return decode(buf);
  }
  return JSON.parse(new TextDecoder().decode(buf));
}
async function put(bytes, contentType, visibility) {
  const digest = checksum(bytes);
  if (!uploaded.has(digest)) {
    await request("/internal/blobs/" + digest, "PUT", bytes);
    uploaded.add(digest);
  }
  return { digest, size: bytes.length, contentType, visibility };
}
function leb(value) {
  const out = [];
  do {
    const low = value & 127;
    value = Math.floor(value / 128);
    out.push(low | (value ? 128 : 0));
  } while (value);
  return Buffer.from(out);
}
function componentVariant(wasm, label) {
  const name = Buffer.from("load-fixture");
  const data = Buffer.concat([leb(name.length), name, Buffer.from(label)]);
  return Buffer.concat([wasm, Buffer.from([0]), leb(data.length), data]);
}
async function publish(gameId, kind, wasm, entry, extraMaps) {
  const files = {
    "play.html": entry,
    "component.wasm": await put(wasm, "application/wasm", "private"),
  };
  const maps = {};
  for (const [id, data] of Object.entries(extraMaps ?? {})) {
    const name = "maps/" + id + ".json";
    maps[id] = name;
    files[name] = await put(data, "application/json", "private");
  }
  const table = kind === "tutorial-map";
  const built = await request("/internal/releases", "POST", {
    gameId,
    contract: "mauri:match-rules@1.0.0",
    gameProtocol: 1,
    rulesVersion: 1,
    recovery: table ? "checkpoint" : "abort",
    checkpointSchema: table ? 1 : null,
    tickHz: table ? 0 : 60,
    snapshotHz: table ? 0 : 20,
    component: "component.wasm",
    entry: "play.html",
    maps,
    defaultMap: table ? Object.keys(maps)[0] : null,
    files,
  });
  await request(
    "/internal/games/" + gameId + "/activate/" + built.release,
    "POST",
  );
  return built.release;
}
const out = {
  timestamp: new Date().toISOString(),
  hardware: {
    platform: platform(),
    arch: arch(),
    osRelease: release(),
    logicalCpus: availableParallelism(),
    ramBytes: totalmem(),
    node: process.version,
  },
  stages: [],
  cold: [],
};
const save = () => writeFile(outputPath, JSON.stringify(out, null, 2) + "\n");
const count = Number(process.env.MAURI_LOAD_RELEASES || 100);
assert.ok(Number.isInteger(count) && count >= 1 && count <= 100);
const seconds = Number(process.env.MAURI_LOAD_SECONDS || 9);
assert.ok(Number.isInteger(seconds) && seconds >= 5 && seconds <= 30);
async function newPair(game, roleMap) {
  const id = randomUUID();
  const start = performance.now();
  const m = await request("/internal/matches/" + id, "POST", {
    gameId: game,
    seats: 2,
    ...(roleMap ? { mapId: roleMap } : {}),
  });
  const pair = {
    id,
    ws: [],
    views: [null, null],
    last: 0,
    gaps: [],
    collect: false,
    ended: false,
    sequences: [0, 0],
  };
  leases.set(id, pair);
  const make = async (seat) => {
    const ws = new WebSocket(base.replace(/^http:/, "ws:") + "/ws/" + id, [
      JSON_PROTOCOL,
    ]);
    pair.ws[seat] = ws;
    await new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(Error("timeout waiting for first player view")),
        22000,
      );
      ws.addEventListener("open", () => {
        const claims = Buffer.from(
          encode({
            aud: "match",
            matchId: id,
            role: seat,
            exp: Math.floor(Date.now() / 1000) + 180,
            gameId: game,
            release: m.release,
          }),
        ).toString("base64url");
        ws.send(
          JSON.stringify({
            type: "auth",
            protocol: 1,
            ticket:
              claims +
              "." +
              createHmac("sha256", secret).update(claims).digest("base64url"),
          }),
        );
      });
      ws.addEventListener("message", (e) => {
        const v = JSON.parse(e.data);
        if (v.type === "finished") {
          pair.ended = true;
          return;
        }
        if (v.type !== "state" || !v.view) return;
        pair.views[seat] = v.view;
        if (v.view.phase === "live") {
          clearTimeout(timer);
          resolve();
          if (seat === 0 && pair.collect) {
            const now = performance.now();
            if (pair.last) pair.gaps.push(now - pair.last);
            pair.last = now;
          }
        }
      });
      ws.addEventListener("close", () => {
        clearTimeout(timer);
        reject(Error("socket closed before first playable view"));
      });
      ws.addEventListener("error", () => {
        clearTimeout(timer);
        reject(Error("websocket error"));
      });
    });
  };
  await Promise.all([make(0), make(1)]);
  pair.readyMs = performance.now() - start;
  return pair;
}
function send(pair, seat, payload) {
  if (pair.ws[seat]?.readyState === 1)
    pair.ws[seat].send(
      JSON.stringify({ type: "input", seq: ++pair.sequences[seat], payload }),
    );
}
async function closePair(pair) {
  if (!pair.ended) {
    if (pair.ws[0]?.readyState === 1)
      pair.ws[0].send(JSON.stringify({ type: "leave" }));
    await request("/internal/matches/" + pair.id + "/leave", "POST", {
      role: 0,
    });
    // The HTTP reply acknowledges the leave intent. The terminal event follows
    // the database commit; wait for it before stopping this benchmark process.
    await until(
      () => pair.ended,
      10000,
      "persisting the preceding match result",
    );
  }
  for (const w of pair.ws) w.close();
  leases.delete(pair.id);
}
async function stage(n, noisy = false) {
  await start();
  const before = await request("/internal/stats");
  if (!before.wasmStepUs)
    throw Error("rebuild host with timing telemetry before running");
  const sockets = [];
  for (let i = 0; i < n; i += 4)
    sockets.push(
      ...(await Promise.all(
        Array.from({ length: Math.min(4, n - i) }, () => newPair("load-001")),
      )),
    );
  const neighbor = noisy ? await newPair("load-map", "harbor") : null;
  // Both seats follow the most recent authoritative ball position. This keeps
  // the matches playable for the full measurement without controlling timing.
  const play = setInterval(() => {
    for (const pair of sockets) {
      for (const seat of [0, 1]) {
        const v = pair.views[seat];
        if (v?.phase === "live")
          send(pair, seat, { type: "move", y: v.ball.y });
      }
    }
  }, 100);
  let noisyInputs = 0,
    noise;
  if (neighbor)
    noise = setInterval(() => {
      // Turn-based selection/checkpoint work from a separate experience.
      const seat = neighbor.views[0]?.turn ?? 0;
      const pos = neighbor.views[seat]?.position;
      if (pos) {
        send(neighbor, seat, {
          type: "step",
          direction:
            seat === 0
              ? pos[1] === 0
                ? "south"
                : "north"
              : pos[1] === 2
                ? "south"
                : "north",
        });
        noisyInputs++;
      }
    }, 15);
  try {
    await wait(900);
    for (const pair of sockets) pair.collect = true;
    const from = await request("/internal/stats");
    await wait(seconds * 1000);
    const to = await request("/internal/stats");
    assert.ok(
      sockets.every((pair) => !pair.ended),
      "a Pong match ended during the timed sample",
    );
    const gaps = sockets.flatMap((pair) => pair.gaps);
    assert.ok(
      gaps.length >= n * seconds * 5,
      "insufficient peer snapshot samples",
    );
    const entry = {
      pongMatches: n,
      otherMatches: neighbor ? 1 : 0,
      seconds,
      noisyInputs,
      idleResidentBytes: before.residentBytes,
      residentBytes: to.residentBytes,
      activeMatches: to.activeMatches,
      activeSockets: to.activeSockets,
      wasmStepUs: to.wasmStepUs,
      tickDelayUs: to.tickDelayUs,
      missedTicks: to.missedTicks - from.missedTicks,
      snapshotGapMs: summary(gaps),
    };
    assert.equal(to.activeMatches, n + (neighbor ? 1 : 0));
    out.stages.push(entry);
    await save();
    console.log(
      "load stage",
      n,
      neighbor ? "with active neighbor" : "quiet",
      "p99 step µs",
      to.wasmStepUs.p99,
      "missed",
      entry.missedTicks,
    );
  } finally {
    clearInterval(play);
    clearInterval(noise);
    await Promise.all(
      [...sockets, ...(neighbor ? [neighbor] : [])].map(closePair),
    );
    await until(
      async () => (await request("/internal/stats")).activeMatches === 0,
      10000,
      "closing own sessions",
    );
    await stop();
  }
}
try {
  sql("createdb", database);
  working.db = true;
  aws("s3api", "create-bucket", "--bucket", bucket);
  working.bucket = true;
  await start();
  out.emptyProcess = await request("/internal/stats");
  const dir = (name) => path.join(root, "examples", name);
  const pBytes = await readFile(
    path.join(dir("tele-pong"), "target/wasm32-wasip2/release/tele_pong.wasm"),
  );
  const mBytes = await readFile(
    path.join(
      dir("tutorial-map"),
      "target/wasm32-wasip2/release/tutorial_map.wasm",
    ),
  );
  out.artifacts = {
    hostSha256: checksum(await readFile(binary)),
    pongSha256: checksum(pBytes),
    mapSha256: checksum(mBytes),
    hostBinary: process.env.MAURI_LOAD_HOST_BINARY
      ? "explicit"
      : "target/debug/mauri-match-service",
  };
  const entry = await put(
    Buffer.from("<title>Local load fixture</title>"),
    "text/html",
    "public",
  );
  const rawMap = JSON.parse(
    await readFile(path.join(dir("tutorial-map"), "maps/harbor.json")),
  );
  const startAt = performance.now();
  const releases = new Set();
  for (let i = 1; i <= count; i++) {
    const id = "load-" + String(i).padStart(3, "0");
    // Distinct binary digests exercise JIT/cache eviction; custom metadata
    // never changes the gameplay rules. Twenty releases use turn-based rules.
    const isMap = i % 5 === 0;
    releases.add(
      await publish(
        id,
        isMap ? "tutorial-map" : "tele-pong",
        componentVariant(isMap ? mBytes : pBytes, id),
        entry,
        isMap ? { harbor: Buffer.from(JSON.stringify(rawMap)) } : undefined,
      ),
    );
    if (i % 20 === 0) console.log("published", i);
  }
  assert.equal(releases.size, count);
  out.catalog = {
    releases: count,
    logicFamilies: count >= 5 ? 2 : 1,
    uniqueComponentDigests: count,
    publicationMs: performance.now() - startAt,
  };
  const maps = { harbor: Buffer.from(JSON.stringify(rawMap)) };
  for (let i = 0; i < 6; i++)
    maps["chart" + i] = Buffer.from(
      JSON.stringify({
        ...rawMap,
        decorativeLayer: "x".repeat(1024 * 1024),
        fixture: i,
      }),
    );
  await publish("load-map", "tutorial-map", mBytes, entry, maps);
  out.catalog.afterPublication = await request("/internal/stats");
  await stop();
  await start();
  out.catalog.coldIdle = await request("/internal/stats");
  // Separate the first component compilation from the subsequent cold map reads.
  const initial = await newPair("load-map", "harbor");
  out.coldFirstComponentAndSmallMapMs = initial.readyMs;
  await closePair(initial);
  for (let i = 0; i < 6; i++) {
    const key = "chart" + i;
    const cold = await newPair("load-map", key);
    await closePair(cold);
    const warm = await newPair("load-map", key);
    await closePair(warm);
    out.cold.push({
      mapBytes: maps[key].length,
      coldToFirstPlayableMs: cold.readyMs,
      warmToFirstPlayableMs: warm.readyMs,
    });
  }
  await stop();
  await save();
  for (const n of [1, 8, 24, 48]) await stage(n);
  await stage(8, true);
  console.log("PASS catalog, cold/warm maps, scale and noisy neighbor");
} finally {
  await stop().catch(() => {});
  sink.closeAllConnections();
  sink.close();
  if (working.db) sql("dropdb", "--force", database);
  if (working.bucket) aws("s3", "rb", "s3://" + bucket, "--force");
  await unlink(binary);
  await rmdir(binaryFolder);
}

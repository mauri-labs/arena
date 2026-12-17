import { spawnSync } from "node:child_process";
import {
  mkdtempSync,
  writeFileSync,
  copyFileSync,
  statSync,
  rmSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { resolve, join } from "node:path";
import { pathToFileURL, fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { encode } from "../browser/msgpack.js";

const [source, output] = process.argv.slice(2);
assert(
  source && output,
  "Usage: node sdk/typescript/build.mjs rules.ts rules.wasm",
);
const { default: game } = await import(pathToFileURL(resolve(source)));
assert(
  Number.isInteger(game.players) && game.players >= 1 && game.players <= 32,
);
const seats = Array.from({ length: game.players }, (_, i) => i);
// Build-time identity only: JSON keys stay stable for enumeration; rows emit MessagePack.
function json(v) {
  const text = JSON.stringify(v);
  assert.deepEqual(
    JSON.parse(text),
    v,
    "Rules must return plain, losslessly serializable JSON",
  );
  return text;
}
function enumerate() {
  const ids = new Map(),
    queue = [],
    nodes = [];
  function id(state) {
    const key = json(state);
    if (!ids.has(key)) {
      assert(
        ids.size < 4096,
        "More than 4096 states. Use Rust rules for large state spaces.",
      );
      ids.set(key, queue.length);
      queue.push(JSON.parse(key));
    }
    return ids.get(key);
  }
  id(game.initial);
  for (const state of queue) {
    const before = json(state);
    const result = game.result(state);
    assert(
      result === null ||
        (typeof result === "object" &&
          !Array.isArray(result) &&
          !("$arena" in result)),
    );
    const views = seats.map((i) => game.view(state, i));
    for (const view of views)
      assert(
        view && typeof view === "object" && !Array.isArray(view),
        "Each seat needs an object view",
      );
    const moves = seats.map((i) =>
      Object.fromEntries(
        Object.entries(result ? {} : game.moves(state, i)).map(([key, s]) => [
          key,
          id(s),
        ]),
      ),
    );
    const timer = result ? null : game.timeout?.(state);
    if (timer)
      assert(
        Number.isSafeInteger(timer.afterMs) &&
          timer.afterMs >= 10 &&
          timer.afterMs <= 86400000,
      );
    const timeout = timer ? [timer.afterMs, id(timer.next)] : null;
    assert.equal(json(state), before, "Rule mutated its input");
    const row = encode({ views, moves, timeout, result });
    assert(row.length <= 8192, "State row exceeds 8 KiB");
    nodes.push(row);
  }
  return nodes;
}
const nodes = enumerate();
assert.deepEqual(nodes, enumerate(), "Rules are not repeatable");
const runtime = fileURLToPath(new URL("./runtime/", import.meta.url));
const tmp = mkdtempSync(join(tmpdir(), "arena-rules-"));
try {
  const rows = nodes
    .map((row) => "&[" + Array.from(row).join(",") + "]")
    .join(",\n");
  writeFileSync(
    join(tmp, "table.rs"),
    "const PLAYERS:usize=" +
      game.players +
      ";\nstatic ROWS:&[&[u8]]=&[" +
      rows +
      "];\n",
  );
  const target = join(tmp, "target");
  const run = spawnSync(
    "cargo",
    ["build", "--locked", "--release", "--target", "wasm32-wasip2"],
    {
      cwd: runtime,
      stdio: "inherit",
      env: {
        ...process.env,
        CARGO_TARGET_DIR: target,
        ARENA_TABLE: join(tmp, "table.rs"),
      },
    },
  );
  if (run.error) throw run.error;
  assert.equal(run.status, 0);
  const file = join(target, "wasm32-wasip2/release/arena_table.wasm");
  assert(
    statSync(file).size <= 8 * 1024 * 1024,
    "Component exceeds Arena size limit",
  );
  copyFileSync(file, output);
  console.log("Built", nodes.length, "states in", output);
} finally {
  rmSync(tmp, { recursive: true, force: true });
}

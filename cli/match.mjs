import { createHash, createHmac, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { createReadStream } from "node:fs";
import {
  cp,
  mkdir,
  readdir,
  readFile,
  realpath,
  stat,
  writeFile,
} from "node:fs/promises";
import {
  basename,
  dirname,
  extname,
  join,
  relative,
  resolve,
  sep,
} from "node:path";
import { spawn, execFileSync } from "node:child_process";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { encode, decode } from "../sdk/browser/msgpack.js";
const service = fileURLToPath(new URL("../", import.meta.url));
function matchControl(path) {
  return path.startsWith("/internal/matches/") || path === "/internal/stats";
}
const types = {
  ".html": "text/html",
  ".css": "text/css",
  ".js": "application/javascript",
  ".mjs": "application/javascript",
  ".wasm": "application/wasm",
  ".json": "application/json",
  ".glb": "model/gltf-binary",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".svg": "image/svg+xml",
  ".ogg": "audio/ogg",
  ".mp3": "audio/mpeg",
  ".woff2": "font/woff2",
};
function run(command, args, options = {}) {
  return new Promise((resolve, reject) => {
    const proc = spawn(command, args, { stdio: "inherit", ...options });
    proc.on("error", reject);
    proc.on("exit", (code, signal) =>
      code === 0
        ? resolve()
        : reject(new Error(command + " exited " + (signal ?? code))),
    );
  });
}
async function build(dir) {
  const env = {
    ...process.env,
    CARGO_TARGET_DIR: join(dir, "target"),
    RUSTC: execFileSync("rustup", ["which", "--toolchain", "stable", "rustc"], {
      encoding: "utf8",
    }).trim(),
  };
  for (const key of Object.keys(env))
    if (
      /^(MAURI_(ADMIN|CLUB|TICKET|PUBLISH|MATCH_RESULT|FORWARD|PLATFORM_READ)|S3_|AWS_|GITHUB_TOKEN|GH_TOKEN|SSH_AUTH_SOCK)/.test(
        key,
      )
    )
      delete env[key];
  await run(
    "rustup",
    [
      "run",
      "stable",
      "cargo",
      "build",
      "--target",
      "wasm32-wasip2",
      "--release",
      "--locked",
    ],
    { cwd: dir, env },
  );
}
async function contained(root, path) {
  const actual = await realpath(resolve(root, path));
  if (!actual.startsWith(root + sep))
    throw Error("file outside project: " + path);
  return actual;
}
async function filesIn(root) {
  const result = [];
  for (const e of await readdir(root, { withFileTypes: true })) {
    if (e.name.startsWith(".") || ["node_modules", "target"].includes(e.name))
      throw Error("private file in client directory: " + e.name);
    const f = join(root, e.name);
    if (e.isDirectory()) result.push(...(await filesIn(f)));
    else if (e.isFile() && Object.hasOwn(types, extname(e.name)))
      result.push(f);
    else throw Error("unsupported client file: " + e.name);
  }
  return result.sort();
}
export async function pack(dir) {
  dir = await realpath(dir);
  const { slug, multiplayer: m } = JSON.parse(
    await readFile(join(dir, "game.json")),
  );
  if (!m || !/^[a-z0-9-]{1,64}$/.test(slug))
    throw Error("expected multiplayer game.json");
  const paths = new Map(),
    files = {},
    maps = {};
  async function add(path, file, visibility, contentType) {
    if (
      Object.hasOwn(files, path) ||
      !path
        .split("/")
        .every((p) => /^[a-zA-Z0-9_.-]+$/.test(p) && p !== "." && p !== "..")
    )
      throw Error("invalid or duplicate path: " + path);
    const info = await stat(file);
    if (!info.isFile() || info.size > 64 * 1024 ** 2)
      throw Error("invalid file size: " + file);
    const h = createHash("sha256");
    for await (const chunk of createReadStream(file)) h.update(chunk);
    const digest = h.digest("hex");
    files[path] = { digest, size: info.size, visibility, contentType };
    paths.set(digest, file);
  }
  const root = await contained(dir, m.clientDir);
  for (const file of await filesIn(root))
    await add(
      relative(root, file).split(sep).join("/"),
      file,
      "public",
      types[extname(file)] ?? "application/octet-stream",
    );
  await add(
    "_rules/component.wasm",
    await contained(dir, m.component),
    "private",
    "application/wasm",
  );
  for (const [id, path] of Object.entries(m.maps ?? {})) {
    if (!/^[a-z0-9-]{1,64}$/.test(id)) throw Error("invalid map id");
    maps[id] = "_maps/" + id + ".json";
    await add(
      maps[id],
      await contained(dir, path),
      "private",
      "application/json",
    );
  }
  if (m.wireSchema) gameProto(m.wireSchema);
  const manifest = {
    gameId: slug,
    contract: "mauri:match-rules@1.0.0",
    gameProtocol: m.gameProtocol,
    wireSchema: m.wireSchema,
    inputDelivery: m.inputDelivery,
    rulesVersion: m.rulesVersion,
    ...(m.minSeats === undefined ? {} : { minSeats: m.minSeats }),
    ...(m.maxSeats === undefined ? {} : { maxSeats: m.maxSeats }),
    recovery: m.recovery,
    saving: m.saving,
    checkpointSchema: m.checkpointSchema ?? null,
    tickHz: m.tickHz,
    snapshotHz: m.snapshotHz,
    component: "_rules/component.wasm",
    entry: m.entry,
    defaultMap: m.defaultMap ?? null,
    maps,
    files,
  };
  return { manifest, paths };
}
function connection(env = process.env) {
  const url = new URL(env.MAURI_MATCH_URL || "http://127.0.0.1:18841");
  if (
    !["https:", "http:"].includes(url.protocol) ||
    (url.protocol === "http:" &&
      !["127.0.0.1", "localhost", "[::1]"].includes(url.hostname))
  )
    throw Error("use HTTPS or a loopback tunnel for publishing");
  if (!env.MAURI_ADMIN_TOKEN) throw Error("MAURI_ADMIN_TOKEN is required");
  return async (path, method = "GET", payload) => {
    const stream = payload?.pipe;
    const pack = matchControl(path) && payload && !stream;
    const response = await fetch(new URL(path, url), {
      method,
      headers: {
        "X-Admin-Token": env.MAURI_ADMIN_TOKEN,
        ...(payload && !stream
          ? {
              "Content-Type": pack
                ? "application/msgpack"
                : "application/json",
            }
          : {}),
      },
      body: stream
        ? payload
        : payload
          ? pack
            ? encode(payload)
            : JSON.stringify(payload)
          : undefined,
      ...(stream ? { duplex: "half" } : {}),
      redirect: "error",
    });
    if (method === "HEAD" && response.status === 404) return false;
    const buf = new Uint8Array(await response.arrayBuffer());
    if (!response.ok) {
      let detail = "";
      if (buf.length) {
        try {
          detail = matchControl(path)
            ? JSON.stringify(decode(buf))
            : new TextDecoder().decode(buf);
        } catch {
          detail = `binary ${buf.length}B`;
        }
      }
      throw Error(
        method + " " + path + " " + response.status + " " + detail.slice(0, 600),
      );
    }
    if (method === "HEAD" || response.status === 201 || response.status === 204)
      return true;
    if (matchControl(path)) {
      if (!buf.length) return undefined;
      return decode(buf);
    }
    return JSON.parse(new TextDecoder().decode(buf));
  };
}
export async function publish(dir, request) {
  const { manifest, paths } = await pack(dir);
  for (const [digest, file] of paths) {
    const path = "/internal/blobs/" + digest;
    if (!(await request(path, "HEAD")))
      await request(path, "PUT", createReadStream(file));
  }
  return request("/internal/releases", "POST", manifest);
}
async function create(dir) {
  const slug = basename(dir);
  if (!/^[a-z0-9-]{1,64}$/.test(slug)) throw Error("invalid game slug");
  await mkdir(dirname(dir), { recursive: true });
  await mkdir(dir);
  const example = join(service, "examples/tutorial-map");
  await cp(example, dir, {
    recursive: true,
    filter: (src) => !["target", ".dg", ".git"].includes(basename(src)),
  });
  await cp(join(service, "sdk/rust"), join(dir, "sdk/rust"), {
    recursive: true,
    filter: (src) => basename(src) !== "target",
  });
  await cp(join(service, "wit"), join(dir, "wit"), { recursive: true });
  const manifest = JSON.parse(await readFile(join(dir, "game.json")));
  manifest.slug = slug;
  manifest.title = slug;
  await writeFile(
    join(dir, "game.json"),
    JSON.stringify(manifest, null, 2) + "\n",
  );
  for (const [f, from, to] of [
    ["Cargo.toml", "../../sdk/rust", "sdk/rust"],
    ["src/lib.rs", "../../wit", "wit"],
  ]) {
    const file = join(dir, f);
    await writeFile(file, (await readFile(file, "utf8")).replaceAll(from, to));
  }
  console.log(dir);
}
async function localEnv() {
  await run("sh", [join(service, "scripts/local.sh")]);
  const text = await readFile(join(service, ".local/runtime.env"), "utf8");
  return {
    ...process.env,
    ...Object.fromEntries(
      text
        .trim()
        .split("\n")
        .map((line) => {
          const i = line.indexOf("=");
          return [line.slice(0, i), line.slice(i + 1)];
        }),
    ),
  };
}
function ticket(secret, claims) {
  const b = Buffer.from(encode(claims)).toString("base64url");
  return b + "." + createHmac("sha256", secret).update(b).digest("base64url");
}
async function dev(dir) {
  const env = await localEnv();
  await build(dir);
  const req = connection(env);
  const release = await publish(dir, req);
  await req(
    "/internal/games/" + release.gameId + "/activate/" + release.release,
    "POST",
  );
  const id = randomUUID();
  const launch = await req("/internal/matches/" + id, "POST", {
    gameId: release.gameId,
    seats: 2,
  });
  const gameOrigin = new URL(env.MAURI_MATCH_URL).origin;
  const server = createServer((req, res) => {
    // Loopback-only preview. Match credentials are supplied by a same-origin POST.
    const origin = "http://127.0.0.1:" + server.address().port;
    if (req.headers.host !== new URL(origin).host) {
      res.writeHead(403).end();
      return;
    }
    const u = new URL(req.url, origin);
    const seat = Number(u.searchParams.get("seat"));
    if (![0, 1].includes(seat)) {
      res.writeHead(400).end();
      return;
    }
    if (
      u.pathname === "/context" &&
      req.method === "POST" &&
      req.headers.origin === origin
    ) {
      res
        .writeHead(200, {
          "Content-Type": "application/json",
          "Cache-Control": "no-store",
        })
        .end(
          JSON.stringify({
            type: "dg:context",
            version: 1,
            matchId: id,
            gameId: release.gameId,
            release: release.release,
            role: seat,
            ticket: ticket(env.MAURI_TICKET_SECRET, {
              aud: "match",
              matchId: id,
              role: seat,
              exp: Math.floor(Date.now() / 1000) + 120,
              release: release.release,
              gameId: release.gameId,
            }),
          }),
        );
      return;
    }
    if (u.pathname !== "/" || req.method !== "GET") {
      res.writeHead(404).end();
      return;
    }
    const url = new URL(launch.clientPath, gameOrigin);
    url.searchParams.set("host", origin);
    res
      .writeHead(200, {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-store",
      })
      .end(
        '<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><style>body{margin:0}iframe{position:fixed;inset:0;width:100%;height:100%;border:0}</style><iframe id="game"></iframe><script>const f=document.querySelector("iframe"),o=' +
          JSON.stringify(gameOrigin) +
          ';onmessage=async e=>{if(e.origin!==o||e.source!==f.contentWindow)return;if(e.data.type==="dg:ready"){const r=await fetch("/context?seat=' +
          seat +
          '",{method:"POST"});f.contentWindow.postMessage(await r.json(),o)}if(e.data.type==="dg:return")f.replaceWith("Матч закрыт")};f.src=' +
          JSON.stringify(url.href) +
          ";</script>",
      );
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  for (let seat = 0; seat < 2; seat++)
    console.log(
      "Игрок " +
        (seat + 1) +
        "  http://127.0.0.1:" +
        server.address().port +
        "/?seat=" +
        seat,
    );
}
// Wrapper records distinguish an absent field from an empty list or explicit null.
export function gameProto(schema) {
  if (!schema?.Input || !schema.View || !schema.Result)
    throw Error("wireSchema requires Input, View and Result");
  const wrappers = new Map();
  const messages = [];
  function name(value) {
    if (!/^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(value))
      throw Error("Invalid protobuf identifier " + value);
    return value;
  }
  function type(t) {
    if (wrappers.has(t)) return wrappers.get(t);
    const list = t.endsWith("[]");
    if (!list && !t.endsWith("?")) {
      if (!Object.hasOwn(schema,t) && !["uint32","uint64","sint32","sint64","float","double","bool","string"].includes(t))
        throw Error("Unknown wire type " + t);
      return name(t);
    }
    const inner = type(t.slice(0,list ? -2 : -1));
    const wrapper = (list ? "ArenaList_" : "ArenaNullable_") + inner;
    if (Object.hasOwn(schema,wrapper)) throw Error("Reserved wrapper " + wrapper);
    wrappers.set(t,wrapper);
    messages.push("message " + wrapper + " { " + (list ? "repeated " : "optional ") + inner + (list ? " values" : " value") + " = 1; }");
    return wrapper;
  }
  for (const [record, fields] of Object.entries(schema)) {
    const used = new Set();
    const lines = Object.entries(fields).map(([key,[id,t]]) => {
      if (!Number.isInteger(id)||id<1||id>536870911||(id>=19000&&id<=19999)||used.has(id))
        throw Error("Invalid or duplicate field number in " + record);
      used.add(id);
      return "  optional " + type(t) + " " + name(key) + " = " + id + ";";
    });
    messages.push(["message "+name(record)+" {",...lines,"}"].join("\n"));
  }
  return ['syntax = "proto3";','package game;',...messages].join("\n\n")+"\n";
}

export async function match(args) {
  const [cmd, arg, release, ...extra] = args;
  if (!arg || extra.length)
    throw Error(
      "node cli/match.mjs new|dev|test|proto|publish <directory> / activate <game> <release> / rollback <game>",
    );
  if (cmd === "proto" && !release) {
    const config = JSON.parse(await readFile(join(resolve(arg),"game.json"),"utf8"));
    process.stdout.write(gameProto(config.multiplayer.wireSchema));
    return;
  }
  if (cmd === "new" && !release) return create(resolve(arg));
  if (cmd === "dev" && !release) return dev(resolve(arg));
  if (cmd === "test" && !release) {
    await build(resolve(arg));
    await run("rustup", ["run", "stable", "cargo", "test", "--locked"], {
      cwd: resolve(arg),
    });
    const env = await localEnv();
    const r = await publish(resolve(arg), connection(env)); // validates WIT, imports, maps and save/restore
    console.log(JSON.stringify(r));
    return;
  }
  if (cmd === "publish" && (!release || release === "--no-build")) {
    if (!release) await build(resolve(arg));
    console.log(JSON.stringify(await publish(resolve(arg), connection())));
    return;
  }
  if (!/^[a-z0-9-]{1,64}$/.test(arg)) throw Error("invalid slug");
  const req = connection();
  if (cmd === "activate" && /^[a-f0-9]{64}$/.test(release ?? ""))
    console.log(
      JSON.stringify(
        await req("/internal/games/" + arg + "/activate/" + release, "POST"),
      ),
    );
  else if (cmd === "rollback" && !release)
    console.log(
      JSON.stringify(await req("/internal/games/" + arg + "/rollback", "POST")),
    );
  else throw Error("invalid match command");
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) await match(process.argv.slice(2));

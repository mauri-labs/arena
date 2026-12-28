// Local operator rehearsal: run with "node tests/storage-switch.mjs" from the service root.
// Requires Rust stable, wasm32-wasip2, Node 24, AWS CLI and a local Docker context.
import assert from 'node:assert/strict';
import { createHash, createHmac, randomBytes, randomUUID } from 'node:crypto';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as pause } from 'node:timers/promises';
import { WireCodec, PROTOBUF } from '../sdk/browser/match-v1.js';
import { encode, decode } from '../sdk/browser/msgpack.js';

const prefix = 'mauri-switch-' + randomUUID().slice(0, 8);
const dir = await mkdtemp(join(tmpdir(), prefix));
const bucket = 'mauri-switch-fixture',
  user = 'mauri-switch-fixture',
  secret = randomBytes(24).toString('hex');
const admin = randomBytes(32).toString('hex'),
  ticketKey = randomBytes(32).toString('hex');
const ctx = process.env.MAURI_LOCAL_DOCKER_CONTEXT || 'desktop-linux';
const children = [],
  containers = [],
  sockets = [];
function run(cmd, args, opts = {}) {
  return (
    execFileSync(cmd, args, {
      timeout: 30000,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
      ...opts,
    }) ?? ''
  ).trim();
}
function docker(...args) {
  return run('docker', ['--context', ctx, ...args]);
}
async function wait(predicate, ms = 15000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    const value = await predicate();
    if (value) return value;
    await pause(35);
  }
  throw new Error('Timed out waiting for fixture state');
}
function container(name, port, image, env, command) {
  const id = run(
    'docker',
    [
      '--context',
      ctx,
      'run',
      '--rm',
      '-d',
      '--name',
      prefix + '-' + name,
      '--memory',
      '384m',
      '-p',
      '127.0.0.1::' + port,
      ...Object.keys(env).flatMap((k) => ['--env', k]),
      image,
      ...command,
    ],
    { env: { ...process.env, ...env } },
  );
  containers.push(id);
  return (
    '127.0.0.1:' +
    docker('port', id, port + '/tcp')
      .split(':')
      .at(-1)
  );
}
async function port() {
  const s = createServer();
  s.listen(0, '127.0.0.1');
  await once(s, 'listening');
  const n = s.address().port;
  await new Promise((r) => s.close(r));
  return n;
}
function matchControl(path) {
  return path.startsWith('/internal/matches/') || path === '/internal/stats';
}
async function req(host, path, method = 'GET', body) {
  const binary = Buffer.isBuffer(body);
  const pack = matchControl(path) && body !== undefined && !binary;
  const response = await fetch(host + path, {
    method,
    headers: {
      'X-Admin-Token': admin,
      ...(body && !binary
        ? { 'Content-Type': pack ? 'application/msgpack' : 'application/json' }
        : {}),
    },
    body: binary ? body : body ? (pack ? encode(body) : JSON.stringify(body)) : undefined,
    signal: AbortSignal.timeout(20000),
  });
  assert.ok(response.ok, path + ' returned ' + response.status);
  return response;
}
async function action(host, path, body = {}) {
  const response = await req(host, path, 'POST', body);
  if (matchControl(path)) {
    assert.equal(response.headers.get('content-type'), 'application/msgpack');
    return decode(new Uint8Array(await response.arrayBuffer()));
  }
  return response.json();
}
function aws(endpoint, args) {
  return run('aws', ['--endpoint-url', endpoint, 's3api', ...args], {
    env: {
      ...process.env,
      AWS_ACCESS_KEY_ID: user,
      AWS_SECRET_ACCESS_KEY: secret,
      AWS_SESSION_TOKEN: '',
      AWS_DEFAULT_REGION: 'us-east-1',
      AWS_EC2_METADATA_DISABLED: 'true',
    },
    timeout: 12000,
  });
}
async function host(db, primary, secondary) {
  const addr = '127.0.0.1:' + (await port());
  const child = spawn('target/debug/mauri-match-service', [], {
    stdio: 'ignore',
    env: {
      ...process.env,
      BIND_ADDR: addr,
      DATABASE_URL: db,
      MAURI_ADMIN_TOKEN: admin,
      MAURI_TICKET_SECRET: ticketKey,
      MAURI_CLUB_URL: 'http://127.0.0.1:1',
      MAURI_MATCH_RESULT_URL: '',
      MAURI_MATCH_RESULT_TOKEN: '',
      MAURI_SECONDARY_CONFIG: secondary,
      S3_ENDPOINT: primary,
      S3_BUCKET: bucket,
      S3_REGION: 'us-east-1',
      S3_READ_KEY: user,
      S3_WRITE_KEY: user,
      S3_READ_SECRET: secret,
      S3_WRITE_SECRET: secret,
    },
  });
  children.push(child);
  await wait(async () => {
    assert.equal(child.exitCode, null, 'match service exited');
    return fetch('http://' + addr + '/readyz').then(
      (r) => r.ok,
      () => false,
    );
  });
  return 'http://' + addr;
}
const hash = (data) => createHash('sha256').update(data).digest('hex');
async function publish(host, version) {
  const wasm = await readFile(
    'examples/tele-pong/target/wasm32-wasip2/release/tele_pong.wasm',
  );
  const html = Buffer.from(
    '<title>storage migration version ' + version + '</title>',
  );
  const files = {};
  for (const [name, file, type, visibility] of [
    ['rules.wasm', wasm, 'application/wasm', 'private'],
    ['index.html', html, 'text/html', 'public'],
  ]) {
    const digest = hash(file);
    await req(host, '/internal/blobs/' + digest, 'PUT', file);
    files[name] = { digest, size: file.length, contentType: type, visibility };
  }
  const wireSchema = JSON.parse(
    await readFile('examples/tele-pong/game.json', 'utf8'),
  ).multiplayer.wireSchema;
  const { release } = await action(host, '/internal/releases', {
    gameId: 'tele-pong',
    contract: 'mauri:match-rules@1.0.0',
    gameProtocol: 1,
    wireSchema,
    rulesVersion: version,
    recovery: 'abort',
    checkpointSchema: null,
    tickHz: 60,
    snapshotHz: 20,
    component: 'rules.wasm',
    entry: 'index.html',
    defaultMap: null,
    maps: {},
    files,
  });
  await action(host, '/internal/games/tele-pong/activate/' + release);
  return { release, digest: hash(html), html: html.toString() };
}
function ticket(claims) {
  const encoded = Buffer.from(encode(claims)).toString('base64url');
  return (
    encoded +
    '.' +
    createHmac('sha256', ticketKey).update(encoded).digest('base64url')
  );
}
async function play(host, pkg) {
  const id = randomUUID(),
    launch = await action(host, '/internal/matches/' + id, {
      gameId: 'tele-pong',
      seats: 2,
    });
  assert.equal(launch.release, pkg.release);
  const players = await Promise.all(
    [0, 1].map(async (role) => {
      const messages = [];
      const codec = new WireCodec();
      const ws = new WebSocket(host.replace('http:', 'ws:') + '/ws/' + id, [
        PROTOBUF,
      ]);
      sockets.push(ws);
      ws.binaryType = 'arraybuffer';
      ws.addEventListener('message', (e) => messages.push(codec.decode(e.data)));
      await Promise.race([
        once(ws, 'open'),
        pause(8000, undefined, { ref: false }).then(() => {
          throw Error('websocket did not open');
        }),
      ]);
      assert.equal(ws.protocol, PROTOBUF);
      const send = (data) => ws.send(codec.encode(data));
      send({
        type: 'auth',
        protocol: 1,
        ticket: ticket({
          aud: 'match',
          matchId: id,
          role,
          gameId: 'tele-pong',
          release: pkg.release,
          exp: Math.floor(Date.now() / 1000) + 180,
        }),
      });
      return {
        send,
        state: (test) =>
          wait(() => messages.find((m) => m.type === 'state' && test(m))),
      };
    }),
  );
  await Promise.all(
    players.map((p) => p.state((m) => m.view.phase === 'live')),
  );
  return { id, players };
}
async function move(match, seq) {
  for (const [role, p] of match.players.entries())
    p.send({
      type: 'input',
      seq,
      payload: { type: 'move', y: 0.29 + role * 0.22 + seq * 0.01 },
    });
  return Promise.all(
    match.players.map((p) =>
      p.state((m) => m.ack === seq && m.view.phase === 'live'),
    ),
  );
}
try {
  assert.ok(
    docker(
      'context',
      'inspect',
      ctx,
      '--format',
      '{{.Endpoints.docker.Host}}',
    ).startsWith('unix://'),
    'test requires a local Docker daemon',
  );
  const buildEnv = {
    ...process.env,
    RUSTC: run('rustup', ['which', '--toolchain', 'stable', 'rustc']),
  };
  run(
    'rustup',
    [
      'run',
      'stable',
      'cargo',
      'build',
      '--locked',
      '--bin',
      'mauri-match-service',
      '--target-dir',
      'target',
    ],
    { timeout: 900000, stdio: 'inherit', env: buildEnv },
  );
  run(
    'rustup',
    [
      'run',
      'stable',
      'cargo',
      'build',
      '--locked',
      '--release',
      '--manifest-path',
      'examples/tele-pong/Cargo.toml',
      '--target',
      'wasm32-wasip2',
      '--target-dir',
      'examples/tele-pong/target',
    ],
    { timeout: 900000, stdio: 'inherit', env: buildEnv },
  );
  let minio = process.env.MAURI_LOCAL_MINIO_IMAGE;
  if (!minio) {
    const local = 'arena-minio-local:RELEASE.2025-09-07T16-13-09Z';
    try {
      docker('image', 'inspect', local, '--format', '{{.Id}}');
      minio = local;
    } catch {
      minio = 'quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z';
    }
  }
  const dbAddr = container(
    'db',
    5432,
    'postgres:17-alpine',
    {
      POSTGRES_USER: 'fixture',
      POSTGRES_PASSWORD: secret,
      POSTGRES_DB: 'matches',
    },
    [],
  );
  const [primary, secondary] = ['s3a', 's3b'].map(
    (n) =>
      'http://' +
      container(
        n,
        9000,
        minio,
        { MINIO_ROOT_USER: user, MINIO_ROOT_PASSWORD: secret },
        ['server', '/data'],
      ),
  );
  for (const ep of [primary, secondary]) {
    await wait(() =>
      fetch(ep + '/minio/health/live').then(
        (r) => r.ok,
        () => false,
      ),
    );
    aws(ep, ['create-bucket', '--bucket', bucket]);
  }
  await wait(() => {
    try {
      docker(
        'exec',
        containers[0],
        'pg_isready',
        '-U',
        'fixture',
        '-d',
        'matches',
      );
      return true;
    } catch {
      return false;
    }
  });
  const config = join(dir, 'secondary.json');
  await writeFile(
    config,
    JSON.stringify({
      endpoint: secondary,
      bucket,
      region: 'us-east-1',
      read_key: user,
      read_secret: secret,
      write_key: user,
      write_secret: secret,
    }),
    { mode: 0o600 },
  );
  const db = 'postgres://fixture:' + secret + '@' + dbAddr + '/matches';
  const a = await host(db, primary, config),
    b = await host(db, primary, config);
  const v1 = await publish(a, 1),
    existing = await play(a, v1);
  const before = await move(existing, 1);
  const forward = await action(b, '/internal/storage/switch/secondary');
  assert.equal(forward.verified, 2);
  assert.equal(
    await (await req(b, '/releases/' + v1.release + '/index.html')).text(),
    v1.html,
  );
  const after = await move(existing, 2);
  for (let i = 0; i < 2; i++) assert.ok(after[i].tick > before[i].tick);
  const v2 = await publish(a, 2); // writer on a observed the switch made through b
  assert.notEqual(v2.release, v1.release);
  const key = 'blobs/sha256/' + v2.digest;
  assert.throws(
    () => aws(primary, ['head-object', '--bucket', bucket, '--key', key]),
    (e) => e.stderr.toString().includes('404'),
  );
  assert.equal(
    JSON.parse(
      aws(secondary, ['head-object', '--bucket', bucket, '--key', key]),
    ).ContentLength,
    Buffer.byteLength(v2.html),
  );
  const newer = await play(b, v2);
  await move(newer, 1);
  const back = await action(a, '/internal/storage/switch/primary');
  assert.equal(back.verified, 3);
  const result = join(dir, 'download');
  aws(primary, ['get-object', '--bucket', bucket, '--key', key, result]);
  assert.equal(hash(await readFile(result)), v2.digest);
  assert.equal(
    await (await req(b, '/releases/' + v2.release + '/index.html')).text(),
    v2.html,
  );
  const post = await move(existing, 3);
  await move(newer, 2);
  assert.ok(post[0].tick > after[0].tick);
  assert.ok(children.every((c) => c.exitCode === null && !c.killed));
  console.log(
    'PASS two distinct MinIO endpoints, two hosts, two releases and live two-seat matches. Forward verified ' +
      forward.verified +
      ' blobs, rollback verified ' +
      back.verified +
      '; original match kept both connections and advanced ticks ' +
      before[0].tick +
      ' → ' +
      after[0].tick +
      ' → ' +
      post[0].tick +
      '.',
  );
} finally {
  for (const ws of sockets) ws.close();
  for (const child of children) child.kill('SIGTERM');
  for (const id of containers.reverse()) docker('stop', '-t', '2', id);
  await rm(dir, { recursive: true });
}

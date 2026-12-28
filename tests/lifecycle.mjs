import {WireCodec,PROTOBUF,JSON_PROTOCOL} from '../sdk/browser/match-v1.js';
import {encode,decode} from '../sdk/browser/msgpack.js';
import assert from 'node:assert/strict';
import { randomUUID, randomBytes, createHash, createHmac } from 'node:crypto';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, mkdir, readFile, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { createInterface } from 'node:readline';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as pause } from 'node:timers/promises';

const dsn = new URL(process.env.MAURI_MATCH_TEST_DATABASE_URL);
assert.ok(
  ['localhost', '127.0.0.1', '[::1]'].includes(dsn.hostname),
  'use an isolated local PostgreSQL database',
);
const temp = await mkdtemp(join(tmpdir(), 'mauri-match-qa-'));
const blobs = join(temp, 'blobs');
await mkdir(blobs);
const admin = randomBytes(32).toString('hex'),
  key = randomBytes(32).toString('hex'),
  resultKey = randomBytes(32).toString('hex');
const children = new Set(),
  sockets = new Set(),
  delivered = new Map(),
  attempted = new Set();
const rankedRosters = new Map(),
  platformAttempts = new Set(),
  platformDelivered = new Map();
let accept = false,
  acceptRanked = false;
const results = new EventTarget();
function packReply(status, value) {
  return [
    status,
    { 'Content-Type': 'application/msgpack' },
    Buffer.from(encode(value)),
  ];
}
const club = createServer(async (req, res) => {
  const [, , , matchId, action] = req.url.split('/');
  if (action === 'roster') {
    assert.equal(req.method, 'GET');
    assert.equal(req.headers.authorization, 'Bearer ' + resultKey);
    const roster = rankedRosters.get(matchId);
    const [status, headers, body] = packReply(
      roster ? 200 : 404,
      roster || { error: 'missing_roster' },
    );
    res.writeHead(status, headers).end(body);
    return;
  }
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const raw = Buffer.concat(chunks);
  assert.equal(req.headers['content-type'], 'application/msgpack');
  const msg = decode(new Uint8Array(raw));
  if (action === 'result') {
    assert.equal(req.headers.authorization, 'Bearer ' + resultKey);
    assert.equal(msg.matchId, matchId);
    platformAttempts.add(matchId);
    if (acceptRanked) platformDelivered.set(matchId, msg);
    results.dispatchEvent(new Event('change'));
    res.writeHead(acceptRanked ? 204 : 503).end();
    return;
  }
  assert.equal(req.headers.authorization, 'Bearer ' + key);
  assert.equal(req.url, '/internal/matches/' + msg.matchId + '/finish');
  attempted.add(msg.matchId);
  if (accept) {
    const prior = delivered.get(msg.matchId);
    if (prior) assert.deepEqual(prior, msg);
    delivered.set(msg.matchId, msg);
  }
  results.dispatchEvent(new Event('change'));
  res.writeHead(accept ? 204 : 503).end();
});
await new Promise((resolve) => club.listen(0, '127.0.0.1', resolve));
// Producers update local state before emitting. Register before inspecting it.
function changed(check, ms = 12000, source = results, event = 'change', condition = check) {
  const failure = Error('Timed out waiting for ' + String(condition).slice(0, 135));
  return new Promise((resolve, reject) => {
    function finish() {
      clearTimeout(timer);
      source.removeEventListener(event, inspect);
    }
    function inspect() {
      try {
        const value = check();
        if (value) { finish(); resolve(value); }
      } catch (error) { finish(); reject(error); }
    }
    const timer = setTimeout(() => {
      finish();
      reject(failure);
    }, ms);
    source.addEventListener(event, inspect);
    inspect();
  });
}
async function start() {
  const env = {...process.env};
  delete env.MAURI_PORT_FILE;
  const child = spawn(
    process.env.MAURI_FIXTURE_BINARY,
    ['--exact', 'serve_lifecycle_fixture', '--nocapture'],
    {
      stdio: ['ignore', 'pipe', 'inherit'],
      env: {
        ...env,
        MAURI_LIFECYCLE_FIXTURE: blobs,
        MAURI_LOBBY_ORIGIN: 'https://games.example.org',
        MAURI_LOBBY_GAMES: 'tutorial-map,tele-pong',
        MAURI_LOBBY_JSON_GAMES: 'tele-pong,tutorial-map',
        MAURI_LOBBY_BOTS: 'tele-pong',
        MAURI_LOBBY_SPECTATORS: 'tutorial-map',
        MAURI_ADMIN_TOKEN: admin,
        MAURI_TICKET_SECRET: key,
        MAURI_MATCH_RESULT_TOKEN: resultKey,
        MAURI_MATCH_RESULT_URL: 'http://127.0.0.1:' + club.address().port,
        MAURI_CLUB_URL: 'http://127.0.0.1:' + club.address().port,
      },
    },
  );
  children.add(child);
  const lines = createInterface({input: child.stdout});
  const port = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(Error('Timed out waiting for fixture')), 12000);
    lines.on('line', line => {
      const m = line.match(/fixture-ready ([1-9][0-9]{0,4})$/);
      if (m) { clearTimeout(timer); resolve(m[1]); }
    });
    lines.once('close', () => { clearTimeout(timer); reject(Error('Fixture stopped before binding')); });
    child.once('error', reject);
  });
  return { child, url: 'http://127.0.0.1:' + port };
}
async function stop(host) {
  if (host.child.exitCode !== null || host.child.signalCode !== null) return;
  const ended = once(host.child, 'exit');
  host.child.kill('SIGKILL');
  await ended;
  children.delete(host.child);
}
function matchControl(path) {
  return path.startsWith('/internal/matches/') || path === '/internal/stats';
}
async function readBody(res, path) {
  const buf = new Uint8Array(await res.arrayBuffer());
  if (!buf.length) return undefined;
  if (matchControl(path)) {
    assert.equal(res.headers.get('content-type'), 'application/msgpack');
    return decode(buf);
  }
  return JSON.parse(new TextDecoder().decode(buf));
}
async function api(host, path, body, expected = 200) {
  const pack = matchControl(path);
  const res = await fetch(host.url + path, {
    method: 'POST',
    headers: {
      'X-Admin-Token': admin,
      'Content-Type': pack ? 'application/msgpack' : 'application/json',
    },
    body: pack ? encode(body) : JSON.stringify(body),
  });
  const parsed = await readBody(res, path);
  const hint =
    parsed && typeof parsed === 'object'
      ? JSON.stringify(parsed).slice(0, 350)
      : String(res.status);
  assert.equal(res.status, expected, path + ' ' + hint);
  return parsed;
}
async function release(host, id, version) {
  const map = id !== 'tele-pong',
    source = map ? 'tutorial-map' : 'tele-pong',
    root = 'examples/' + source;
  const files = {};
  async function put(name, body, type, visibility) {
    const digest = createHash('sha256').update(body).digest('hex');
    const res = await fetch(host.url + '/internal/blobs/' + digest, {
      method: 'PUT',
      headers: { 'X-Admin-Token': admin },
      body,
    });
    assert.ok(res.ok, (await res.text()).slice(0, 200));
    files[name] = { digest, size: body.length, contentType: type, visibility };
  }
  const wasm = await readFile(
    root +
      '/target/wasm32-wasip2/release/' +
      source.replaceAll('-', '_') +
      '.wasm',
  );
  await put('rules.wasm', wasm, 'application/wasm', 'private');
  await put(
    'play.html',
    Buffer.from('<title>QA ' + version + '</title>'),
    'text/html',
    'public',
  );
  const maps = {};
  if (map) {
    for (const name of version === 1 ? ['harbor'] : ['harbor', 'garden']) {
      maps[name] = 'maps/' + name + '.json';
      await put(
        maps[name],
        await readFile(root + '/' + maps[name]),
        'application/json',
        'private',
      );
    }
  }
  const body = {
    gameId: id,
    contract: 'mauri:match-rules@1.0.0',
    gameProtocol: 1,
    wireSchema: version===1 ? JSON.parse(await readFile(root+"/game.json","utf8")).multiplayer.wireSchema : undefined,
    rulesVersion: version,
    recovery: map ? 'checkpoint' : 'abort',
    checkpointSchema: map ? 1 : null,
    component: 'rules.wasm',
    entry: 'play.html',
    tickHz: map && id !== 'live-map' ? 0 : 60,
    snapshotHz: map && id !== 'live-map' ? 0 : 20,
    defaultMap: map ? (version === 1 ? 'harbor' : 'garden') : null,
    maps,
    files,
  };
  const r = await api(host, '/internal/releases', body);
  await api(host, '/internal/games/' + id + '/activate/' + r.release, {});
  return r.release;
}
function ticket(id, gameId, release, role, extra = {}) {
  const payload = Buffer.from(
    encode({
      aud: 'match',
      matchId: id,
      gameId,
      release,
      role,
      exp: Math.floor(Date.now() / 1000) + 120,
      ...extra,
    }),
  ).toString('base64url');
  return (
    payload +
    '.' +
    createHmac('sha256', key).update(payload).digest('base64url')
  );
}
function legacyJsonTicket(id, gameId, release, role) {
  const payload = Buffer.from(
    JSON.stringify({
      aud: 'match',
      matchId: id,
      gameId,
      release,
      role,
      exp: Math.floor(Date.now() / 1000) + 120,
    }),
  ).toString('base64url');
  return (
    payload +
    '.' +
    createHmac('sha256', key).update(payload).digest('base64url')
  );
}
async function connect(host, id, t, protocol = 1, formats = [PROTOBUF]) {
  const ws = new WebSocket(host.url.replace('http:', 'ws:') + '/ws/' + id, formats),
    messages = [];
  sockets.add(ws);
  const closed = new Promise((resolve) =>
    ws.addEventListener('close', (e) => resolve(e.code)),
  );
  const codec=new WireCodec();
  ws.binaryType = 'arraybuffer';
  ws.addEventListener('message', (e) => messages.push(ws.protocol===PROTOBUF ? codec.decode(e.data) : JSON.parse(e.data)));
  await once(ws, 'open', {signal: AbortSignal.timeout(10000)});
  const send = (m) => ws.send(ws.protocol===PROTOBUF ? codec.encode(m) : JSON.stringify(m));
  send({ type: 'auth', ticket: t, protocol });
  async function next(test, ms) {
    return changed(() => {
      const i = messages.findIndex(test);
      return i >= 0 ? messages.splice(i, 1)[0] : false;
    }, ms, ws, 'message', test);
  }
  return {
    ws,
    send,
    next,
    closed,
    state: (test = () => true) => next((m) => m.type === 'state' && test(m)),
  };
}
async function rejectHandshake(host, id, formats) {
  const ws = new WebSocket(host.url.replace('http:', 'ws:') + '/ws/' + id, formats);
  sockets.add(ws);
  await Promise.race([once(ws, 'close'), once(ws, 'error')]);
  assert.notEqual(ws.readyState, WebSocket.OPEN);
}
async function lobbyLifecycle(host) {
  async function lobby(action, fields={}, status=200) {
    const response=await fetch(host.url+'/lobby',{method:'POST',headers:{'Content-Type':'application/msgpack'},body:encode({game:'tutorial-map',action,...fields})});
    assert.equal(response.headers.get('content-type'),'application/msgpack');
    assert.equal(response.headers.get('cache-control'),'no-store');
    const body=decode(new Uint8Array(await response.arrayBuffer()));
    assert.equal(response.status,status,body.error);
    return body;
  }
  // JSON closed by default; only MAURI_LOBBY_JSON_GAMES may use application/json.
  {
    const denied=await fetch(host.url+'/lobby',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({game:'not-listed',action:'create'})});
    assert.equal(denied.status,415);
    assert.equal((await denied.json()).error,'json_not_allowed');
    const allowed=await fetch(host.url+'/lobby',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({game:'tele-pong',action:'bot'})});
    assert.equal(allowed.status,200);
    assert.equal(allowed.headers.get('cache-control'),'no-store');
    assert.equal((await allowed.json()).status,'matched');
  }
  {
    const good=encode({game:'tutorial-map',action:'create'});
    const trailing=new Uint8Array(good.length+1);
    trailing.set(good);
    const response=await fetch(host.url+'/lobby',{method:'POST',headers:{'Content-Type':'application/msgpack'},body:trailing});
    assert.equal(response.status,400);
    assert.equal(response.headers.get('content-type'),'application/msgpack');
    assert.equal(decode(new Uint8Array(await response.arrayBuffer())).error,'invalid_body');
  }
  const seat=({code,member})=>({code,member});
  await lobby('create',{game:'disabled'},404);
  await lobby('bot',{},400);
  const bot=await lobby('bot',{game:'tele-pong'});
  assert.equal(bot.context.role,0);
  const waiting=await lobby('create');
  assert.equal(waiting.status,'waiting');
  await lobby('poll',{code:waiting.code,member:randomUUID()},404);
  const [q1,q2]=await Promise.all([lobby('quick'),lobby('quick')]);
  assert.equal(q1.code,q2.code);
  assert.notEqual(q1.code,waiting.code);
  const cancelled=await lobby('create');
  await lobby('cancel',seat(cancelled));
  await lobby('join',{code:cancelled.code},404);
  const b=await lobby('join',{code:waiting.code.toLowerCase()});
  await lobby('join',{code:waiting.code},409);
  const a=await lobby('poll',seat(waiting));
  const id=a.context.matchId;
  assert.equal(id,b.context.matchId);
  assert.equal(a.context.wsUrl,'wss://games.example.org/ws/'+id);
  assert.equal(a.context.role,0);assert.equal(b.context.role,1);
  // wireSchema release: protobuf-only; JSON-only offer is rejected before upgrade.
  await rejectHandshake(host,id,[JSON_PROTOCOL]);
  const left=await connect(host,id,a.context.ticket,1,[JSON_PROTOCOL,PROTOBUF]);
  assert.equal(left.ws.protocol,PROTOBUF);
  assert.equal((await left.next(m=>m.type==="schema")).release,a.context.release);
  const right=await connect(host,id,b.context.ticket,1,[PROTOBUF]);
  assert.equal(right.ws.protocol,PROTOBUF);
  await left.state(m=>m.view.online.every(Boolean));
  const spectator=await lobby('watch',{code:a.code});
  const viewer=await connect(host,id,spectator.context.ticket,1,[PROTOBUF]);
  assert.deepEqual((await viewer.state()).view,{turn:0,moves:0});
  left.send({type:'reaction',emoji:'👍'});
  assert.equal((await right.next(m=>m.type==='reaction')).seat,0);
  left.send({type:'input',seq:1,payload:{type:'passAfter'}});
  await viewer.state(m=>m.view.turn===1);
  await lobby('rematch',seat(a),409);
  left.send({type:'leave'});
  await Promise.all([left,right,viewer].map(peer=>peer.next(m=>m.type==='finished')));
  const replayA=await lobby('rematch',seat(a));
  const replayB=await lobby('rematch',seat(b));
  assert.equal(replayA.code,replayB.code);
  assert.notEqual(replayB.context.matchId,id);
  assert.equal((await lobby('poll',seat(replayA))).context.matchId,replayB.context.matchId);
  assert.ok(!attempted.has(id));
}
// Replay from just before taking the lock, including events emitted before
// we get here. Keep only two matching bits per PostgreSQL session.
async function lockNotice(container, since, holder, prefix) {
  const child = spawn('docker', ['logs', '--since='+since, '--follow', container],
    { stdio: ['ignore','pipe','pipe'] });
  children.add(child);
  const streams = [child.stdout,child.stderr].map(input=>createInterface({input}));
  const seen = new Map();
  let timeout;
  try {
    await new Promise((resolve,reject)=>{
      child.once('error',reject);
      child.once('exit',()=>reject(Error('lost lock event stream')));
      timeout = setTimeout(()=>reject(Error('timed out waiting for '+prefix)),6500);
      for (const stream of streams) stream.on('line', line=>{
        const pid = line.match(/\[(\d+)\]/)?.[1];
        if (!pid) return;
        const owners = line.match(/Process holding the lock:\s*([\d, ]+)/)?.[1];
        const statement = line.match(/STATEMENT:\s*(.*)/)?.[1];
        let bits = seen.get(pid) || 0;
        if (owners?.split(/,\s*/).map(x=>x.trim()).includes(holder)) bits |= 1;
        if (statement?.toLowerCase().startsWith(prefix)) bits |= 2;
        if (bits === 3) resolve();
        if (bits) seen.set(pid,bits);
        if (seen.size > 128) reject(Error('too many database sessions'));
      });
    });
  } finally {
    clearTimeout(timeout);
    for (const stream of streams) stream.close();
    if (child.exitCode === null && child.signalCode === null) child.kill();
    children.delete(child);
  }
}
// Use one private SQL transaction for the lock and the observer. PostgreSQL
// confirms that the game's specific statement is waiting before we test its WS.
async function withDatabaseLock(lock, exercise) {
  const since = new Date().toISOString();
  const pg = spawn('psql', ['-XqAtw', '-v', 'ON_ERROR_STOP=1'], {
    env: {
      ...process.env,
      PGHOST: dsn.searchParams.get('host')?.startsWith('/') ? dsn.searchParams.get('host') : dsn.hostname.replace(/^\[|\]$/g, ''),
      PGPORT: dsn.port || '5432',
      PGUSER: decodeURIComponent(dsn.username),
      PGPASSWORD: decodeURIComponent(dsn.password),
      PGDATABASE: decodeURIComponent(dsn.pathname.slice(1)),
    },
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const exit = once(pg, 'close');
  const reader = createInterface({ input: pg.stdout })[Symbol.asyncIterator]();
  async function query(sql) {
    pg.stdin.write(sql + ';\n\\echo end-of-query\n');
    const rows = [];
    for (;;) {
      const line = await reader.next();
      assert.ok(!line.done, 'test SQL connection closed');
      if (line.value === 'end-of-query') return rows;
      rows.push(line.value);
    }
  }
  try {
    await query("BEGIN; SET LOCAL lock_timeout = '4s'; SET LOCAL idle_in_transaction_session_timeout = '25s'; " + lock);
    const holderPid = (await query('SELECT pg_backend_pid()')).at(-1);
    assert.match(String(holderPid), /^[1-9][0-9]*$/);
    async function waitBlocked(prefix) {
      const container=process.env.ARENA_TEST_LOCK_CONTAINER;
      if (container) await lockNotice(container, since, holderPid, prefix);
      else await pause(2600);
      // pg_stat_activity can otherwise return the transaction's first snapshot.
      const rows = await query(`SELECT pg_stat_clear_snapshot();
        SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database()
          AND lower(query) LIKE '${prefix}%' AND ${holderPid} = ANY(pg_blocking_pids(pid)))`);
      assert.equal(rows.at(-1), 't');
    }
    await exercise(query, waitBlocked);
  } finally {
    if (pg.exitCode === null && !pg.stdin.destroyed) pg.stdin.end('ROLLBACK;\n\\q\n');
    assert.equal((await exit)[0], 0, 'test SQL session failed');
  }
}

const matchLock = (id) => `SELECT id FROM mauri_match.match_sessions WHERE id='${id}' FOR UPDATE`;
const renewPrefix = 'update mauri_match.match_sessions set lease_until=';
async function isolatedPair(host, game, releaseId) {
  const id = randomUUID();
  await api(host, '/internal/matches/' + id, { gameId: game, seats: 2 });
  const pair = await Promise.all([0, 1].map((seat) => connect(host, id, ticket(id, game, releaseId, seat))));
  await Promise.all(pair.map((peer) => peer.state((m) => m.view.phase === 'live')));
  return { id, pair };
}

async function pongDuringHousekeeping(host, releaseId) {
  const { id, pair: [left] } = await isolatedPair(host, 'tele-pong', releaseId);
  await withDatabaseLock(matchLock(id), async (_query, blocked) => {
    await blocked(renewPrefix);
    left.send({ type: 'input', seq: 1, payload: { type: 'move', y: 120 } });
    const fresh = await left.next(m => m.type === 'state' && m.processedAck === 1, 2500);
    await left.next(m => m.type === 'state' && m.processedAck === 1 && m.tick > fresh.tick && m.view.phase === 'live', 2500);
  });
  left.send({ type: 'leave' });
  await left.next((m) => m.type === 'finished' && m.reason === 'left');
}

async function checkpointAndExpiry(host, releaseId) {
  const { id, pair: [left, right] } = await isolatedPair(host, 'tutorial-map', releaseId);
  const row = `FROM mauri_match.match_sessions WHERE id='${id}'`;
  await withDatabaseLock(matchLock(id), async (query, blocked) => {
    left.send({ type: 'input', seq: 1, payload: { type: 'step', direction: 'north' } });
    await blocked('update mauri_match.match_sessions set tick=');
    // The first checkpoint still holds the write slot. Subsequent commands are
    // accepted in memory even though it is now the other player's turn.
    for (const seq of [2, 3]) {
      const payload = { type: 'step', direction: 'north' };
      left.send({ type: 'input', seq, payload });
      left.send({ type: 'input', seq: 99, payload });
      await left.next((m) => m.code === 'sequence_gap' && m.expectedSeq === seq + 1, 2500);
    }
    assert.deepEqual(await query('SELECT acknowledged[1] ' + row), ['0']);
    await assert.rejects(left.next((m) => m.type === 'state' && m.ack > 0, 200), /Timed out/);
  });
  const committed = await left.state((m) => m.ack === 3);
  assert.equal(committed.view.moves, 1);

  const pending = { type: 'input', seq: 1, payload: { type: 'step', direction: 'north' } };
  // A turn-based match cannot finish on score while its lease expires.
  // Keep the row locked past the actual DB deadline without killing the host.
  await withDatabaseLock(matchLock(id), async (query, blocked) => {
    assert.deepEqual(await query('SELECT acknowledged[1], checkpoint IS NOT NULL ' + row), ['3|t']);
    await blocked(renewPrefix);
    right.send(pending);
    const [ms] = await query('SELECT ceil(1000 * extract(epoch FROM lease_until - clock_timestamp()))::int ' + row);
    assert.ok(Number(ms) >= 0 && Number(ms) <= 15000, 'expected a live short lease');
    await pause(Number(ms) + 50);
    assert.deepEqual(await query('SELECT lease_until <= clock_timestamp() ' + row), ['t']);
    await Promise.all([left, right].map(peer =>
      changed(() => peer.ws.readyState === WebSocket.CLOSED, 2500, peer.ws, 'close')));
    assert.equal(await left.closed, 1013);
    assert.equal(await right.closed, 1013);
    assert.deepEqual(await query('SELECT acknowledged[2] ' + row), ['0']);
    await assert.rejects(right.next((m) => m.type === 'state' && m.ack === 1, 70), /Timed out/);
  });

  const resumed = await connect(host, id, ticket(id, 'tutorial-map', releaseId, 0));
  const peer = await connect(host, id, ticket(id, 'tutorial-map', releaseId, 1));
  const recovered = await resumed.state((m) => m.view.phase === 'live' && m.view.online.every(Boolean));
  assert.equal(recovered.ack, 3);
  assert.equal(recovered.view.moves, 1);
  assert.deepEqual(recovered.view.position, committed.view.position);
  const rightRestored = await peer.state((m) => m.view.phase === 'live' && m.view.online.every(Boolean));
  assert.equal(rightRestored.ack, 0);
  assert.equal(rightRestored.view.moves, 1);
  peer.send(pending);
  const replay = await peer.state((m) => m.ack === 1);
  assert.equal(replay.view.moves, 2);
  assert.deepEqual(replay.view.position, [4, 1]);
  await withDatabaseLock(matchLock(id), async (query, blocked) => {
    peer.send({ type: 'leave' });
    await blocked('update mauri_match.match_sessions set phase=');
    assert.deepEqual(await query('SELECT phase ' + row), ['running']);
    assert.deepEqual(await query(`SELECT count(*) FROM mauri_match.match_result_outbox WHERE match_id='${id}'`), ['0']);
    await assert.rejects(resumed.next((m) => m.type === 'finished', 200), /Timed out/);
  });
  await resumed.next((m) => m.type === 'finished' && m.reason === 'left');
}
// Failure injection is restricted to the disposable recovery.sh cluster.
// It never resets shared statistics or terminates connections on a caller's DSN.
async function lostLastLeave(host, releaseId) {
  const container = process.env.ARENA_TEST_LOCK_CONTAINER;
  if (!container) return;
  assert.match(container,/^[a-f0-9]{64}$/);
  assert.equal(dsn.pathname, '/matchqa');
  async function sql(command) {
    const child = spawn('docker',['exec','-i',container,'psql','-XqAtw','-v','ON_ERROR_STOP=1','-U','postgres','matchqa'],
      {stdio:['pipe','pipe','inherit']});
    const exit = once(child,'close');
    child.stdin.end(command+';\n');
    let rows = '';
    for await (const data of child.stdout) rows += data;
    assert.equal((await exit)[0],0,'isolated failure fixture');
    return rows.trim();
  }
  await sql('CREATE EXTENSION IF NOT EXISTS pg_stat_statements');
  const {id,pair} = await isolatedPair(host,'tutorial-map',releaseId);
  pair[0].send({type:'input',seq:1,payload:{type:'step',direction:'north'}});
  await pair[0].state(m=>m.ack===1);
  const reads = `SELECT coalesce(sum(calls),0) FROM pg_stat_statements
    WHERE query ILIKE ANY (ARRAY['SELECT seat FROM mauri_match.match_leaves%',
      'SELECT ARRAY(SELECT mauri_match.recoverable_matches%',
      'SELECT job, body, retry_ms FROM mauri_match.claim_result%'])`;
  const before = Number(await sql(reads));
  assert.ok(before >= 4,'missing subscription snapshots');
  await pause(2300); // measure over a full renewal, without sending any commands
  assert.equal(Number(await sql(reads)),before,'idle match made a state probe');
  console.log('PASS no idle seat, recovery or result probes across lease renewal');
  // Commit the last leave without a wakeup, then lose the subscription.
  // No client command or second change can rescue it.
  assert.equal(await sql(`BEGIN;
    ALTER TABLE mauri_match.match_leaves DISABLE TRIGGER arena_work_leave;
    INSERT INTO mauri_match.match_leaves(match_id,seat) VALUES ('${id}',0);
    ALTER TABLE mauri_match.match_leaves ENABLE TRIGGER arena_work_leave;
    COMMIT;
    SELECT pg_terminate_backend(pid,3000) FROM pg_stat_activity
      WHERE datname=current_database() AND application_name='arena-work-v1'`),'t');
  for(const peer of pair) {
    await changed(()=>peer.ws.readyState===WebSocket.CLOSED,3000,peer.ws,'close');
    assert.equal(await peer.closed,1013);
  }
  await changed(()=>attempted.has(id),24000);
  assert.equal(await sql(`SELECT terminal->>'reason' FROM mauri_match.match_sessions WHERE id='${id}'`),'left');
  console.log('PASS listener loss fences clients and recovers last unannounced leave');
}
try {
  const first = await start();
  const a = await release(first, 'tutorial-map', 1),
    pong = await release(first, 'tele-pong', 1);
  await lostLastLeave(first, a);
  await lobbyLifecycle(first);
  await pongDuringHousekeeping(first, pong);
  await checkpointAndExpiry(first, a);
  const id = randomUUID(),
    pongId = randomUUID(),
    rankedID = randomUUID(),
    createRoute = '/internal/matches/' + id;
  const mapArgs = { gameId: 'tutorial-map', seats: 2, mapId: 'harbor' };
  const pinned = await Promise.all(
    Array.from({ length: 5 }, () => api(first, createRoute, mapArgs)),
  );
  assert.ok(
    pinned.every(
      (p) =>
        p.release === a && p.clientPath === '/releases/' + a + '/play.html',
    ),
  );
  {
    const conflict = await api(first, createRoute, { ...mapArgs, mapId: 'garden' }, 409);
    assert.equal(conflict.error, 'match_id_conflict');
    const denied = await fetch(first.url + '/internal/matches/' + randomUUID(), {
      method: 'POST',
      headers: {
        'X-Admin-Token': admin,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ gameId: 'tutorial-map', seats: 2 }),
    });
    assert.equal(denied.status, 415);
    assert.equal(denied.headers.get('content-type'), 'application/msgpack');
    assert.equal(
      decode(new Uint8Array(await denied.arrayBuffer())).error,
      'unsupported_media_type',
    );
  }
  await api(first, '/internal/matches/' + pongId, {
    gameId: 'tele-pong',
    seats: 2,
  });
  const mapTicket = (role) => ticket(id, 'tutorial-map', a, role);
  const l = await connect(first, id, mapTicket(0)),
    r = await connect(first, id, mapTicket(1));
  const lstart = await l.state((m) => m.view.phase === 'live'),
    rstart = await r.state((m) => m.view.phase === 'live');
  assert.equal(lstart.view.map.title, 'Старый порт');
  assert.notDeepEqual(lstart.view.position, rstart.view.position);
  assert.notDeepEqual(lstart.view.visited, rstart.view.visited);
  const newer = await release(first, 'tutorial-map', 2);
  assert.notEqual(newer, a);
  assert.equal((await api(first, createRoute, mapArgs)).release, a);
  const nextID = randomUUID();
  const freshRoute = '/internal/matches/' + nextID;
  const defaultMap = { gameId: 'tutorial-map', seats: 2 };
  const garden = await api(first, freshRoute, defaultMap);
  assert.equal(garden.release, newer);
  assert.equal(garden.mapId, 'garden');
  // Only the explicitly listed schema-free fixture may negotiate JSON.
  await rejectHandshake(first, nextID, [PROTOBUF]);
  const gardener = await connect(first, nextID, ticket(nextID, 'tutorial-map', newer, 0),1,[PROTOBUF,JSON_PROTOCOL]);
  assert.equal(gardener.ws.protocol,JSON_PROTOCOL);
  assert.equal((await gardener.state()).view.map.title, 'Сад фонарей');
  await api(first, '/internal/games/tutorial-map/rollback', {});
  const rolledBack = await api(first, '/internal/matches/' + randomUUID(), defaultMap);
  assert.equal(rolledBack.release, a);
  assert.equal(rolledBack.mapId, 'harbor');
  assert.deepEqual(await api(first, freshRoute, defaultMap), garden);
  const rankRelease = await release(first, 'ranked-fixture', 1),
    rankPath = '/internal/matches/' + rankedID,
    rankBody = { gameId: 'ranked-fixture', seats: 2, ranked: true };
  const missingRoster = await api(first, rankPath, rankBody, 422);
  assert.equal(missingRoster.error, 'missing_trusted_roster');
  rankedRosters.set(rankedID, {
    gameId: 'ranked-fixture',
    release: a,
    seats: 2,
  });
  const rosterConflict = await api(first, rankPath, rankBody, 409);
  assert.equal(rosterConflict.error, 'roster_conflict');
  rankedRosters.set(rankedID, {
    gameId: 'ranked-fixture',
    release: rankRelease,
    seats: 2,
  });
  assert.equal((await api(first, rankPath, rankBody)).ranked, true);
  await api(first, rankPath + '/leave', { role: 1 }, 204);
  await changed(() => platformAttempts.has(rankedID));
  assert.equal(
    await (
      await connect(first, id, ticket(id, 'tutorial-map', newer, 0))
    ).closed,
    4403,
  );
  assert.equal(
    await (
      await connect(
        first,
        id,
        ticket(id, 'tutorial-map', a, 0, { aud: 'club' }),
      )
    ).closed,
    4401,
  );
  const expired = await connect(first, id, ticket(id, 'tutorial-map', a, 0, { exp: 1 }));
  assert.equal(await expired.closed, 4401);
  assert.equal(
    await (
      await connect(first, id, legacyJsonTicket(id, 'tutorial-map', a, 0))
    ).closed,
    4401,
  );
  const unknown = randomUUID();
  // Missing match rejects the upgrade itself for every offered subprotocol.
  await rejectHandshake(first, unknown, [PROTOBUF]);
  await rejectHandshake(first, unknown, [JSON_PROTOCOL]);
  await rejectHandshake(first, unknown, [PROTOBUF, JSON_PROTOCOL]);
  await rejectHandshake(first, id);
  await rejectHandshake(first, id, ['arena.json.v0']);
  await rejectHandshake(first, id, [JSON_PROTOCOL]);
  assert.equal(
    await (
      await connect(first, pongId, ticket(pongId, 'tele-pong', pong, 0), 2)
    ).closed,
    4400,
  );
  l.send({
    type: 'input',
    seq: 2,
    payload: { type: 'step', direction: 'north' },
  });
  assert.equal((await l.next((m) => m.code === 'sequence_gap')).expectedSeq, 1);
  const input = {
    type: 'input',
    seq: 1,
    payload: { type: 'step', direction: 'north' },
  };
  l.send(input);
  const accepted = await l.state((m) => m.ack === 1);
  assert.equal(accepted.view.moves, 1);
  assert.equal(accepted.view.map.title, 'Старый порт');
  assert.deepEqual(accepted.view.position, [0, 0]);
  l.send(input);
  assert.equal((await l.state((m) => m.ack === 1)).view.moves, 1);
  const p = await connect(
    first,
    pongId,
    ticket(pongId, 'tele-pong', pong, 0),
  );
  const q = await connect(
    first,
    pongId,
    ticket(pongId, 'tele-pong', pong, 1),
  );
  await q.state((m) => m.view.phase === 'live');
  p.send({ type: 'input', seq: 1, payload: { type: 'move', y: 20 } });
  await p.state((m) => m.processedAck === 1 && m.view.phase === 'live');
  const standby = await start();
  const conflict = await connect(standby, id, mapTicket(0));
  assert.equal(await conflict.closed, 1013);
  await stop(first);
  // The standby recovers without waiting for a client to request the crashed matches.
  await changed(() => attempted.has(pongId), 24000);
  const resume = await connect(standby, id, mapTicket(0)),
    peer = await connect(standby, id, mapTicket(1));
  const restored = await resume.state(
    (m) => m.view.phase === 'live' && m.view.online.every(Boolean),
  );
  assert.equal(restored.ack, 1);
  assert.equal(restored.view.moves, 1);
  assert.deepEqual(restored.view.position, [0, 0]);
  resume.send(input);
  assert.equal((await resume.state((m) => m.ack === 1)).view.moves, 1);
  const replaced = await connect(standby, id, mapTicket(1));
  assert.equal(await peer.closed, 4409);
  await replaced.state();
  const dead = await connect(
    standby,
    pongId,
    ticket(pongId, 'tele-pong', pong, 0),
  );
  const ended = await dead.next((m) => m.type === 'finished');
  assert.equal(ended.status, 'aborted');
  assert.equal(ended.reason, 'host_restart');
  assert.equal(ended.score, undefined);
  await api(standby, createRoute + '/leave', { role: 0 }, 204);
  const terminal = await resume.next((m) => m.type === 'finished');
  assert.equal(terminal.status, 'finished');
  assert.equal(terminal.reason, 'left');
  await changed(() => attempted.has(id));
  await stop(standby);
  accept = true;
  const third = await start();
  await changed(() => delivered.has(id) && delivered.has(pongId), 18000);
  assert.ok(!platformDelivered.has(rankedID));
  acceptRanked = true;
  await changed(() => platformDelivered.has(rankedID) && delivered.has(rankedID), 30000);
  assert.deepEqual([...platformAttempts], [rankedID]);
  assert.deepEqual(platformDelivered.get(rankedID), delivered.get(rankedID));
  const statsRes = await fetch(third.url + '/internal/stats', {
    headers: { 'X-Admin-Token': admin },
  });
  assert.equal(statsRes.headers.get('content-type'), 'application/msgpack');
  const stats = decode(new Uint8Array(await statsRes.arrayBuffer()));
  assert.ok(
    stats.residentBytes > 0 &&
      Number.isInteger(stats.activeSockets) &&
      Number.isInteger(stats.missedTicks),
  );
  assert.deepEqual(delivered.get(id), terminal);
  assert.deepEqual(delivered.get(pongId), ended);
  const final = await connect(third, id, mapTicket(0));
  const finalView = await final.state();
  assert.equal(finalView.view.moves, 1);
  assert.equal(finalView.ack, 1);
  // Run the recoverable map at arcade cadence. A blocked checkpoint must
  // neither stall live views nor advance the replay cursor prematurely.
  const liveRelease = await release(third, 'live-map', 1);
  const live = await isolatedPair(third, 'live-map', liveRelease);
  const player = live.pair[0];
  let tick;
  await withDatabaseLock(matchLock(live.id), async (_, blocked) => {
    player.send({ type: 'input', seq: 1, payload: { type: 'step', direction: 'north' } });
    await blocked('update mauri_match.match_sessions set tick=');
    const frame = await player.state(m => m.view.moves === 1);
    assert.equal(frame.ack, 0);
    assert.equal(frame.processedAck, 1);
    tick = frame.tick;
  });
  const durable = await player.state(m => m.ack === 1);
  assert.ok(durable.tick >= tick);
  assert.equal(durable.view.moves, 1);
  assert.deepEqual(await final.next((m) => m.type === 'finished'), terminal);
  console.log(
    'PASS progress during blocked database operations, expiry, durable checkpoint acknowledgements, pinned releases, private views, input sequence, two owners, crash abort/restore, seat replacement and durable result delivery',
  );
} finally {
  for (const socket of sockets) socket.close();
  for (const child of children) {
    if (child.exitCode === null && child.signalCode === null)
      child.kill('SIGKILL');
  }
  club.closeAllConnections();
  club.close();
  await rm(temp, { recursive: true, force: true });
}

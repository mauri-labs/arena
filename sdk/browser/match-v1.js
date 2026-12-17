/** Browser / WKWebView SDK for a pinned multiplayer release. */
export function connectMatch({
  encoding = "auto",
  context: initial,
  refreshContext,
  onContext,
  onReaction,
  onInputSent,
  onAck,
  onSavedAck,
  onSignal,
  onState,
  onFinished,
  onStatus = () => {},
  inputDelivery,
}) {
  const query = new URLSearchParams(initial ? "" : location.search);
  const origin = query.get("host");
  const native =
    query.get("native") === "1" &&
    parent === window &&
    window.webkit?.messageHandlers?.mauriGames;
  const embedded =
    !initial &&
    parent !== window &&
    origin &&
    /^https?:$/.test(new URL(origin).protocol);
  const wantLatest = inputDelivery === "latest";
  let context = initial,
    socket,
    timer,
    attempt = 0,
    processed = 0,
    replaying = false,
    next = 1;
  let codec, connecting, retryDirectAt = 0;
  if (!["auto", "json", "protobuf"].includes(encoding)) throw TypeError("Invalid Arena encoding");
  const jsonOnly = encoding === "json";
  const protobufOnly = encoding === "protobuf";
  let synced = false,
    disposed = false,
    ended = false;
  const pending = new Map();
  // Absolute / latest-datagram cursor: independent from reliable seq space.
  let latestGen = 0,
    latestSeq = 0,
    latestAck = 0,
    latestFlight = false,
    latestHold = null,
    latestRetry,
    absolutePayload,
    absoluteReliableSeq;
  function bridge(type) {
    const message = { type, version: 1 };
    if (context) message.matchId = context.matchId;
    if (native) native.postMessage(message);
    else if (embedded) parent.postMessage(message, origin);
  }
  function later(fn) {
    clearTimeout(timer);
    timer = setTimeout(fn, Math.min(5000, 350 * 2 ** Math.min(attempt++, 4)));
  }
  function send(value) {
    if (socket?.readyState === WebSocket.OPEN)
      socket.send(
        socket.protocol === PROTOBUF
          ? codec.encode(value)
          : JSON.stringify(value),
      );
  }
  function detachLatest() {
    clearTimeout(latestRetry);
    latestRetry = undefined;
    latestFlight = false;
    latestHold = null;
    latestGen++;
  }
  function resetLatest() {
    detachLatest();
    latestSeq = 0;
    latestAck = 0;
    absolutePayload = undefined;
    absoluteReliableSeq = undefined;
  }
  function encodeLatest(seq, payload, ws) {
    const bytes = codec.encode({ type: "input", seq, payload });
    const limit = Math.min(1000, ws.maxDatagramSize || 1000);
    if (!bytes.length || bytes.length > limit) throw Error("Invalid latest input");
    return bytes;
  }
  function armLatestRetry(ws, gen) {
    clearTimeout(latestRetry);
    latestRetry = undefined;
    if (
      gen !== latestGen ||
      socket !== ws ||
      !ws.latest ||
      disposed ||
      ended ||
      !synced ||
      latestAck >= latestSeq ||
      !absolutePayload
    )
      return;
    latestRetry = setTimeout(() => {
      latestRetry = undefined;
      if (
        gen !== latestGen ||
        socket !== ws ||
        disposed ||
        ended ||
        !synced ||
        latestAck >= latestSeq
      )
        return;
      try {
        queueLatest(encodeLatest(latestSeq, absolutePayload, ws), ws, gen);
      } catch {
        /* drop oversized after schema/limit change */
      }
    }, 100);
  }
  function queueLatest(bytes, ws, gen) {
    if (gen !== latestGen || socket !== ws || !ws.latest || disposed || ended) return;
    latestHold = bytes;
    pumpLatest(ws, gen);
  }
  function pumpLatest(ws, gen) {
    if (latestFlight || !latestHold) return;
    if (gen !== latestGen || socket !== ws || !ws.latest || disposed || ended || !synced)
      return;
    if (ws.readyState !== WebSocket.OPEN) return;
    const bytes = latestHold;
    latestHold = null;
    latestFlight = true;
    Promise.resolve(ws.sendDatagram(bytes)).then(
      () => {
        if (gen !== latestGen) return;
        latestFlight = false;
        if (latestHold) pumpLatest(ws, gen);
        else armLatestRetry(ws, gen);
      },
      () => {
        if (gen !== latestGen) return;
        latestFlight = false;
        armLatestRetry(ws, gen);
      },
    );
  }
  function acceptLatestAck(data, ws, gen) {
    if (gen !== latestGen || socket !== ws || !synced || disposed || ended) return;
    const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
    if (bytes.length !== 4) return;
    const seq = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(0);
    // Ignore 0 / stale / duplicate / beyond sent — no reliable-seq conflation.
    if (!Number.isSafeInteger(seq) || seq < 1 || seq <= latestAck || seq > latestSeq) return;
    latestAck = seq;
    onAck?.(seq, "latest");
    if (latestAck >= latestSeq) {
      clearTimeout(latestRetry);
      latestRetry = undefined;
    }
  }
  function kickLatestOnSync(ws) {
    if (!wantLatest || absolutePayload === undefined) return;
    if (ws.latest) {
      const gen = latestGen;
      try {
        if (latestAck >= latestSeq) {
          if (latestSeq >= 0xffffffff) return;
          latestSeq += 1;
        } else if (latestSeq < 1) return;
        queueLatest(encodeLatest(latestSeq, absolutePayload, ws), ws, gen);
      } catch {
        /* ignore */
      }
      return;
    }
    // Unacked reliable absolute is already in pending for replay; avoid holes.
    if (absoluteReliableSeq !== undefined && absoluteReliableSeq > processed)
      return;
    if (next - processed > 32 || pending.size >= 512) return;
    const seq = next;
    try {
      send({ type: "input", seq, payload: absolutePayload });
    } catch {
      return;
    }
    next++;
    pending.set(seq, absolutePayload);
    absoluteReliableSeq = seq;
  }
  function finish(result, message) {
    if (ended) return;
    ended = true;
    pending.clear();
    resetLatest();
    onFinished?.(result, message);
  }
  function open() {
    if (!context || disposed || ended || socket || connecting) return;
    if (context.wtUrl && typeof WebTransport === "function" && Date.now() >= retryDirectAt) {
      const attempt = connecting = new AbortController();
      const target = context;
      const askLatest = wantLatest && !target.spectator && !jsonOnly;
      directMatch(target, encoding, attempt.signal, askLatest).then(ws => {
        connecting = undefined;
        if (disposed || ended || context !== target) {
          ws.close();
          return open();
        }
        attach(ws);
        ws.start();
      }, () => {
        connecting = undefined;
        retryDirectAt = Date.now() + 60000;
        open();
      });
      return;
    }
    const url = context.wsUrl
      ? new URL(context.wsUrl)
      : new URL("/ws/" + encodeURIComponent(context.matchId), location.href);
    if (url.protocol === "https:") url.protocol = "wss:";
    if (url.protocol === "http:") url.protocol = "ws:";
    const protocols = jsonOnly
      ? [JSON_PROTOCOL]
      : protobufOnly
        ? [PROTOBUF]
        : [PROTOBUF, JSON_PROTOCOL];
    const ws = new WebSocket(url, protocols);
    attach(ws);
  }
  function attach(ws) {
    codec = new ClientCodec();
    ws.binaryType = "arraybuffer";
    detachLatest();
    const gen = latestGen;
    socket = ws;
    synced = false;
    ws.onopen = () => {
      if (ws.protocol !== PROTOBUF && ws.protocol !== JSON_PROTOCOL ||
          protobufOnly && ws.protocol !== PROTOBUF || jsonOnly && ws.protocol !== JSON_PROTOCOL) {
        ws.close(4406, "Unexpected match codec");
        return;
      }
      send({ type: "auth", ticket: context.ticket, protocol: 1 });
    };
    if (ws.latest) {
      ws.ondatagram = (data) => acceptLatestAck(data, ws, gen);
    }
    ws.onmessage = (event) => {
      if (socket !== ws) return;
      let message;
      try {
        message =
          ws.protocol === PROTOBUF
            ? codec.decode(event.data)
            : JSON.parse(event.data);
      } catch {
        ws.close(4406, "Invalid match frame");
        return;
      }
      if (message.type === "schema") {
        if (
          message.matchId !== context.matchId ||
          (context.release && message.release !== context.release)
        ) {
          dispose();
          onStatus("Версия матча не совпадает");
        }
        return;
      }
      if (socket !== ws || message.matchId !== context.matchId) return;
      if (message.type === "signal") return onSignal?.(message);
      if (message.type === "reaction") return onReaction?.(message);
      if (message.type === "finished") {
        finish(message.result ?? message, message);
        return;
      }
      if (message.type !== "state" && message.type !== "ack") return;
      const applied = message.processedAck ?? message.ack;
      if (!Number.isSafeInteger(applied) || applied < 0) return;
      const saved = message.ack;
      if (saved !== undefined && (!Number.isSafeInteger(saved) || saved < 0 || saved > applied)) return;
      // A new owner can restore an older image. Retain applied inputs until
      // durable, but only resend the suffix missing from this owner.
      processed = applied;
      for (const seq of pending.keys())
        if (seq <= (saved ?? applied)) pending.delete(seq);
      if (!synced) {
        synced = true;
        attempt = 0;
        if (ws.latest) {
          // A restored absolute target supersedes even a pending WS replay.
          // Never transmit a reliable input into a datagram-only session.
          pending.clear();
          next = applied + 1;
          absoluteReliableSeq = undefined;
        }
        if (next > applied + 1 && !pending.has(applied + 1)) {
          // Another client held this seat. Never send a noncontiguous suffix.
          pending.clear();
          next = applied + 1;
          onStatus("Часть команд недоступна после восстановления");
        }
        next = Math.max(next, applied + 1);
        let cursor = applied + 1;
        const end = next;
        // Pace long recovery tails below the server's 100 frames/s limit.
        function replay() {
          if (socket !== ws || disposed || ended || ws.readyState !== WebSocket.OPEN) return;
          cursor = Math.max(cursor, processed + 1);
          const stop = Math.min(end, cursor + 16, processed + 33);
          while (cursor < stop) {
            send({ type: "input", seq: cursor, payload: pending.get(cursor) });
            cursor++;
          }
          replaying = cursor < end;
          if (replaying) setTimeout(replay, 200);
        }
        replay();
        kickLatestOnSync(ws);
      }
      if (!ws.latest) {
        onAck?.(applied);
        if (saved !== undefined) onSavedAck?.(saved);
      }
      if (message.type === "state") {
        const view = message.view ?? message;
        onState?.(view, message);
        if (view.phase === "finished" && !message.view) finish(view);
      }
    };
    ws.onclose = (event) => {
      if (socket !== ws) return;
      socket = undefined;
      synced = false;
      detachLatest();
      if (disposed || ended) return;
      if (ws.direct && event.code === 1006) retryDirectAt = Date.now() + 60000;
      if (event.code === 4409 || event.code === 4403) {
        onStatus("Место недоступно");
        return;
      }
      onStatus("Восстанавливаем соединение");
      if (event.code !== 4401 && !(ws.direct && refreshContext)) later(open);
      else if (refreshContext) later(renew);
      else if (!initial) later(() => bridge("dg:ready"));
      else onStatus("Match access expired");
    };
  }
  async function renew() {
    if (disposed || ended) return;
    try {
      const next = await refreshContext();
      if (
        next?.matchId !== context.matchId ||
        next.role !== context.role ||
        !next.ticket
      )
        throw Error("Invalid refreshed seat");
      context = next;
      open();
    } catch {
      if (!disposed && !ended) later(renew);
    }
  }
  function deliver(message) {
    if (
      disposed ||
      message?.type !== "dg:context" ||
      message.version !== 1 ||
      !message.ticket ||
      !message.matchId ||
      (context && context.matchId !== message.matchId)
    )
      return;
    context = message;
    onContext?.(context);
    open();
  }
  function receive(event) {
    if (embedded && event.source === parent && event.origin === origin)
      deliver(event.data);
  }
  if (!initial) addEventListener("message", receive);
  if (native) window.MauriGamesHost = { deliver };
  const handshake = initial
    ? null
    : setInterval(() => {
        if (!context) bridge("dg:ready");
      }, 1000);
  queueMicrotask(
    initial
      ? () => {
          if (!disposed) {
            onContext?.(initial);
            open();
          }
        }
      : () => bridge("dg:ready"),
  );
  function dispose() {
    disposed = true;
    connecting?.abort();
    clearTimeout(timer);
    clearInterval(handshake);
    resetLatest();
    if (!initial) removeEventListener("message", receive);
    globalThis.removeEventListener?.("pagehide", dispose);
    if (native && window.MauriGamesHost?.deliver === deliver)
      delete window.MauriGamesHost;
    socket?.close();
  }
  globalThis.addEventListener?.("pagehide", dispose, { once: true });
  return {
    signal(signal, teamOnly = false) {
      if (!synced || disposed || ended || context.spectator) return false;
      send({ type: "signal", signal, teamOnly });
      return true;
    },
    react(emoji, teamOnly = false) {
      if (!synced || disposed || ended || context.spectator) return false;
      send({ type: "reaction", emoji, teamOnly });
      return true;
    },
    sendInput(payload) {
      if (context?.spectator) return false;
      if (!synced || disposed || ended) return false;
      if (socket?.latest) {
        if (latestSeq >= 0xffffffff) return false;
        const seq = latestSeq + 1;
        let bytes;
        try {
          bytes = encodeLatest(seq, payload, socket);
        } catch {
          return false;
        }
        latestSeq = seq;
        absolutePayload = payload;
        queueLatest(bytes, socket, latestGen);
        onInputSent?.(seq, "latest");
        return true;
      }
      if (replaying || next - processed > 32 || pending.size >= 512) return false;
      const seq = next;
      try {
        send({ type: "input", seq, payload });
      } catch {
        return false;
      }
      next++;
      pending.set(seq, payload);
      if (wantLatest) {
        absolutePayload = payload;
        absoluteReliableSeq = seq;
      }
      onInputSent?.(seq);
      return true;
    },
    leave() {
      if (!ended) send({ type: "leave" });
      dispose();
    },
    returnToClub() {
      if (!ended) send({ type: "leave" });
      bridge("dg:return");
      dispose();
    },
    dispose,
  };
}

// Standalone browser codec for sdk/wire/arena.proto. Keep this module self-contained
// so games can vendor the same file served by Arena without a bundler.
export const PROTOBUF = "arena.protobuf.v1",
  JSON_PROTOCOL = "arena.json.v1";
const kinds = [
  "",
  "auth",
  "input",
  "leave",
  "state",
  "ack",
  "finished",
  "error",
  "signal",
  "reaction",
  "schema",
];
const utf8 = new TextEncoder(),
  text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
function check(ok) {
  if (!ok) throw TypeError("Invalid Arena protobuf frame");
}
function compact(n) {
  return n >= BigInt(Number.MIN_SAFE_INTEGER) &&
    n <= BigInt(Number.MAX_SAFE_INTEGER)
    ? Number(n)
    : n;
}
function uint(out, n) {
  check(typeof n === "bigint" || Number.isSafeInteger(n));
  n = BigInt(n);
  check(n >= 0n && n <= 0xffffffffffffffffn);
  while (n >= 128n) {
    out.push(Number(n & 127n) | 128);
    n >>= 7n;
  }
  out.push(Number(n));
}
function field(out, id, wire, value) {
  uint(out, id * 8 + wire);
  if (wire === 0) return uint(out, value);
  if (wire === 2) uint(out, value.length);
  for (const b of value) out.push(b);
}
function* entries(bytes) {
  let at = 0;
  function read() {
    let n = 0n;
    for (let shift = 0n; shift < 70n; shift += 7n) {
      check(at < bytes.length);
      const b = bytes[at++];
      n |= BigInt(b & 127) << shift;
      if (b < 128) {
        check(n <= 0xffffffffffffffffn);
        return n;
      }
    }
    throw TypeError("Invalid varint");
  }
  while (at < bytes.length) {
    const tag = Number(read()),
      id = Math.floor(tag / 8),
      wire = tag % 8;
    check(id > 0 && id < 536870912);
    if (wire === 0) {
      yield [id, wire, read()];
      continue;
    }
    const size =
      wire === 1 ? 8 : wire === 5 ? 4 : wire === 2 ? Number(read()) : -1;
    check(size >= 0 && size <= bytes.length - at);
    const data = bytes.subarray(at, at + size);
    at += size;
    yield [id, wire, data];
  }
}
const envelope = {
  Frame: {
    type: [1, "uint32"],
    matchId: [2, "string"],
    ticket: [3, "string"],
    protocol: [4, "uint32"],
    seq: [5, "uint64"],
    payload: [6, "bytes"],
    tick: [7, "uint64"],
    ack: [8, "uint64"],
    view: [9, "bytes"],
    result: [10, "bytes"],
    status: [11, "string"],
    reason: [12, "string"],
    gameId: [13, "string"],
    release: [14, "string"],
    code: [16, "string"],
    expectedSeq: [17, "uint64"],
    seat: [18, "uint32"],
    teamOnly: [19, "bool"],
    signal: [20, "string"],
    emoji: [21, "string"],
    schema: [22, "Schema"],
    round: [23, "bytes"],
    nullResult: [24, "bool"],
    processedAck: [25, "uint64"],
  },
  Schema: { records: [1, "Record*"] },
  Record: { name: [1, "string"], fields: [2, "Field*"] },
  Field: { name: [1, "string"], number: [2, "uint32"], type: [3, "string"] },
};
function wire(t) {
  if (t === "double") return 1;
  if (t === "float") return 5;
  return /^(bool|[su]int(32|64)|uint(32|64))$/.test(t) ? 0 : 2;
}
function integer(t, x) {
  if (t === "bool") {
    check(typeof x === "boolean");
    return +x;
  }
  check(typeof x === "bigint" || Number.isSafeInteger(x));
  const n = BigInt(x),
    signed = t.startsWith("s");
  const bits = t.endsWith("32") ? 32 : 64;
  check((signed ? BigInt.asIntN(bits, n) : BigInt.asUintN(bits, n)) === n);
  return signed ? (n < 0n ? -2n * n - 1n : 2n * n) : n;
}
function pack(schema, t, v, d = 0) {
  check(d <= 24);
  const w = wire(t);
  if (w === 0) return integer(t, v);
  if (w === 1 || w === 5) {
    check(Number.isFinite(v));
    const b = new Uint8Array(w === 1 ? 8 : 4);
    const view = new DataView(b.buffer);
    if (w === 1) view.setFloat64(0, v, true);
    else {
      check(Number.isFinite(Math.fround(v)));
      view.setFloat32(0, v, true);
    }
    return b;
  }
  if (t === "string") {
    check(typeof v === "string");
    return utf8.encode(v);
  }
  if (t === "bytes") return v;
  const out = [];
  const add = (id, type, x) =>
    field(out, id, wire(type), pack(schema, type, x, d + 1));
  if (t.endsWith("?")) {
    if (v !== null) add(1, t.slice(0, -1), v);
  } else if (t.endsWith("[]")) {
    check(Array.isArray(v));
    const inner = t.slice(0, -2),
      w = wire(inner);
    if (w === 2) {
      for (const x of v) add(1, inner, x);
    } else if (v.length) {
      const packed = [];
      for (const x of v) {
        const b = pack(schema, inner, x, d + 1);
        if (w === 0) uint(packed, b);
        else packed.push(...b);
      }
      field(out, 1, 2, packed);
    }
  } else {
    check(Object.hasOwn(schema, t) && v !== null && typeof v === "object");
    for (const [key, x] of Object.entries(v)) {
      if (x === undefined) continue;
      check(Object.hasOwn(schema[t], key));
      const [id, type] = schema[t][key];
      if (type.endsWith("*")) {
        for (const y of x) add(id, type.slice(0, -1), y);
      } else add(id, type, x);
    }
  }
  return Uint8Array.from(out);
}
function* packedValues(b, w) {
  for (let i = 0; i < b.length;) {
    if (w === 0) {
      let n = 0n,
        shift = 0n;
      for (;;) {
        check(i < b.length && shift < 70n);
        const x = b[i++];
        n |= BigInt(x & 127) << shift;
        if (x < 128) break;
        shift += 7n;
      }
      check(n <= 0xffffffffffffffffn);
      yield n;
    } else {
      const size = w === 1 ? 8 : 4;
      check(i + size <= b.length);
      yield b.subarray(i, i + size);
      i += size;
    }
  }
}
function unpack(schema, t, w, b, d = 0) {
  check(d <= 24 && wire(t) === w);
  if (w === 0) {
    if (t === "bool") return b !== 0n;
    const n = t.startsWith("s") ? (b >> 1n) ^ -(b & 1n) : b;
    integer(t, n);
    return compact(n);
  }
  if (w === 1 || w === 5) {
    const view = new DataView(b.buffer, b.byteOffset, b.length);
    const n = w === 1 ? view.getFloat64(0, true) : view.getFloat32(0, true);
    check(Number.isFinite(n));
    return n;
  }
  if (t === "string") return text.decode(b);
  if (t === "bytes") return b;
  if (t.endsWith("?")) {
    let value = null;
    for (const [i, u, x] of entries(b))
      if (i === 1) value = unpack(schema, t.slice(0, -1), u, x, d + 1);
    return value;
  }
  if (t.endsWith("[]")) {
    const a = [],
      inner = t.slice(0, -2),
      iw = wire(inner);
    for (const [i, u, x] of entries(b)) {
      if (i !== 1) continue;
      if (u === 2 && iw !== 2) {
        for (const y of packedValues(x, iw))
          a.push(unpack(schema, inner, iw, y, d + 1));
      } else a.push(unpack(schema, inner, u, x, d + 1));
    }
    return a;
  }
  check(Object.hasOwn(schema, t));
  const out = Object.create(null),
    byId = new Map();
  for (const [name, [id, type]] of Object.entries(schema[t])) {
    byId.set(id, [name, type]);
    if (type.endsWith("*")) out[name] = [];
  }
  for (const [id, u, x] of entries(b)) {
    const spec = byId.get(id);
    if (!spec) continue;
    const [name, type] = spec;
    if (type.endsWith("*"))
      out[name].push(unpack(schema, type.slice(0, -1), u, x, d + 1));
    else out[name] = unpack(schema, type, u, x, d + 1);
  }
  return { ...out };
}
function encodeClientFields(codec, f) {
  check(codec.schema);
  if (f.matchId === codec.matchId) delete f.matchId;
  if (f.payload !== undefined)
    f.payload = pack(codec.schema, "Input", f.payload);
}
// Client outbound only (auth/input/leave/signal/reaction). Unexported so
// connectMatch can drop server encode branches from the client graph.
class ClientCodec {
  schema = null;
  matchId = undefined;
  round = undefined;
  encode(message) {
    const f = { ...message, type: kinds.indexOf(message.type) };
    check(f.type > 0);
    if (f.type !== 1) encodeClientFields(this, f);
    return pack(envelope, "Frame", f);
  }
  decode(input) {
    const f = unpack(envelope, "Frame", 2, new Uint8Array(input));
    f.type = kinds[f.type];
    check(f.type);
    if (f.type === "schema") {
      this.schema = Object.fromEntries(
        f.schema.records.map((r) => [
          r.name,
          Object.fromEntries(r.fields.map((x) => [x.name, [x.number, x.type]])),
        ]),
      );
      check(this.schema.Input && this.schema.View && this.schema.Result);
      this.matchId = f.matchId;
      this.round = undefined;
      f.wireSchema = this.schema;
      delete f.schema;
    } else if (f.type !== "auth") {
      check(this.schema);
      if (["state", "ack", "finished", "signal", "reaction"].includes(f.type))
        f.matchId ??= this.matchId;
      if (f.payload !== undefined)
        f.payload = unpack(this.schema, "Input", 2, f.payload);
      if (f.result !== undefined)
        f.result = unpack(this.schema, "Result", 2, f.result);
      if (f.nullResult) {
        f.result = null;
        delete f.nullResult;
      }
      if (f.round !== undefined) {
        this.round = unpack(this.schema, "Round", 2, f.round);
        delete f.round;
      }
      if (f.view !== undefined)
        f.view = { ...unpack(this.schema, "View", 2, f.view), ...this.round };
    }
    return f;
  }
}
export class WireCodec extends ClientCodec {
  encode(message) {
    const f = { ...message, type: kinds.indexOf(message.type) };
    check(f.type > 0);
    if (f.type === 10) {
      this.schema = f.wireSchema;
      this.matchId = f.matchId;
      this.round = undefined;
      f.schema = {
        records: Object.entries(this.schema).map(([name, record]) => ({
          name,
          fields: Object.entries(record).map(([name, [number, type]]) => ({
            name,
            number,
            type,
          })),
        })),
      };
      delete f.wireSchema;
    } else if (f.type !== 1) {
      encodeClientFields(this, f);
      if (f.result === null) {
        delete f.result;
        f.nullResult = true;
      } else if (f.result !== undefined)
        f.result = pack(this.schema, "Result", f.result);
      if (f.view !== undefined) {
        const view = { ...f.view };
        delete view.spectatorView;
        if (this.schema.Round) {
          const round = {};
          for (const key of Object.keys(this.schema.Round)) {
            if (Object.hasOwn(view, key)) {
              round[key] = view[key];
              delete view[key];
            }
          }
          const bytes = pack(this.schema, "Round", round);
          if (
            !this.round ||
            bytes.length !== this.round.length ||
            bytes.some((x, i) => x !== this.round[i])
          )
            f.round = bytes;
          this.round = bytes;
        }
        f.view = pack(this.schema, "View", view);
      }
    }
    return pack(envelope, "Frame", f);
  }
}

// A record length of zero is a heartbeat. The high bit marks a close code.
// Buffer only the current bounded payload, including across split QUIC reads.
export class MatchFrames {
  constructor(limit = 8 * 1024 * 1024) {
    this.limit = limit;
    this.header = new Uint8Array(4);
    this.offset = 0;
  }
  push(chunk) {
    const out = [];
    for (let cursor = 0; cursor < chunk.byteLength; ) {
      const target = this.body || this.header;
      const n = Math.min(target.length - this.offset, chunk.length - cursor);
      target.set(chunk.subarray(cursor, cursor + n), this.offset);
      cursor += n;
      this.offset += n;
      if (this.offset !== target.length) continue;
      this.offset = 0;
      if (this.body) {
        out.push({ data: this.body });
        this.body = undefined;
        continue;
      }
      const size = new DataView(this.header.buffer).getUint32(0);
      if (!size) out.push({ ping: true });
      else if (size >= 0x80000000 && size <= 0x8000ffff)
        out.push({ closeCode: size - 0x80000000 });
      else if (size > this.limit) throw Error("Invalid match frame length");
      else this.body = new Uint8Array(size);
    }
    return out;
  }
}

async function directMatch(context, encoding, signal, askLatest = false) {
  const json = encoding === "json";
  const strict = encoding === "protobuf";
  const url = new URL(context.wtUrl);
  if (url.protocol !== "https:" || url.username || url.password ||
      url.search || url.hash || url.pathname !== "/wt/" + context.matchId)
    throw Error("Invalid match endpoint");
  const options = {};
  if (context.wtPin) {
    if (!["127.0.0.1", "localhost", "[::1]"].includes(url.hostname))
      throw Error("Development pin requires loopback");
    const value = Uint8Array.from(atob(context.wtPin), c => c.charCodeAt(0));
    if (value.length !== 32) throw Error("Invalid certificate hash");
    options.serverCertificateHashes = [{ algorithm: "sha-256", value }];
  }
  const wt = new WebTransport(url.href, options);
  wt.closed.catch(() => {});
  let timer, abort, reader, writer, dgWriter, dgReader;
  const shutdown = () => { try { wt.close(); } catch {} };
  try {
    const deadline = new Promise((_, reject) => {
      abort = () => reject(Error("Match negotiation interrupted"));
      timer = setTimeout(abort, 1800);
      signal.addEventListener("abort", abort, { once: true });
    });
    async function negotiate() {
      await wt.ready;
      const stream = await wt.createBidirectionalStream();
      writer = stream.writable.getWriter();
      reader = stream.readable.getReader();
      const datagrams = wt.datagrams;
      const maxDg = datagrams?.maxDatagramSize >>> 0;
      const offerLatest =
        askLatest &&
        !json &&
        datagrams?.writable &&
        datagrams?.readable &&
        maxDg >= 1000;
      // Transport codes unchanged: 1 JSON, 2 Protobuf, 3 Protobuf + latest.
      const offered = json ? 1 : offerLatest ? 3 : 2;
      await writer.write(Uint8Array.of(offered));
      const { value, done } = await reader.read();
      if (done || value.length !== 1) throw Error("Unexpected match codec");
      const selected = value[0];
      if (selected === 3 && offered !== 3) throw Error("Unexpected match codec");
      const accepted =
        selected === 1
          ? json || !strict
          : !json && (selected === 2 || selected === 3);
      if (!accepted) throw Error("Unexpected match codec");
      if (selected === 3) {
        dgWriter = datagrams.writable.getWriter();
        dgReader = datagrams.readable.getReader();
      }
      return selected;
    }
    const selected = await Promise.race([negotiate(), deadline]);
    signal.throwIfAborted();
    const binary = selected === 2 || selected === 3;
    const latest = selected === 3;
    const frames = new MatchFrames();
    const decoder = new TextDecoder("utf-8", { fatal: true });
    let queued = 0;
    function releaseDatagrams() {
      try { dgWriter?.releaseLock(); } catch {}
      try { dgReader?.releaseLock(); } catch {}
      dgWriter = dgReader = undefined;
    }
    function finish(code) {
      if (socket.readyState !== 1) return;
      socket.readyState = 3;
      releaseDatagrams();
      shutdown();
      socket.onclose?.({ code });
    }
    function write(bytes) {
      if (queued + bytes.length > 1024 * 1024) {
        finish(1006);
        throw Error("Match send queue full");
      }
      queued += bytes.length;
      writer.write(bytes).then(() => { queued -= bytes.length; }, () => finish(1006));
    }
    async function pump() {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) return finish(1006);
        for (const record of frames.push(value)) {
          if (socket.readyState !== 1) return;
          if (record.closeCode !== undefined) return finish(record.closeCode);
          if (record.ping) write(new Uint8Array(4));
          else socket.onmessage?.({
            data: binary ? record.data.buffer : decoder.decode(record.data),
          });
        }
      }
    }
    async function pumpDatagrams() {
      for (;;) {
        const { value, done } = await dgReader.read();
        if (done) return finish(1006);
        if (socket.readyState === 1) socket.ondatagram?.(value);
      }
    }
    const socket = {
      direct: true,
      latest,
      maxDatagramSize: latest ? Math.min(1000, wt.datagrams.maxDatagramSize >>> 0) : 0,
      protocol: binary ? PROTOBUF : JSON_PROTOCOL,
      readyState: 1,
      start() {
        pump().catch(() => finish(1006));
        if (latest) pumpDatagrams().catch(() => finish(1006));
        wt.closed.catch(() => finish(1006));
        socket.onopen();
      },
      send(data) {
        const body = typeof data === "string" ? new TextEncoder().encode(data) : new Uint8Array(data);
        if (!body.length || body.length > 16384) throw Error("Invalid match input");
        const bytes = new Uint8Array(4 + body.length);
        new DataView(bytes.buffer).setUint32(0, body.length);
        bytes.set(body, 4);
        write(bytes);
      },
      sendDatagram(data) {
        if (!latest || socket.readyState !== 1) throw Error("Datagrams unavailable");
        const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
        if (!bytes.length || bytes.length > socket.maxDatagramSize)
          throw Error("Invalid match datagram");
        return dgWriter.write(bytes);
      },
      close(code = 1000) {
        if (socket.readyState !== 1) return;
        socket.readyState = 2;
        // Flush a queued leave command before closing the connection.
        const timeout = setTimeout(shutdown, 1500);
        writer.close().catch(() => {}).finally(() => {
          clearTimeout(timeout);
          socket.readyState = 1;
          finish(code);
        });
      },
    };
    return socket;
  } catch (error) {
    try { dgWriter?.releaseLock(); } catch {}
    try { dgReader?.releaseLock(); } catch {}
    shutdown();
    throw error;
  } finally {
    clearTimeout(timer);
    signal.removeEventListener("abort", abort);
  }
}

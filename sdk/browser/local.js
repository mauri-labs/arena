// Canonical wasm32 ABI for mauri:match-rules@1.0.0. The guest owns input
// allocations after each call. Copy returned data before calling post-return.
import { encode, decode } from "./msgpack.js";

const MAX_VIEW_KEY = 128 * 1024;

function sameOwnedBytes(a, b) {
  if (a === b) return true;
  if (!a || !b || a.length !== b.length || a.length > MAX_VIEW_KEY)
    return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

export function rulesInstance(instance) {
  const w = instance.exports,
    dec = new TextDecoder("utf-8", { fatal: true });
  function input(value) {
    const bytes = encode(value),
      p = w.cabi_realloc(0, 0, 1, bytes.length);
    new Uint8Array(w.memory.buffer, p, bytes.length).set(bytes);
    return [p, bytes.length];
  }
  function call(name, ...args) {
    const p = w[name](...args);
    try {
      const m = new DataView(w.memory.buffer);
      const utf8 = (off) =>
        dec.decode(
          new Uint8Array(
            w.memory.buffer,
            m.getUint32(p + off, true),
            m.getUint32(p + off + 4, true),
          ),
        );
      const payload = (off) => {
        const ptr = m.getUint32(p + off, true),
          len = m.getUint32(p + off + 4, true);
        return decode(new Uint8Array(w.memory.buffer, ptr, len).slice());
      };
      if (m.getUint8(p)) throw Error(utf8(4));
      if (name === "init") return;
      if (name === "advance")
        return m.getUint8(p + 4) ? payload(8) : null;
      return payload(4);
    } finally {
      w["cabi_post_" + name](p);
    }
  }
  return {
    init: (c) => call("init", ...input(c)),
    advance: (now, dt, events) =>
      call("advance", BigInt(now), dt, ...input(events)),
    view: (seat) => call("view", seat),
  };
}
export async function localBot({
  firstSeat = 0,
  tickHz = 0,
  config = {},
  url = new URL("./rules.wasm", import.meta.url),
} = {}) {
  if (!Number.isInteger(tickHz) || tickHz < 0 || tickHz > 240)
    throw Error("Invalid tick rate");
  const response = await fetch(url);
  if (!response.ok) throw Error("Local rules unavailable");
  const module = await WebAssembly.compile(await response.arrayBuffer());
  const matchId = crypto.randomUUID();
  return {
    local: true,
    matchId,
    role: 0,
    spectator: false,
    connect(options) {
      const rules = rulesInstance(new WebAssembly.Instance(module));
      rules.init({
        matchId,
        players: 2,
        seed: crypto.getRandomValues(new Uint32Array(1))[0],
        config: { ...config, firstSeat, botSeat: 1 },
      });
      let tick = 0,
        ack = 0,
        elapsed = 0,
        last = performance.now(),
        raf,
        done = false,
        previous;
      const queue = [];
      function dispose() {
        done = true;
        cancelAnimationFrame(raf);
        document.removeEventListener("visibilitychange", visibility);
        window.removeEventListener("pagehide", dispose);
      }
      function publish(now, dt, events) {
        const output = rules.advance(now, dt, events);
        // Host recovery controls are nonterminal in local practice too.
        const result = output?.$arena ? null : output;
        const view = rules.view(0);
        delete view.spectatorView;
        const key = encode(view);
        if (key.length > MAX_VIEW_KEY) throw Error("Local view exceeds budget");
        if (!sameOwnedBytes(key, previous) || events.length || result != null) {
          previous = key;
          options.onAck?.(ack);
          options.onState?.(view, { type: "state", tick, processedAck: ack, view });
        }
        if (result != null) {
          dispose();
          options.onFinished?.(result, { type: "finished", result });
        }
      }
      function frame(time) {
        if (done || document.hidden) return;
        elapsed += Math.min(100, Math.max(0, time - last));
        last = time;
        try {
          while (!done && tickHz && (tick + 1) * 1000 <= elapsed * tickHz) {
            const before = Math.floor((tick * 1e6) / tickHz);
            tick++;
            const us = Math.floor((tick * 1e6) / tickHz);
            publish(Math.floor(us / 1000), us - before, queue.splice(0));
          }
          // Arena accepts input between simulation ticks, including in a
          // one-Hz quiz. Do not round a choice up to the next deadline.
          if (!done && queue.length) {
            if (!tickHz) tick++;
            publish(Math.floor(elapsed), 0, queue.splice(0));
          }
        } catch (e) {
          dispose();
          options.onStatus?.(e.message);
          return;
        }
        if (!done && tickHz) raf = requestAnimationFrame(frame);
      }
      function visibility() {
        cancelAnimationFrame(raf);
        last = performance.now();
        if (!done && !document.hidden && (tickHz || queue.length))
          raf = requestAnimationFrame(frame);
      }
      document.addEventListener("visibilitychange", visibility);
      window.addEventListener("pagehide", dispose, { once: true });
      queueMicrotask(() => {
        if (done) return;
        try {
          options.onContext?.(options.context);
          publish(
            0,
            0,
            [0, 1].map((seat) => ({ type: "presence", seat, online: true })),
          );
          visibility();
        } catch (e) {
          dispose();
          options.onStatus?.(e.message);
        }
      });
      return {
        dispose,
        leave: dispose,
        returnToClub: dispose,
        react: () => false,
        signal: () => false,
        sendInput(payload) {
          if (done || queue.length >= 128) return false;
          options.onInputSent?.(ack + 1);
          queue.push({ type: "input", seat: 0, payload, seq: ++ack });
          if (!tickHz && queue.length === 1) raf = requestAnimationFrame(frame);
          return true;
        },
      };
    },
  };
}

import { createDiagnostics } from "./diagnostics.js";
export function connectWithDiagnostics(remote, options) {
  const connect = options.context?.local ? options.context.connect : remote;
  if (new URLSearchParams(location.search).get("stats") !== "1")
    return connect(options);
  const local = !!options.context?.local;
  const stats = { Arena: local ? "локально" : "сервер" };
  let lastTick,
    lastTime,
    previousPing,
    interval,
    stopped = false;
  const sent = new Map();
  const remove = createDiagnostics(() => stats);
  async function probe(url) {
    const start = performance.now();
    try {
      await fetch(url, {
        method: "HEAD",
        mode: "no-cors",
        credentials: "omit",
        cache: "no-store",
        signal: AbortSignal.timeout(4000),
      });
      const ping = Math.round(performance.now() - start);
      stats["HTTP RTT"] = ping + " мс";
      if (previousPing != null)
        stats["Δ RTT"] = Math.abs(previousPing - ping) + " мс";
      previousPing = ping;
    } catch {
      stats["HTTP RTT"] = "—";
    }
  }
  function stop() {
    if (stopped) return;
    stopped = true;
    clearInterval(interval);
    remove();
    window.removeEventListener("pagehide", stop);
  }
  window.addEventListener("pagehide", stop, { once: true });
  let match;
  try {
    match = connect({
      ...options,
      onContext(c) {
        if (!local && !interval) {
          const url = new URL("/healthz", c.wsUrl || location.href);
          url.protocol =
            url.protocol === "wss:" || url.protocol === "https:"
              ? "https:"
              : "http:";
          probe(url);
          interval = setInterval(() => probe(url), 5000);
        }
        options.onContext?.(c);
      },
      onInputSent(seq) {
        sent.set(seq, performance.now());
        if (sent.size > 128) sent.delete(sent.keys().next().value);
      },
      onAck(seq) {
        if (sent.has(seq))
          stats["Ввод → ACK"] =
            Math.round(performance.now() - sent.get(seq)) + " мс";
        for (const n of sent.keys()) if (n <= seq) sent.delete(n);
      },
      onState(view, msg) {
        const now = performance.now();
        if (lastTime == null) {
          lastTime = now;
          lastTick = msg.tick;
        }
        if (now - lastTime >= 1000) {
          stats["Тиков/с"] = (
            ((msg.tick - lastTick) * 1000) /
            (now - lastTime)
          ).toFixed(1);
          lastTick = msg.tick;
          lastTime = now;
        }
        options.onState?.(view, msg);
      },
      onFinished(...args) {
        stop();
        options.onFinished?.(...args);
      },
    });
  } catch (e) {
    stop();
    throw e;
  }
  for (const name of ["dispose", "leave", "returnToClub"]) {
    const original = match[name];
    match[name] = (...args) => {
      stop();
      return original?.(...args);
    };
  }
  return match;
}

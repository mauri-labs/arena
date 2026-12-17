import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { rulesInstance } from "./local.js";
import { encode, decode } from "./msgpack.js";

const utf8 = new TextEncoder();

/** Minimal cabi mock: MessagePack list<u8> values, UTF-8 error strings. */
function mockRules({
  onInit,
  onAdvance,
  onView,
  failInit,
  failAdvance,
  failView,
} = {}) {
  const memory = new WebAssembly.Memory({ initial: 1 });
  let heap = 256;
  const inputs = [];
  function u8() {
    return new Uint8Array(memory.buffer);
  }
  function dv() {
    return new DataView(memory.buffer);
  }
  function alloc(n) {
    const p = heap;
    heap += (n + 7) & ~7;
    return p;
  }
  function writeList(bytes) {
    const ptr = alloc(bytes.length);
    u8().set(bytes, ptr);
    return [ptr, bytes.length];
  }
  function writeErr(message) {
    const bytes = utf8.encode(message);
    const [ptr, len] = writeList(bytes);
    const p = alloc(12);
    const m = dv();
    m.setUint8(p, 1);
    m.setUint32(p + 4, ptr, true);
    m.setUint32(p + 8, len, true);
    return p;
  }
  function writeOkList(value) {
    const [ptr, len] = writeList(encode(value));
    const p = alloc(12);
    const m = dv();
    m.setUint8(p, 0);
    m.setUint32(p + 4, ptr, true);
    m.setUint32(p + 8, len, true);
    return p;
  }
  function writeOkOption(value) {
    const p = alloc(16);
    const m = dv();
    m.setUint8(p, 0);
    if (value == null) {
      m.setUint8(p + 4, 0);
      return p;
    }
    const [ptr, len] = writeList(encode(value));
    m.setUint8(p + 4, 1);
    m.setUint32(p + 8, ptr, true);
    m.setUint32(p + 12, len, true);
    return p;
  }
  function takeInput(ptr, len) {
    const bytes = u8().slice(ptr, ptr + len);
    const value = decode(bytes);
    inputs.push(value);
    return value;
  }
  return {
    inputs,
    exports: {
      memory,
      cabi_realloc(_p, _o, _a, n) {
        return alloc(n);
      },
      init(ptr, len) {
        if (failInit) return writeErr(failInit);
        const config = takeInput(ptr, len); onInit?.(config);
        const p = alloc(4);
        dv().setUint8(p, 0);
        return p;
      },
      advance(now, dt, ptr, len) {
        if (failAdvance) return writeErr(failAdvance);
        const events = takeInput(ptr, len);
        return writeOkOption(onAdvance?.(now, dt, events) ?? null);
      },
      view(seat) {
        if (failView) return writeErr(failView);
        return writeOkList(onView?.(seat) ?? { seat });
      },
      cabi_post_init() {},
      cabi_post_advance() {},
      cabi_post_view() {},
    },
  };
}

test("rulesInstance encodes inputs and decodes MessagePack outputs", () => {
  const mock = mockRules({
    onAdvance: (_now, _dt, events) =>
      events.length ? { winner: 0 } : null,
    onView: () => ({ board: [1, null, true], label: "ok" }),
  });
  const rules = rulesInstance(mock);
  rules.init({ players: 2, seed: 1 });
  assert.deepEqual(mock.inputs[0], { players: 2, seed: 1 });
  assert.deepEqual(rules.advance(10, 0, [{ type: "input", seat: 0 }]), {
    winner: 0,
  });
  assert.deepEqual(mock.inputs[1], [{ type: "input", seat: 0 }]);
  assert.deepEqual(rules.view(0), { board: [1, null, true], label: "ok" });
  assert.equal(rules.advance(11, 0, []), null);
});

test("rulesInstance surfaces UTF-8 error strings from the guest", () => {
  const rules = rulesInstance(mockRules({ failInit: "уже запущено" }));
  assert.throws(() => rules.init({}), { message: "уже запущено" });
  const advance = rulesInstance(mockRules({ failAdvance: "bad events" }));
  assert.throws(() => advance.advance(0, 0, []), { message: "bad events" });
  const view = rulesInstance(mockRules({ failView: "seat" }));
  assert.throws(() => view.view(9), { message: "seat" });
});

test("owned view keys compare equal only when MessagePack bytes match", () => {
  const a = encode({ n: 1, ready: true });
  const b = encode({ n: 1, ready: true });
  const c = encode({ n: 2, ready: true });
  assert.notEqual(a.buffer, b.buffer);
  assert.deepEqual([...a], [...b]);
  assert.notDeepEqual([...a], [...c]);
  assert.ok(a.length <= 128 * 1024);
});

test("build-local ships msgpack.js beside local.js", () => {
  const src = readFileSync(new URL("./build-local.mjs", import.meta.url), "utf8");
  assert.match(src, /msgpack\.js/);
  assert.match(src, /\["local\.js", "diagnostics\.js", "msgpack\.js"\]/);
});

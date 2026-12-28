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
  onSave,
  onRestore,
  failInit,
  failAdvance,
  failView,
  failSave,
  failRestore,
  pages = 1,
  saveAbi = false,
  restoreAbi = false,
  malformedSave,
  malformedRestore,
  growOnRealloc = false,
} = {}) {
  const memory = new WebAssembly.Memory({ initial: pages });
  let heap = 256;
  const inputs = [];
  const posts = [];
  const restored = [];
  let lastSave = null;
  function u8() {
    return new Uint8Array(memory.buffer);
  }
  function dv() {
    return new DataView(memory.buffer);
  }
  function alloc(n) {
    const need = heap + ((n + 7) & ~7);
    while (need > memory.buffer.byteLength) memory.grow(1);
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
    const bytes = typeof message === "string" ? utf8.encode(message) : message;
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
  function writeOkRaw(bytes) {
    const [ptr, len] = writeList(bytes);
    const p = alloc(12);
    const m = dv();
    m.setUint8(p, 0);
    m.setUint32(p + 4, ptr, true);
    m.setUint32(p + 8, len, true);
    lastSave = { result: p, ptr, len };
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
  const exports = {
    memory,
    cabi_realloc(_p, _o, _a, n) {
      if (growOnRealloc) memory.grow(1);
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
  };
  if (saveAbi) {
    exports.save = () => {
      if (malformedSave) return malformedSave({ memory, alloc, writeErr, writeOkRaw });
      if (failSave) return writeErr(failSave);
      return writeOkRaw(onSave?.() ?? new Uint8Array([1, 2, 3]));
    };
    exports.cabi_post_save = (p) => {
      posts.push(["save", p]);
      if (lastSave && p === lastSave.result)
        u8().fill(0xff, lastSave.ptr, lastSave.ptr + lastSave.len);
    };
  }
  if (restoreAbi) {
    exports.restore = (ptr, len) => {
      const bytes = u8().slice(ptr, ptr + len);
      restored.push(bytes);
      u8().fill(0xaa, ptr, ptr + len);
      if (malformedRestore)
        return malformedRestore({ memory, alloc, writeErr, bytes });
      if (failRestore) return writeErr(failRestore);
      onRestore?.(bytes);
      const p = alloc(12);
      dv().setUint8(p, 0);
      return p;
    };
    exports.cabi_post_restore = (p) => {
      posts.push(["restore", p]);
    };
  }
  return {
    inputs,
    posts,
    restored,
    memory,
    lastSave: () => lastSave,
    exports,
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

test("rulesInstance keeps existing calls when save and restore are absent", () => {
  const mock = mockRules({
    onAdvance: () => null,
    onView: () => ({ seat: 0 }),
  });
  const rules = rulesInstance(mock);
  rules.init({ players: 2 });
  assert.equal(rules.advance(0, 0, []), null);
  assert.deepEqual(rules.view(0), { seat: 0 });
  assert.throws(() => rules.save(), { message: "Save ABI unavailable" });
  assert.throws(() => rules.restore(new Uint8Array([1])), {
    message: "Restore ABI unavailable",
  });
});

test("save copies raw checkpoint bytes and restore accepts them", () => {
  const snapshot = new Uint8Array([9, 8, 7, 6]);
  const mock = mockRules({
    saveAbi: true,
    restoreAbi: true,
    onSave: () => snapshot,
  });
  const rules = rulesInstance(mock);
  const saved = rules.save();
  assert.ok(saved instanceof Uint8Array);
  assert.deepEqual([...saved], [9, 8, 7, 6]);
  rules.restore(saved);
  assert.equal(mock.restored.length, 1);
  assert.deepEqual([...mock.restored[0]], [9, 8, 7, 6]);
  assert.deepEqual(
    mock.posts.map((entry) => entry[0]),
    ["save", "restore"],
  );
});

test("save and restore return owned copies that survive guest reuse", () => {
  const mock = mockRules({
    saveAbi: true,
    restoreAbi: true,
    growOnRealloc: true,
    onSave: () => new Uint8Array([4, 5, 6]),
  });
  const rules = rulesInstance(mock);
  const saved = rules.save();
  const region = mock.lastSave();
  assert.deepEqual([...saved], [4, 5, 6]);
  assert.deepEqual(
    [...new Uint8Array(mock.memory.buffer, region.ptr, region.len)],
    [0xff, 0xff, 0xff],
  );
  saved[0] = 1;
  assert.equal(
    new Uint8Array(mock.memory.buffer, region.ptr, 1)[0],
    0xff,
  );

  const owned = new Uint8Array([7, 8, 9]);
  rules.restore(owned);
  assert.deepEqual([...mock.restored[0]], [7, 8, 9]);
  assert.deepEqual([...owned], [7, 8, 9]);

  const alias = new Uint8Array(mock.memory.buffer, 64, 3);
  alias.set([1, 2, 3]);
  rules.restore(alias);
  assert.deepEqual([...mock.restored[1]], [1, 2, 3]);
});

test("save and restore surface guest ABI errors and still post-return", () => {
  const save = mockRules({
    saveAbi: true,
    failSave: "нет снимка",
  });
  assert.throws(() => rulesInstance(save).save(), { message: "нет снимка" });
  assert.equal(save.posts[0][0], "save");

  const restore = mockRules({
    restoreAbi: true,
    failRestore: "bad checkpoint",
  });
  assert.throws(() => rulesInstance(restore).restore(new Uint8Array([1])), {
    message: "bad checkpoint",
  });
  assert.equal(restore.posts[0][0], "restore");
});

test("save and restore reject invalid sizes and non-byte checkpoints", () => {
  const over = new Uint8Array(1024 * 1024 + 1);
  const exact = new Uint8Array(1024 * 1024);
  exact[0] = 3;
  exact[exact.length - 1] = 4;
  const mock = mockRules({
    saveAbi: true,
    restoreAbi: true,
    pages: 40,
    onSave: () => exact,
  });
  const rules = rulesInstance(mock);
  assert.throws(() => rules.restore(over), {
    message: "Checkpoint exceeds budget",
  });
  assert.throws(() => rules.restore([1, 2, 3]), {
    message: "Checkpoint must be Uint8Array",
  });
  assert.throws(() => rules.restore(exact.buffer), {
    message: "Checkpoint must be Uint8Array",
  });
  assert.equal(mock.restored.length, 0);
  const saved = rules.save();
  assert.equal(saved.byteLength, 1024 * 1024);
  assert.equal(saved[0], 3);
  assert.equal(saved[saved.byteLength - 1], 4);
  rules.restore(exact);
  assert.equal(mock.restored[0].byteLength, 1024 * 1024);

  const huge = mockRules({
    saveAbi: true,
    pages: 40,
    onSave: () => over,
  });
  assert.throws(() => rulesInstance(huge).save(), {
    message: "Checkpoint exceeds budget",
  });
  assert.equal(huge.posts[0][0], "save");
});

test("malformed save and restore outputs fail closed after post-return", () => {
  const unaligned = mockRules({
    saveAbi: true,
    malformedSave: () => 1,
  });
  assert.throws(() => rulesInstance(unaligned).save(), {
    message: "Invalid ABI result",
  });
  assert.equal(unaligned.posts[0][0], "save");

  const discriminant = mockRules({
    saveAbi: true,
    malformedSave: ({ alloc, memory }) => {
      const p = alloc(12);
      new DataView(memory.buffer).setUint8(p, 2);
      return p;
    },
  });
  assert.throws(() => rulesInstance(discriminant).save(), {
    message: "Invalid ABI discriminant",
  });
  assert.equal(discriminant.posts[0][0], "save");

  const oob = mockRules({
    saveAbi: true,
    malformedSave: ({ alloc, memory }) => {
      const p = alloc(12);
      const m = new DataView(memory.buffer);
      m.setUint8(p, 0);
      m.setUint32(p + 4, memory.buffer.byteLength - 2, true);
      m.setUint32(p + 8, 8, true);
      return p;
    },
  });
  assert.throws(() => rulesInstance(oob).save(), { message: "Invalid ABI list" });
  assert.equal(oob.posts[0][0], "save");

  const utf8 = mockRules({
    saveAbi: true,
    failSave: Uint8Array.of(0xff),
  });
  assert.throws(() => rulesInstance(utf8).save());
  assert.equal(utf8.posts[0][0], "save");

  const restore = mockRules({
    restoreAbi: true,
    malformedRestore: () => 0xfffffff0,
  });
  assert.throws(() => rulesInstance(restore).restore(new Uint8Array([1])), {
    message: "Invalid ABI result",
  });
  assert.equal(restore.posts[0][0], "restore");

  const alloc = mockRules({ restoreAbi: true });
  alloc.exports.cabi_realloc = () => 0xfffffff0;
  assert.throws(() => rulesInstance(alloc).restore(new Uint8Array([1, 2])), {
    message: "Invalid ABI allocation",
  });
  assert.equal(alloc.restored.length, 0);
});

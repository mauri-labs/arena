import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { decodeGridTail, encodeGridTail } from "./grid-tail.js";

const ABSENT = [0, 0, 0, 640];

function axes(count, fill) {
  const out = [];
  for (let i = 0; i < count; i++) out.push(...(fill ? fill(i) : ABSENT));
  return out;
}

function rowsOf(count, n, fill) {
  return Array.from({ length: n }, (_, r) => axes(count, fill ? (i) => fill(r, i) : undefined));
}

function packLe(rows) {
  const bytes = [];
  for (const row of rows) {
    for (const v of row) {
      const u = v < 0 ? v + 65536 : v;
      bytes.push(u & 0xff, (u >> 8) & 0xff);
    }
  }
  return bytes;
}

function b64(bytes) {
  let raw = "";
  for (const b of bytes) raw += String.fromCharCode(b);
  return btoa(raw);
}

function unpack(text) {
  return Uint8Array.from(atob(text), (c) => c.charCodeAt(0));
}

test("module stays independent of grid.js", () => {
  const src = readFileSync(new URL("./grid-tail.js", import.meta.url), "utf8");
  assert.equal(src.includes("grid.js"), false);
  assert.equal(src.includes("from \"./"), false);
  assert.match(src, /\bbtoa\b/);
  assert.match(src, /\batob\b/);
});

test("empty rows encode to the empty string and decode back", () => {
  for (const count of [3, 4, 5, 6, 7, 8]) {
    assert.equal(encodeGridTail([], count), "");
    assert.deepEqual(decodeGridTail("", count), []);
  }
  assert.throws(() => encodeGridTail([], 2), TypeError);
  assert.throws(() => decodeGridTail("", 9), TypeError);
});

test("roundtrips fixed-width rows for every seat count", () => {
  for (const count of [3, 4, 5, 6, 7, 8]) {
    const rows = rowsOf(count, 3, (r, i) => [
      r === 0 ? -1000 : 1000,
      i === 1 ? -1 : 250,
      r === 2 ? 0 : 1000,
      i === 0 ? 0 : 640,
    ]);
    const text = encodeGridTail(rows, count);
    assert.equal(typeof text, "string");
    assert.equal(text.length % 4, 0);
    assert.equal(/^[A-Za-z0-9+/]+={0,2}$/.test(text), true);
    assert.deepEqual(decodeGridTail(text, count), rows);
    assert.equal(encodeGridTail(decodeGridTail(text, count), count), text);
  }
});

test("encodes flat little-endian signed i16 rows with no header", () => {
  const count = 3;
  const rows = [
    axes(count, (i) => i === 0 ? [-1000, 1000, 0, 1000] : ABSENT),
    axes(count, (i) => i === 2 ? [1, -1, 1, 0] : ABSENT),
  ];
  const text = encodeGridTail(rows, count);
  const bytes = unpack(text);
  assert.equal(bytes.length, rows.length * 4 * count * 2);
  assert.deepEqual([...bytes], packLe(rows));
  assert.equal(bytes[0], 0x18);
  assert.equal(bytes[1], 0xfc);
  assert.equal(bytes[2], 0xe8);
  assert.equal(bytes[3], 0x03);
  const padded = encodeGridTail([axes(4)], 4);
  assert.equal(unpack(padded).length % 3, 2);
  assert.equal(padded.endsWith("="), true);
  assert.equal(padded.endsWith("=="), false);
  assert.throws(() => decodeGridTail(padded.slice(0, -1), 4), TypeError);
});

test("accepts the 90-row bound and grid axis limits", () => {
  const count = 8;
  const rows = rowsOf(count, 90, (r, i) => [
    i % 2 ? 1000 : -1000,
    r % 2 ? -1000 : 1000,
    0,
    1000,
  ]);
  const text = encodeGridTail(rows, count);
  assert.deepEqual(decodeGridTail(text, count), rows);
  assert.equal(unpack(text).length, 90 * 4 * count * 2);
});

test("encode rejects invalid count, shape and axis ranges", () => {
  const good = [axes(3)];
  assert.throws(() => encodeGridTail(good, 2), TypeError);
  assert.throws(() => encodeGridTail(good, 9), TypeError);
  assert.throws(() => encodeGridTail(good, 3.5), TypeError);
  assert.throws(() => encodeGridTail(good), TypeError);
  assert.throws(() => encodeGridTail(null, 3), TypeError);
  assert.throws(() => encodeGridTail(axes(3), 3), TypeError);
  assert.throws(() => encodeGridTail(rowsOf(3, 91), 3), TypeError);
  assert.throws(() => encodeGridTail([[0, 0, 0, 640]], 3), TypeError);
  assert.throws(() => encodeGridTail([axes(3).concat([0])], 3), TypeError);
  assert.throws(() => encodeGridTail([axes(3, (i) => i === 0 ? [-1001, 0, 0, 640] : ABSENT)], 3), TypeError);
  assert.throws(() => encodeGridTail([axes(3, (i) => i === 0 ? [0, 1001, 0, 640] : ABSENT)], 3), TypeError);
  assert.throws(() => encodeGridTail([axes(3, (i) => i === 0 ? [0, 0, -1, 640] : ABSENT)], 3), TypeError);
  assert.throws(() => encodeGridTail([axes(3, (i) => i === 0 ? [0, 0, 0, 1001] : ABSENT)], 3), TypeError);
  assert.throws(() => encodeGridTail([axes(3, () => [0.5, 0, 0, 640])], 3), TypeError);
  assert.throws(() => encodeGridTail([axes(3, () => ["0", 0, 0, 640])], 3), TypeError);
});

test("decode throws TypeError on malformed or overlong text", () => {
  const count = 3;
  const text = encodeGridTail([axes(count)], count);
  assert.throws(() => decodeGridTail(text, 2), TypeError);
  assert.throws(() => decodeGridTail(text, 9), TypeError);
  assert.throws(() => decodeGridTail(text), TypeError);
  assert.throws(() => decodeGridTail(null, count), TypeError);
  assert.throws(() => decodeGridTail(text + "====", count), TypeError);
  assert.throws(() => decodeGridTail(text.slice(0, -1), count), TypeError);
  assert.throws(() => decodeGridTail(" " + text, count), TypeError);
  assert.throws(() => decodeGridTail(text.slice(0, -1) + "-", count), TypeError);
  assert.throws(() => decodeGridTail(text.slice(0, -1) + "_", count), TypeError);
  assert.throws(() => decodeGridTail("!!!!", count), TypeError);
  assert.throws(() => decodeGridTail(b64(packLe([axes(count)]).slice(0, -2)), count), TypeError);
  const wide = encodeGridTail([axes(4)], 4);
  assert.throws(() => decodeGridTail(wide, 3), TypeError);
  const long = b64(packLe(rowsOf(count, 91)));
  assert.throws(() => decodeGridTail(long, count), TypeError);
  const badAxis = packLe([axes(count)]);
  badAxis[0] = 0xe9;
  badAxis[1] = 0x03;
  assert.throws(() => decodeGridTail(b64(badAxis), count), TypeError);
  const badBrake = packLe([axes(count)]);
  badBrake[4] = 0xff;
  badBrake[5] = 0xff;
  assert.throws(() => decodeGridTail(b64(badBrake), count), TypeError);
});

test("decode rejects noncanonical base64 padding bits", () => {
  const bytes = packLe([axes(4)]);
  const text = encodeGridTail([axes(4)], 4);
  assert.equal(bytes.length % 3, 2);
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  const last = alphabet.indexOf(text[text.length - 2]);
  assert.ok(last >= 0);
  const flipped = text.slice(0, -2) + alphabet[last ^ 1] + "=";
  assert.notEqual(flipped, text);
  assert.throws(() => decodeGridTail(flipped, 4), TypeError);
});

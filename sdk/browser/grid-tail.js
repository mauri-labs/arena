// Packed 0..90 grid view rows as canonical base64 of little-endian signed
// i16 axes. No header. Standalone to keep the import graph open.

const MIN_COUNT = 3, MAX_COUNT = 8, MAX_ROWS = 90;
const I16_MIN = -32768;

function fail() {
  throw TypeError("Invalid grid tail");
}

function axis(v, lo, hi) {
  return Number.isSafeInteger(v) && v >= lo && v <= hi;
}

function validCount(n) {
  return Number.isSafeInteger(n) && n >= MIN_COUNT && n <= MAX_COUNT;
}

function validAxes(axes, count) {
  if (!Array.isArray(axes) || axes.length !== 4 * count) return false;
  for (let i = 0; i < axes.length; i++) {
    const v = axes[i];
    if (!axis(v, i % 4 < 2 ? -1000 : 0, 1000)) return false;
  }
  return true;
}

function rowBytes(count) {
  return 4 * count * 2;
}

function maxBytes(count) {
  return MAX_ROWS * rowBytes(count);
}

function maxText(count) {
  return Math.ceil(maxBytes(count) / 3) * 4;
}

function toBase64(bytes) {
  let raw = "";
  for (let i = 0; i < bytes.length; i++) raw += String.fromCharCode(bytes[i]);
  return btoa(raw);
}

function fromBase64(text) {
  let raw;
  try { raw = atob(text); } catch { fail(); }
  const bytes = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) bytes[i] = raw.charCodeAt(i);
  return bytes;
}

function writeI16(bytes, offset, value) {
  const u = value < 0 ? value + 65536 : value;
  bytes[offset] = u & 0xff;
  bytes[offset + 1] = (u >> 8) & 0xff;
}

function readI16(bytes, offset) {
  const u = bytes[offset] | (bytes[offset + 1] << 8);
  return u >= 32768 ? u + I16_MIN * 2 : u;
}

export function encodeGridTail(rows, count) {
  if (!validCount(count) || !Array.isArray(rows) || rows.length > MAX_ROWS) fail();
  if (rows.length === 0) return "";
  const width = 4 * count;
  const bytes = new Uint8Array(rows.length * width * 2);
  let offset = 0;
  for (let r = 0; r < rows.length; r++) {
    const axes = rows[r];
    if (!validAxes(axes, count)) fail();
    for (let i = 0; i < width; i++) {
      writeI16(bytes, offset, axes[i]);
      offset += 2;
    }
  }
  return toBase64(bytes);
}

export function decodeGridTail(text, count) {
  if (!validCount(count) || typeof text !== "string") fail();
  if (text.length === 0) return [];
  if (text.length > maxText(count) || text.length % 4 !== 0) fail();
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(text)) fail();
  const bytes = fromBase64(text);
  if (toBase64(bytes) !== text) fail();
  const stride = rowBytes(count);
  if (bytes.length === 0 || bytes.length % stride !== 0) fail();
  if (bytes.length > maxBytes(count)) fail();
  const width = 4 * count;
  const rows = [];
  for (let offset = 0; offset < bytes.length; offset += stride) {
    const axes = [];
    for (let i = 0; i < width; i++) {
      const v = readI16(bytes, offset + i * 2);
      if (!axis(v, i % 4 < 2 ? -1000 : 0, 1000)) fail();
      axes.push(v);
    }
    rows.push(axes);
  }
  return rows;
}

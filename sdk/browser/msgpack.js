/** Dependency-free MessagePack codec for the JSON subset of serde_json::Value / rmp-serde, plus bin (Uint8Array). */

const MAX_DEPTH = 100
const MAX_INPUT = 8 * 1024 * 1024
/** Encode scratch may include a framing prefix of up to 12 bytes. */
const MAX_SCRATCH = MAX_INPUT + 12
const SCRATCH_IDLE = 256
const utf8 = new TextEncoder()
const utf8Fatal = new TextDecoder('utf-8', { fatal: true })

const floatBuf = new ArrayBuffer(8)
const floatView = new DataView(floatBuf)
const floatBytes = new Uint8Array(floatBuf)

let scratch = new Uint8Array(SCRATCH_IDLE)
let scratchLen = 0
/** Per-encode ceiling: min(opts.maxBytes, MAX_SCRATCH). Checked before growth. */
let scratchCap = MAX_SCRATCH
let encoding = false

function fail(message = 'invalid msgpack') {
  throw new Error(message)
}

function isPlainObject(value) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const proto = Object.getPrototypeOf(value)
  return proto === Object.prototype || proto === null
}

function ensure(n) {
  if (!Number.isSafeInteger(n) || n < 0) fail('msgpack output too large')
  if (n > scratchCap - scratchLen) fail('msgpack output too large')
  const need = scratchLen + n
  if (need <= scratch.length) return
  let cap = scratch.length
  while (cap < need) {
    cap *= 2
    if (cap >= scratchCap) {
      cap = scratchCap
      break
    }
  }
  const next = new Uint8Array(cap)
  next.set(scratch.subarray(0, scratchLen))
  scratch = next
}

function push(...bytes) {
  ensure(bytes.length)
  for (let i = 0; i < bytes.length; i++) scratch[scratchLen++] = bytes[i]
}

function writeUint(n) {
  if (n <= 0x7f) push(n)
  else if (n <= 0xff) push(0xcc, n)
  else if (n <= 0xffff) push(0xcd, n >>> 8, n & 0xff)
  else if (n <= 0xffffffff)
    push(0xce, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff)
  else {
    const hi = Math.floor(n / 0x100000000)
    const lo = n >>> 0
    push(
      0xcf,
      (hi >>> 24) & 0xff,
      (hi >>> 16) & 0xff,
      (hi >>> 8) & 0xff,
      hi & 0xff,
      (lo >>> 24) & 0xff,
      (lo >>> 16) & 0xff,
      (lo >>> 8) & 0xff,
      lo & 0xff,
    )
  }
}

function writeInt(n) {
  if (n >= 0) return writeUint(n)
  if (n >= -32) push(n & 0xff)
  else if (n >= -128) push(0xd0, n & 0xff)
  else if (n >= -32768) push(0xd1, (n >> 8) & 0xff, n & 0xff)
  else if (n >= -2147483648)
    push(0xd2, (n >> 24) & 0xff, (n >> 16) & 0xff, (n >> 8) & 0xff, n & 0xff)
  else {
    // Safe integers fit in int64; write as two's complement via BigInt.
    let x = BigInt(n)
    if (x < 0n) x += 0x10000000000000000n
    push(0xd3)
    for (let shift = 56n; shift >= 0n; shift -= 8n) push(Number((x >> shift) & 0xffn))
  }
}

function writeFloat64(n) {
  floatView.setFloat64(0, n, false)
  ensure(9)
  scratch[scratchLen++] = 0xcb
  scratch.set(floatBytes, scratchLen)
  scratchLen += 8
}

function writeStringHeader(n) {
  if (n <= 31) push(0xa0 | n)
  else if (n <= 0xff) push(0xd9, n)
  else if (n <= 0xffff) push(0xda, n >>> 8, n & 0xff)
  else if (n <= 0xffffffff)
    push(0xdb, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff)
  else fail('string too large')
}

function writeString(s) {
  const len = s.length
  // Reject before UTF-8 allocation or scratch growth (header ≤5 bytes).
  if (len > scratchCap - scratchLen) fail('msgpack output too large')
  let ascii = true
  for (let i = 0; i < len; i++) {
    if (s.charCodeAt(i) > 0x7f) {
      ascii = false
      break
    }
  }
  if (ascii) {
    writeStringHeader(len)
    ensure(len)
    for (let i = 0; i < len; i++) scratch[scratchLen++] = s.charCodeAt(i)
    return
  }
  // UTF-8 is at most 3 bytes per UTF-16 code unit.
  if (len > Math.floor((scratchCap - scratchLen) / 3)) fail('msgpack output too large')
  const bytes = utf8.encode(s)
  const n = bytes.length
  writeStringHeader(n)
  ensure(n)
  scratch.set(bytes, scratchLen)
  scratchLen += n
}

function writeBin(bytes) {
  const n = bytes.length
  if (n > scratchCap - scratchLen) fail('msgpack output too large')
  if (n <= 0xff) push(0xc4, n)
  else if (n <= 0xffff) push(0xc5, n >>> 8, n & 0xff)
  else if (n <= 0xffffffff)
    push(0xc6, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff)
  else fail('bin too large')
  ensure(n)
  scratch.set(bytes, scratchLen)
  scratchLen += n
}

function skipObjectValue(value) {
  const t = typeof value
  return value === undefined || t === 'function' || t === 'symbol'
}

function write(value, depth) {
  if (depth > MAX_DEPTH) fail('msgpack depth exceeded')
  if (value === null) {
    push(0xc0)
    return
  }
  const t = typeof value
  if (t === 'boolean') {
    push(value ? 0xc3 : 0xc2)
    return
  }
  if (t === 'number') {
    if (!Number.isFinite(value)) fail('non-finite number')
    if (Number.isInteger(value)) {
      if (!Number.isSafeInteger(value)) fail('integer outside safe range')
      writeInt(value)
    } else writeFloat64(value)
    return
  }
  if (t === 'string') {
    writeString(value)
    return
  }
  if (value instanceof Uint8Array) {
    writeBin(value)
    return
  }
  if (Array.isArray(value)) {
    const n = value.length
    if (n <= 15) push(0x90 | n)
    else if (n <= 0xffff) push(0xdc, n >>> 8, n & 0xff)
    else if (n <= 0xffffffff)
      push(0xdd, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff)
    else fail('array too large')
    for (let i = 0; i < n; i++) write(value[i], depth + 1)
    return
  }
  if (!isPlainObject(value)) fail('unsupported msgpack value')
  const keys = Object.keys(value)
  let n = 0
  for (let i = 0; i < keys.length; i++) {
    if (!skipObjectValue(value[keys[i]])) n++
  }
  if (n <= 15) push(0x80 | n)
  else if (n <= 0xffff) push(0xde, n >>> 8, n & 0xff)
  else if (n <= 0xffffffff)
    push(0xdf, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff)
  else fail('map too large')
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i]
    if (typeof key !== 'string') fail('map key must be string')
    const v = value[key]
    if (skipObjectValue(v)) continue
    writeString(key)
    write(v, depth + 1)
  }
}

/**
 * Encode a JSON-compatible value as MessagePack bytes (rmp-serde / serde_json::Value),
 * plus Uint8Array as bin. Reuses an internal scratch buffer; returns an owned copy
 * safe to hold across async. Object properties that are undefined/functions/symbols
 * are omitted like JSON.stringify; null is preserved.
 * @param {null | boolean | number | string | Uint8Array | any[] | Record<string, any>} value
 * @param {{prefix?: number, maxBytes?: number}} [opts] reserved leading bytes (filled with 0)
 *   for framing; optional maxBytes caps total output (default MAX_INPUT+12) before growth
 * @returns {Uint8Array}
 */
export function encode(value, opts) {
  if (encoding) fail('msgpack encode reentrancy')
  encoding = true
  try {
    const prefix = opts?.prefix ?? 0
    if (!Number.isSafeInteger(prefix) || prefix < 0) fail('invalid encode prefix')
    let maxBytes = opts?.maxBytes
    if (maxBytes === undefined) maxBytes = MAX_SCRATCH
    else if (!Number.isSafeInteger(maxBytes) || maxBytes < 0) fail('invalid encode maxBytes')
    if (maxBytes > MAX_SCRATCH) maxBytes = MAX_SCRATCH
    scratchCap = maxBytes
    scratchLen = 0
    ensure(prefix)
    scratch.fill(0, 0, prefix)
    scratchLen = prefix
    write(value, 0)
    return scratch.slice(0, scratchLen)
  } finally {
    encoding = false
    scratchLen = 0
    scratchCap = MAX_SCRATCH
    if (scratch.length > SCRATCH_IDLE) scratch = new Uint8Array(SCRATCH_IDLE)
  }
}

function need(bytes, i, n) {
  if (i + n > bytes.length) fail('truncated msgpack')
}

function u8(bytes, i) {
  need(bytes, i, 1)
  return bytes[i]
}

function u16(bytes, i) {
  need(bytes, i, 2)
  return (bytes[i] << 8) | bytes[i + 1]
}

function u32(bytes, i) {
  need(bytes, i, 4)
  return ((bytes[i] * 0x1000000) + ((bytes[i + 1] << 16) | (bytes[i + 2] << 8) | bytes[i + 3])) >>> 0
}

function readUint64(bytes, i) {
  need(bytes, i, 8)
  let n = 0n
  for (let k = 0; k < 8; k++) n = (n << 8n) | BigInt(bytes[i + k])
  if (n > BigInt(Number.MAX_SAFE_INTEGER)) fail('integer outside safe range')
  return Number(n)
}

function readInt64(bytes, i) {
  need(bytes, i, 8)
  let n = 0n
  for (let k = 0; k < 8; k++) n = (n << 8n) | BigInt(bytes[i + k])
  if (n >= 0x8000000000000000n) n -= 0x10000000000000000n
  if (n > BigInt(Number.MAX_SAFE_INTEGER) || n < BigInt(Number.MIN_SAFE_INTEGER))
    fail('integer outside safe range')
  return Number(n)
}

function readFloat32(bytes, i) {
  need(bytes, i, 4)
  return new DataView(bytes.buffer, bytes.byteOffset + i, 4).getFloat32(0, false)
}

function readFloat64(bytes, i) {
  need(bytes, i, 8)
  return new DataView(bytes.buffer, bytes.byteOffset + i, 8).getFloat64(0, false)
}

function readString(bytes, i, n) {
  need(bytes, i, n)
  try {
    return [utf8Fatal.decode(bytes.subarray(i, i + n)), i + n]
  } catch {
    fail('invalid utf-8')
  }
}

function readBin(bytes, i, n) {
  need(bytes, i, n)
  return [new Uint8Array(bytes.buffer, bytes.byteOffset + i, n), i + n]
}

function assign(obj, key, value) {
  if (Object.hasOwn(obj, key)) fail('duplicate map key')
  if (key === '__proto__') {
    Object.defineProperty(obj, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    })
  } else obj[key] = value
}

function readArray(bytes, i, n, depth) {
  need(bytes, i, n)
  const arr = []
  for (let k = 0; k < n; k++) {
    let v
    ;[v, i] = read(bytes, i, depth + 1)
    arr.push(v)
  }
  return [arr, i]
}

function readMap(bytes, i, n, depth) {
  // Each entry needs at least a 1-byte key and 1-byte value.
  need(bytes, i, n * 2)
  const obj = {}
  for (let k = 0; k < n; k++) {
    let key, v
    ;[key, i] = read(bytes, i, depth + 1)
    if (typeof key !== 'string') fail('map key must be string')
    ;[v, i] = read(bytes, i, depth + 1)
    assign(obj, key, v)
  }
  return [obj, i]
}

function read(bytes, i, depth) {
  if (depth > MAX_DEPTH) fail('msgpack depth exceeded')
  need(bytes, i, 1)
  const b = bytes[i++]

  if (b <= 0x7f) return [b, i]
  if (b >= 0xe0) return [b - 256, i]
  if ((b & 0xe0) === 0xa0) return readString(bytes, i, b & 0x1f)
  if ((b & 0xf0) === 0x90) return readArray(bytes, i, b & 0x0f, depth)
  if ((b & 0xf0) === 0x80) return readMap(bytes, i, b & 0x0f, depth)

  switch (b) {
    case 0xc0:
      return [null, i]
    case 0xc2:
      return [false, i]
    case 0xc3:
      return [true, i]
    case 0xc4: {
      const n = u8(bytes, i)
      return readBin(bytes, i + 1, n)
    }
    case 0xc5: {
      const n = u16(bytes, i)
      return readBin(bytes, i + 2, n)
    }
    case 0xc6: {
      const n = u32(bytes, i)
      return readBin(bytes, i + 4, n)
    }
    case 0xcc:
      return [u8(bytes, i), i + 1]
    case 0xcd:
      return [u16(bytes, i), i + 2]
    case 0xce:
      return [u32(bytes, i), i + 4]
    case 0xcf: {
      const n = readUint64(bytes, i)
      return [n, i + 8]
    }
    case 0xd0: {
      need(bytes, i, 1)
      const n = bytes[i]
      return [n & 0x80 ? n - 256 : n, i + 1]
    }
    case 0xd1: {
      need(bytes, i, 2)
      const n = (bytes[i] << 8) | bytes[i + 1]
      return [n & 0x8000 ? n - 0x10000 : n, i + 2]
    }
    case 0xd2: {
      need(bytes, i, 4)
      const n = (bytes[i] << 24) | (bytes[i + 1] << 16) | (bytes[i + 2] << 8) | bytes[i + 3]
      return [n | 0, i + 4]
    }
    case 0xd3: {
      const n = readInt64(bytes, i)
      return [n, i + 8]
    }
    case 0xca: {
      const n = readFloat32(bytes, i)
      if (!Number.isFinite(n)) fail('non-finite number')
      return [n, i + 4]
    }
    case 0xcb: {
      const n = readFloat64(bytes, i)
      if (!Number.isFinite(n)) fail('non-finite number')
      return [n, i + 8]
    }
    case 0xd9: {
      const n = u8(bytes, i)
      return readString(bytes, i + 1, n)
    }
    case 0xda: {
      const n = u16(bytes, i)
      return readString(bytes, i + 2, n)
    }
    case 0xdb: {
      const n = u32(bytes, i)
      return readString(bytes, i + 4, n)
    }
    case 0xdc: {
      const n = u16(bytes, i)
      return readArray(bytes, i + 2, n, depth)
    }
    case 0xdd: {
      const n = u32(bytes, i)
      return readArray(bytes, i + 4, n, depth)
    }
    case 0xde: {
      const n = u16(bytes, i)
      return readMap(bytes, i + 2, n, depth)
    }
    case 0xdf: {
      const n = u32(bytes, i)
      return readMap(bytes, i + 4, n, depth)
    }
    default:
      fail('unsupported msgpack type')
  }
}

/**
 * Decode MessagePack bytes into a JSON-compatible value (plus Uint8Array for bin).
 * Rejects truncated input, trailing bytes, non-finite floats, unsafe integers,
 * duplicate map keys, ext types, and prototype pollution via __proto__.
 * Bin values are zero-copy views over the input buffer (respecting byteOffset).
 * @param {Uint8Array} bytes
 */
export function decode(bytes) {
  if (!(bytes instanceof Uint8Array)) fail('expected Uint8Array')
  if (bytes.length === 0) fail('truncated msgpack')
  if (bytes.length > MAX_INPUT) fail('msgpack input too large')
  const [value, offset] = read(bytes, 0, 0)
  if (offset !== bytes.length) fail('trailing msgpack bytes')
  return value
}

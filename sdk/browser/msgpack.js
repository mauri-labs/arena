/** Dependency-free MessagePack codec for the JSON subset of serde_json::Value / rmp-serde, plus bin (Uint8Array). */

const MAX_DEPTH = 100
const MAX_INPUT = 8 * 1024 * 1024
/** Encode scratch may include a framing prefix of up to 12 bytes. */
const MAX_SCRATCH = MAX_INPUT + 12
const SCRATCH_IDLE = 256
const utf8 = /* @__PURE__ */ new TextEncoder()
const utf8Fatal = /* @__PURE__ */ new TextDecoder('utf-8', { fatal: true })

const floatBuf = /* @__PURE__ */ new ArrayBuffer(8)
const floatView = /* @__PURE__ */ new DataView(floatBuf)
const floatBytes = /* @__PURE__ */ new Uint8Array(floatBuf)

let scratch = /* @__PURE__ */ new Uint8Array(SCRATCH_IDLE)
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

/**
 * Decode MessagePack bytes into a JSON-compatible value (plus Uint8Array for bin).
 * Rejects truncated input, trailing bytes, non-finite floats, unsafe integers,
 * duplicate map keys, ext types, and prototype pollution via __proto__.
 * Bin values are zero-copy views over the input buffer (respecting byteOffset).
 * One DataView + offset cursor per call (no shared mutable decode state).
 * @param {Uint8Array} bytes
 */
export function decode(bytes) {
  return readPacket(bytes, true)
}

/** Named control replies from serde_json cannot contain MessagePack binary blobs. */
export function decodeControl(bytes) {
  return readPacket(bytes, false)
}

function readPacket(bytes, allowBinary) {
  if (!(bytes instanceof Uint8Array)) fail('expected Uint8Array')
  const len = bytes.length
  if (len === 0) fail('truncated msgpack')
  if (len > MAX_INPUT) fail('msgpack input too large')

  const base = bytes.byteOffset
  const dv = new DataView(bytes.buffer, base, len)
  let o = 0

  function need(n) {
    if (o + n > len) fail('truncated msgpack')
  }

  function u8() {
    need(1)
    return dv.getUint8(o++)
  }

  function u16() {
    need(2)
    const v = dv.getUint16(o)
    o += 2
    return v
  }

  function u32() {
    need(4)
    const v = dv.getUint32(o)
    o += 4
    return v
  }

  function asSafe(bi) {
    if (bi > BigInt(Number.MAX_SAFE_INTEGER) || bi < BigInt(Number.MIN_SAFE_INTEGER)) {
      fail('integer outside safe range')
    }
    return Number(bi)
  }

  function readStr(n) {
    need(n)
    let s
    try {
      s = utf8Fatal.decode(bytes.subarray(o, o + n))
    } catch {
      fail('invalid utf-8')
    }
    o += n
    return s
  }

  function readBin(n) {
    if (!allowBinary) fail('unexpected binary value')
    need(n)
    const v = new Uint8Array(bytes.buffer, base + o, n)
    o += n
    return v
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

  function readArr(n, depth) {
    need(n)
    const arr = []
    for (let i = 0; i < n; i++) arr.push(read(depth + 1))
    return arr
  }

  function readMap(n, depth) {
    // Each entry needs at least a 1-byte key and 1-byte value.
    need(n * 2)
    const obj = {}
    for (let i = 0; i < n; i++) {
      const key = read(depth + 1)
      if (typeof key !== 'string') fail('map key must be string')
      assign(obj, key, read(depth + 1))
    }
    return obj
  }

  function read(depth) {
    if (depth > MAX_DEPTH) fail('msgpack depth exceeded')
    const b = u8()
    if (b <= 0x7f) return b
    if (b >= 0xe0) return b - 256
    if ((b & 0xe0) === 0xa0) return readStr(b & 0x1f)
    if ((b & 0xf0) === 0x90) return readArr(b & 0x0f, depth)
    if ((b & 0xf0) === 0x80) return readMap(b & 0x0f, depth)
    switch (b) {
      case 0xc0:
        return null
      case 0xc2:
        return false
      case 0xc3:
        return true
      case 0xc4:
        return readBin(u8())
      case 0xc5:
        return readBin(u16())
      case 0xc6:
        return readBin(u32())
      case 0xcc:
        return u8()
      case 0xcd:
        return u16()
      case 0xce:
        return u32()
      case 0xcf: {
        need(8)
        const n = dv.getBigUint64(o)
        o += 8
        return asSafe(n)
      }
      case 0xd0:
        need(1)
        return dv.getInt8(o++)
      case 0xd1: {
        need(2)
        const n = dv.getInt16(o)
        o += 2
        return n
      }
      case 0xd2: {
        need(4)
        const n = dv.getInt32(o)
        o += 4
        return n
      }
      case 0xd3: {
        need(8)
        const n = dv.getBigInt64(o)
        o += 8
        return asSafe(n)
      }
      case 0xca: {
        need(4)
        const n = dv.getFloat32(o)
        o += 4
        if (!Number.isFinite(n)) fail('non-finite number')
        return n
      }
      case 0xcb: {
        need(8)
        const n = dv.getFloat64(o)
        o += 8
        if (!Number.isFinite(n)) fail('non-finite number')
        return n
      }
      case 0xd9:
        return readStr(u8())
      case 0xda:
        return readStr(u16())
      case 0xdb:
        return readStr(u32())
      case 0xdc:
        return readArr(u16(), depth)
      case 0xdd:
        return readArr(u32(), depth)
      case 0xde:
        return readMap(u16(), depth)
      case 0xdf:
        return readMap(u32(), depth)
      default:
        fail('unsupported msgpack type')
    }
  }

  const value = read(0)
  if (o !== len) fail('trailing msgpack bytes')
  return value
}

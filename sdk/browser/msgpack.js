/** Dependency-free MessagePack codec for the JSON subset of serde_json::Value / rmp-serde. */

const MAX_DEPTH = 100
const MAX_INPUT = 8 * 1024 * 1024
const utf8 = new TextEncoder()
const utf8Fatal = new TextDecoder('utf-8', { fatal: true })

function fail(message = 'invalid msgpack') {
  throw new Error(message)
}

function isPlainObject(value) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const proto = Object.getPrototypeOf(value)
  return proto === Object.prototype || proto === null
}

function writeUint(out, n) {
  if (n <= 0x7f) out.push(n)
  else if (n <= 0xff) out.push(0xcc, n)
  else if (n <= 0xffff) out.push(0xcd, n >>> 8, n & 0xff)
  else if (n <= 0xffffffff)
    out.push(0xce, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff)
  else {
    const hi = Math.floor(n / 0x100000000)
    const lo = n >>> 0
    out.push(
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

function writeInt(out, n) {
  if (n >= 0) return writeUint(out, n)
  if (n >= -32) out.push(n & 0xff)
  else if (n >= -128) out.push(0xd0, n & 0xff)
  else if (n >= -32768) out.push(0xd1, (n >> 8) & 0xff, n & 0xff)
  else if (n >= -2147483648)
    out.push(0xd2, (n >> 24) & 0xff, (n >> 16) & 0xff, (n >> 8) & 0xff, n & 0xff)
  else {
    // Safe integers fit in int64; write as two's complement via BigInt.
    let x = BigInt(n)
    if (x < 0n) x += 0x10000000000000000n
    out.push(0xd3)
    for (let shift = 56n; shift >= 0n; shift -= 8n) out.push(Number((x >> shift) & 0xffn))
  }
}

function writeFloat64(out, n) {
  const buf = new ArrayBuffer(8)
  new DataView(buf).setFloat64(0, n, false)
  out.push(0xcb, ...new Uint8Array(buf))
}

function writeString(out, s) {
  const bytes = utf8.encode(s)
  const n = bytes.length
  if (n <= 31) out.push(0xa0 | n)
  else if (n <= 0xff) out.push(0xd9, n)
  else if (n <= 0xffff) out.push(0xda, n >>> 8, n & 0xff)
  else if (n <= 0xffffffff)
    out.push(0xdb, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff)
  else fail('string too large')
  for (let i = 0; i < n; i++) out.push(bytes[i])
}

function write(out, value, depth) {
  if (depth > MAX_DEPTH) fail('msgpack depth exceeded')
  if (value === null) {
    out.push(0xc0)
    return
  }
  const t = typeof value
  if (t === 'boolean') {
    out.push(value ? 0xc3 : 0xc2)
    return
  }
  if (t === 'number') {
    if (!Number.isFinite(value)) fail('non-finite number')
    if (Number.isInteger(value)) {
      if (!Number.isSafeInteger(value)) fail('integer outside safe range')
      writeInt(out, value)
    } else writeFloat64(out, value)
    return
  }
  if (t === 'string') {
    writeString(out, value)
    return
  }
  if (Array.isArray(value)) {
    const n = value.length
    if (n <= 15) out.push(0x90 | n)
    else if (n <= 0xffff) out.push(0xdc, n >>> 8, n & 0xff)
    else if (n <= 0xffffffff)
      out.push(0xdd, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff)
    else fail('array too large')
    for (let i = 0; i < n; i++) write(out, value[i], depth + 1)
    return
  }
  if (!isPlainObject(value)) fail('unsupported msgpack value')
  const keys = Object.keys(value)
  const n = keys.length
  if (n <= 15) out.push(0x80 | n)
  else if (n <= 0xffff) out.push(0xde, n >>> 8, n & 0xff)
  else if (n <= 0xffffffff)
    out.push(0xdf, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff)
  else fail('map too large')
  for (const key of keys) {
    if (typeof key !== 'string') fail('map key must be string')
    writeString(out, key)
    write(out, value[key], depth + 1)
  }
}

/**
 * Encode a JSON-compatible value as MessagePack bytes (rmp-serde / serde_json::Value).
 * @param {null | boolean | number | string | any[] | Record<string, any>} value
 * @returns {Uint8Array}
 */
export function encode(value) {
  const out = []
  write(out, value, 0)
  return Uint8Array.from(out)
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

function assign(obj, key, value) {
  if (key === '__proto__') {
    Object.defineProperty(obj, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    })
  } else obj[key] = value
}

function read(bytes, i, depth) {
  if (depth > MAX_DEPTH) fail('msgpack depth exceeded')
  need(bytes, i, 1)
  const b = bytes[i++]

  if (b <= 0x7f) return [b, i]
  if (b >= 0xe0) return [b - 256, i]
  if ((b & 0xe0) === 0xa0) return readString(bytes, i, b & 0x1f)
  if ((b & 0xf0) === 0x90) {
    const n = b & 0x0f
    const arr = []
    for (let k = 0; k < n; k++) {
      let v
      ;[v, i] = read(bytes, i, depth + 1)
      arr.push(v)
    }
    return [arr, i]
  }
  if ((b & 0xf0) === 0x80) {
    const n = b & 0x0f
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

  switch (b) {
    case 0xc0:
      return [null, i]
    case 0xc2:
      return [false, i]
    case 0xc3:
      return [true, i]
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
      i += 2
      const arr = []
      for (let k = 0; k < n; k++) {
        let v
        ;[v, i] = read(bytes, i, depth + 1)
        arr.push(v)
      }
      return [arr, i]
    }
    case 0xdd: {
      const n = u32(bytes, i)
      i += 4
      const arr = []
      for (let k = 0; k < n; k++) {
        let v
        ;[v, i] = read(bytes, i, depth + 1)
        arr.push(v)
      }
      return [arr, i]
    }
    case 0xde: {
      const n = u16(bytes, i)
      i += 2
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
    case 0xdf: {
      const n = u32(bytes, i)
      i += 4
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
    default:
      fail('unsupported msgpack type')
  }
}

/**
 * Decode MessagePack bytes into a JSON-compatible value.
 * Rejects truncated input, trailing bytes, non-finite floats, unsafe integers,
 * binary/ext types, and prototype pollution via __proto__.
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

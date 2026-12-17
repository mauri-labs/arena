import test from 'node:test'
import assert from 'node:assert/strict'
import { encode, decode } from './msgpack.js'

test('cursor decode: length and integer boundaries', () => {
  assert.equal(decode(Uint8Array.of(0x7f)), 127)
  assert.equal(decode(Uint8Array.of(0xe0)), -32)
  assert.equal(decode(Uint8Array.of(0xcc, 0xff)), 255)
  assert.equal(decode(Uint8Array.of(0xcd, 0xff, 0xff)), 65535)
  assert.equal(decode(Uint8Array.of(0xce, 0xff, 0xff, 0xff, 0xff)), 0xffffffff)
  assert.equal(decode(Uint8Array.of(0xd0, 0x80)), -128)
  assert.equal(decode(Uint8Array.of(0xd1, 0x80, 0x00)), -32768)
  assert.equal(decode(Uint8Array.of(0xd2, 0x80, 0x00, 0x00, 0x00)), -2147483648)
  assert.equal(decode(encode(Number.MAX_SAFE_INTEGER)), Number.MAX_SAFE_INTEGER)
  assert.equal(decode(encode(Number.MIN_SAFE_INTEGER)), Number.MIN_SAFE_INTEGER)
  const overU64 = new Uint8Array(9)
  overU64[0] = 0xcf
  overU64[1] = 0x20
  assert.throws(() => decode(overU64))
  assert.throws(() => decode(new Uint8Array(8 * 1024 * 1024 + 1)))
})

test('cursor decode: float32 float64 and non-finite reject', () => {
  const f32 = new Uint8Array(5)
  f32[0] = 0xca
  new DataView(f32.buffer).setFloat32(1, Math.PI, false)
  assert.ok(Math.abs(decode(f32) - Math.PI) < 1e-6)
  assert.equal(decode(encode(-0.5)), -0.5)
  const f64 = new Uint8Array(9)
  f64[0] = 0xcb
  new DataView(f64.buffer).setFloat64(1, 1.5, false)
  assert.equal(decode(f64), 1.5)
  const nan = new Uint8Array(9)
  nan[0] = 0xcb
  new DataView(nan.buffer).setFloat64(1, NaN, false)
  assert.throws(() => decode(nan))
  const inf = new Uint8Array(5)
  inf[0] = 0xca
  new DataView(inf.buffer).setFloat32(1, Infinity, false)
  assert.throws(() => decode(inf))
})

test('cursor decode: binary snapshot ownership and byteOffset', () => {
  const buf = new ArrayBuffer(24)
  const full = new Uint8Array(buf)
  full.set([0xaa, 0xbb, 0xc4, 0x04, 0x01, 0x02, 0x03, 0x04, 0xcc], 3)
  const view = new Uint8Array(buf, 5, 6) // c4 04 01 02 03 04
  const bin = decode(view)
  assert.ok(bin instanceof Uint8Array)
  assert.equal(bin.buffer, buf)
  assert.equal(bin.byteOffset, 7)
  assert.equal(bin.byteLength, 4)
  assert.deepEqual([...bin], [1, 2, 3, 4])
  // View aliases input: mutating source is visible on decoded bin (ownership contract).
  full[7] = 0x99
  assert.equal(bin[0], 0x99)
  const nested = decode(encode({ a: Uint8Array.of(9), b: [Uint8Array.of(8, 7)] }))
  assert.equal(nested.a.byteLength, 1)
  assert.deepEqual([...nested.b[0]], [8, 7])
})

test('cursor decode: nested maps arrays and hostile keys', () => {
  const deep = { a: [{ b: { c: [1, { d: 'ok' }] } }] }
  assert.deepEqual(decode(encode(deep)), deep)
  const input = {}
  Object.defineProperty(input, '__proto__', {
    value: { polluted: true },
    enumerable: true,
    writable: true,
    configurable: true,
  })
  const value = decode(encode(input))
  assert.equal(Object.getPrototypeOf(value), Object.prototype)
  assert.equal(Object.hasOwn(value, '__proto__'), true)
  assert.deepEqual(value['__proto__'], { polluted: true })
  assert.equal(Object.prototype.polluted, undefined)
  assert.throws(() =>
    decode(Uint8Array.of(0x82, 0xa1, 0x61, 0x01, 0xa1, 0x61, 0x02)),
  )
})

test('cursor decode: malformed truncated trailing utf8 ext', () => {
  assert.throws(() => decode(new Uint8Array(0)))
  assert.throws(() => decode(Uint8Array.of(0x91)))
  assert.throws(() => decode(Uint8Array.of(0xa5, 0x61)))
  assert.throws(() => decode(Uint8Array.of(0xc0, 0xc0)))
  assert.throws(() => decode(Uint8Array.of(0xc4, 0x02, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xa2, 0xc3, 0x28)))
  assert.throws(() => decode(Uint8Array.of(0xc7, 0x01, 0x00, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xd4, 0x00, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xdc, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xde, 0x00, 0x01, 0xa1)))
  assert.throws(() => decode(Uint8Array.of(0xc6, 0x01, 0x00, 0x00, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xdd, 0xff, 0xff, 0xff, 0xff)))
  assert.throws(() => decode(Uint8Array.of(0xdf, 0xff, 0xff, 0xff, 0xff)))
  assert.throws(() => decode(Uint8Array.of(0xdb, 0x00, 0x00, 0x01, 0x00, 0x61)))
  assert.throws(() => decode({ length: 1, 0: 0xc0 }))
})

test('cursor decode: independent per-call cursor (no shared state)', () => {
  const a = encode({ n: 1, s: 'x' })
  const b = encode([true, null, 2])
  assert.deepEqual(decode(a), { n: 1, s: 'x' })
  assert.deepEqual(decode(b), [true, null, 2])
  assert.deepEqual(decode(a), { n: 1, s: 'x' })
  // Nested decode from a property getter while encoding must not share cursor.
  const nested = encode(99)
  const outer = encode({
    get trap() {
      return decode(nested)
    },
  })
  assert.deepEqual(decode(outer), { trap: 99 })
  assert.equal(decode(nested), 99)
})

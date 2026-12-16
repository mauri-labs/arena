import test from 'node:test'
import assert from 'node:assert/strict'
import {encode, decode} from './msgpack.js'

function hex(bytes) {
  return [...bytes].map((b) => b.toString(16).padStart(2, '0')).join('')
}

function roundtrip(value) {
  const bytes = encode(value)
  assert.ok(bytes instanceof Uint8Array)
  assert.deepEqual(decode(bytes), value)
  return bytes
}

test('nil bool and empty containers', () => {
  assert.equal(hex(roundtrip(null)), 'c0')
  assert.equal(hex(roundtrip(false)), 'c2')
  assert.equal(hex(roundtrip(true)), 'c3')
  assert.equal(hex(roundtrip([])), '90')
  assert.equal(hex(roundtrip({})), '80')
})

test('fixints and compact signed unsigned widths including 64', () => {
  assert.equal(hex(roundtrip(0)), '00')
  assert.equal(hex(roundtrip(127)), '7f')
  assert.equal(hex(roundtrip(-1)), 'ff')
  assert.equal(hex(roundtrip(-32)), 'e0')
  assert.equal(hex(roundtrip(128)), 'cc80')
  assert.equal(hex(roundtrip(255)), 'ccff')
  assert.equal(hex(roundtrip(256)), 'cd0100')
  assert.equal(hex(roundtrip(65535)), 'cdffff')
  assert.equal(hex(roundtrip(65536)), 'ce00010000')
  assert.equal(hex(roundtrip(-33)), 'd0df')
  assert.equal(hex(roundtrip(-128)), 'd080')
  assert.equal(hex(roundtrip(-129)), 'd1ff7f')
  assert.equal(hex(roundtrip(-32768)), 'd18000')
  assert.equal(hex(roundtrip(-32769)), 'd2ffff7fff')
  assert.equal(hex(roundtrip(-2147483648)), 'd280000000')
  roundtrip(Number.MAX_SAFE_INTEGER)
  roundtrip(Number.MIN_SAFE_INTEGER)
  // Explicit u64 / i64 headers for safe integers
  assert.equal(decode(Uint8Array.of(0xcf, 0, 0, 0, 0, 0, 0, 0x01, 0x00)), 256)
  assert.equal(
    decode(Uint8Array.of(0xd3, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)),
    -1,
  )
})

test('floats float32 and float64', () => {
  const f = roundtrip(1.5)
  assert.equal(f[0], 0xcb)
  assert.equal(decode(f), 1.5)
  const f32 = new Uint8Array(5)
  f32[0] = 0xca
  new DataView(f32.buffer).setFloat32(1, 0.5, false)
  assert.equal(decode(f32), 0.5)
  assert.throws(() => encode(NaN))
  assert.throws(() => encode(Infinity))
  assert.throws(() => encode(-Infinity))
  const nan = new Uint8Array(9)
  nan[0] = 0xcb
  new DataView(nan.buffer).setFloat64(1, NaN, false)
  assert.throws(() => decode(nan))
})

test('unicode strings and length headers', () => {
  assert.equal(hex(roundtrip('')), 'a0')
  assert.equal(hex(roundtrip('a')), 'a161')
  roundtrip('привет')
  roundtrip('🎮✨')
  roundtrip('café')
  const long = 'x'.repeat(32)
  const bytes = roundtrip(long)
  assert.equal(bytes[0], 0xd9)
  assert.equal(bytes[1], 32)
})

test('arrays maps nesting and object values', () => {
  roundtrip([1, 'two', false, null, {a: [3]}])
  roundtrip({n: 1, s: 'x', b: true, z: null, nest: {k: [1, 2]}})
  const deep = {a: [{b: {c: 'ok'}}]}
  roundtrip(deep)
})

test('prototype safety for __proto__ keys', () => {
  const input = {}
  Object.defineProperty(input, '__proto__', {
    value: {polluted: true},
    enumerable: true,
    writable: true,
    configurable: true,
  })
  const value = decode(encode(input))
  assert.equal(Object.getPrototypeOf(value), Object.prototype)
  assert.equal(Object.hasOwn(value, '__proto__'), true)
  assert.deepEqual(value['__proto__'], {polluted: true})
  assert.equal(Object.prototype.polluted, undefined)
  assert.equal({}.polluted, undefined)
})

test('rejects unsafe integers unsupported values and non-objects', () => {
  assert.throws(() => encode(Number.MAX_SAFE_INTEGER + 1))
  assert.throws(() => encode(Number.MIN_SAFE_INTEGER - 1))
  assert.throws(() => encode(undefined))
  assert.throws(() => encode(() => {}))
  assert.throws(() => encode(Symbol('x')))
  assert.throws(() => encode(1n))
  assert.throws(() => encode(new Date()))
  assert.throws(() => encode(new Map()))
  const big = new Uint8Array(9)
  big[0] = 0xcf
  big[1] = 0x20
  assert.throws(() => decode(big))
})

test('rejects malformed truncated trailing binary and ext', () => {
  assert.throws(() => decode(new Uint8Array(0)))
  assert.throws(() => decode(Uint8Array.of(0x91)))
  assert.throws(() => decode(Uint8Array.of(0xa5, 0x61)))
  assert.throws(() => decode(Uint8Array.of(0xc0, 0xc0)))
  assert.throws(() => decode(Uint8Array.of(0xc4, 0x01, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xc7, 0x01, 0x00, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xd4, 0x00, 0x00)))
  assert.throws(() => decode({length: 1, 0: 0xc0}))
  assert.throws(() => decode(Uint8Array.of(0xa2, 0xc3, 0x28)))
})

test('depth bound', () => {
  let value = null
  for (let i = 0; i < 101; i++) value = [value]
  assert.throws(() => encode(value))
  let bytes = encode(null)
  for (let i = 0; i < 101; i++) bytes = Uint8Array.of(0x91, ...bytes)
  assert.throws(() => decode(bytes))
})

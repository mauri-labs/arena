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

test('rejects malformed truncated trailing and ext', () => {
  assert.throws(() => decode(new Uint8Array(0)))
  assert.throws(() => decode(Uint8Array.of(0x91)))
  assert.throws(() => decode(Uint8Array.of(0xa5, 0x61)))
  assert.throws(() => decode(Uint8Array.of(0xc0, 0xc0)))
  assert.throws(() => decode(Uint8Array.of(0xc4, 0x02, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xc7, 0x01, 0x00, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xd4, 0x00, 0x00)))
  assert.throws(() => decode({length: 1, 0: 0xc0}))
  assert.throws(() => decode(Uint8Array.of(0xa2, 0xc3, 0x28)))
  // Truncated length headers and map/array bodies
  assert.throws(() => decode(Uint8Array.of(0xdc, 0x00)))
  assert.throws(() => decode(Uint8Array.of(0xde, 0x00, 0x01, 0xa1)))
  assert.throws(() => decode(Uint8Array.of(0xdb, 0x00, 0x00, 0x00)))
})

test('rejects oversized input and owned encode prefix', () => {
  const over = new Uint8Array(8 * 1024 * 1024 + 1)
  over[0] = 0xc0
  assert.throws(() => decode(over))
  const framed = encode({a: 1}, {prefix: 8})
  assert.equal(framed.byteLength, encode({a: 1}).byteLength + 8)
  assert.deepEqual([...framed.subarray(0, 8)], [0, 0, 0, 0, 0, 0, 0, 0])
  assert.deepEqual(decode(framed.subarray(8)), {a: 1})
  const first = encode('ticket')
  const second = encode({n: 2})
  assert.equal(decode(first), 'ticket')
  assert.deepEqual(decode(second), {n: 2})
  assert.notEqual(first.buffer, second.buffer)
})

test('depth bound', () => {
  let value = null
  for (let i = 0; i < 101; i++) value = [value]
  assert.throws(() => encode(value))
  let bytes = encode(null)
  for (let i = 0; i < 101; i++) bytes = Uint8Array.of(0x91, ...bytes)
  assert.throws(() => decode(bytes))
})

test('bin8 bin16 bin32 Uint8Array roundtrip', () => {
  assert.equal(hex(roundtrip(new Uint8Array(0))), 'c4' + '00')
  assert.equal(hex(roundtrip(Uint8Array.of(1, 2, 3))), 'c403010203')
  const bin8 = new Uint8Array(255).fill(7)
  const b8 = roundtrip(bin8)
  assert.equal(b8[0], 0xc4)
  assert.equal(b8[1], 255)
  const bin16 = new Uint8Array(256).fill(9)
  const b16 = roundtrip(bin16)
  assert.equal(b16[0], 0xc5)
  assert.equal(b16[1], 0x01)
  assert.equal(b16[2], 0x00)
  // Explicit bin32 header
  const raw = new Uint8Array(7)
  raw[0] = 0xc6
  raw[1] = 0
  raw[2] = 0
  raw[3] = 0
  raw[4] = 2
  raw[5] = 0xaa
  raw[6] = 0xbb
  const decoded = decode(raw)
  assert.ok(decoded instanceof Uint8Array)
  assert.deepEqual([...decoded], [0xaa, 0xbb])
  roundtrip({blob: Uint8Array.of(0, 1), nest: [Uint8Array.of(2)]})
})

test('bin decode is zero-copy view respecting byteOffset', () => {
  const buf = new ArrayBuffer(16)
  const full = new Uint8Array(buf)
  full.set([0xff, 0xff, 0xc4, 0x03, 0x10, 0x20, 0x30, 0xee], 2)
  const view = new Uint8Array(buf, 4, 5) // c4 03 10 20 30
  const bin = decode(view)
  assert.ok(bin instanceof Uint8Array)
  assert.equal(bin.buffer, buf)
  assert.equal(bin.byteOffset, 6)
  assert.equal(bin.byteLength, 3)
  assert.deepEqual([...bin], [0x10, 0x20, 0x30])
})

test('truncate claimed lengths before work', () => {
  // bin32 claims 16MiB but body is missing
  assert.throws(() =>
    decode(Uint8Array.of(0xc6, 0x01, 0x00, 0x00, 0x00)),
  )
  // array32 claims huge count with no elements
  assert.throws(() =>
    decode(Uint8Array.of(0xdd, 0xff, 0xff, 0xff, 0xff)),
  )
  // map32 claims huge count with no pairs
  assert.throws(() =>
    decode(Uint8Array.of(0xdf, 0xff, 0xff, 0xff, 0xff)),
  )
  // str32 claims bytes past end
  assert.throws(() =>
    decode(Uint8Array.of(0xdb, 0x00, 0x00, 0x01, 0x00, 0x61)),
  )
})

test('rejects duplicate map keys', () => {
  // fixmap n=2, key "a", 1, key "a", 2
  assert.throws(() =>
    decode(Uint8Array.of(0x82, 0xa1, 0x61, 0x01, 0xa1, 0x61, 0x02)),
  )
})

test('encode omits undefined functions symbols like JSON; null preserved', () => {
  const actions = {object: undefined, run: () => {}, tag: Symbol('x'), keep: null, n: 1}
  const bytes = encode(actions)
  assert.deepEqual(decode(bytes), {keep: null, n: 1})
  assert.deepEqual(JSON.parse(JSON.stringify(actions)), {keep: null, n: 1})
  assert.throws(() => encode([undefined]))
  assert.throws(() => encode([() => {}]))
})

test('scratch encode reentrancy guarded', () => {
  assert.throws(() =>
    encode({
      get trap() {
        encode(1)
        return 1
      },
    }),
  )
})

test('opts.maxBytes caps before growth; malicious prefix and strings', () => {
  assert.throws(() => encode({a: 1}, {maxBytes: 2}))
  assert.throws(() => encode(null, {prefix: 16, maxBytes: 8}))
  assert.throws(() => encode('x'.repeat(100), {maxBytes: 32}))
  assert.throws(() => encode(new Uint8Array(64), {maxBytes: 32}))
  // C2S-sized ceiling still encodes a small framed object
  const framed = encode({n: 1}, {prefix: 8, maxBytes: 4096})
  assert.equal(framed.byteLength, encode({n: 1}).byteLength + 8)
  assert.deepEqual(decode(framed.subarray(8)), {n: 1})
  assert.throws(() => encode('y'.repeat(5000), {prefix: 8, maxBytes: 4096}))
  // Invalid / overflowing opts rejected without retaining a huge scratch
  assert.throws(() => encode(1, {prefix: -1}))
  assert.throws(() => encode(1, {prefix: Number.MAX_SAFE_INTEGER}))
  assert.throws(() => encode(1, {maxBytes: -1}))
  assert.throws(() => encode(1, {maxBytes: Number.MAX_SAFE_INTEGER + 1}))
  // After a capped failure, subsequent encodes still work (scratch reset)
  assert.equal(decode(encode(null)), null)
  assert.equal(hex(encode(true)), 'c3')
})

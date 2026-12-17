import test from 'node:test'
import assert from 'node:assert/strict'
import { encode, decode } from './msgpack.js'
import { encodeLobby, decodeLobby } from './lobby.js'

test('encodeLobby matches msgpack for named lobby fields', () => {
  const full = {
    game: 'tele-pong',
    action: 'create',
    code: 'ABCD',
    member: 'alice',
    seats: 2,
    firstSeat: 0,
  }
  const a = encodeLobby(full)
  const b = encode(full)
  assert.ok(a instanceof Uint8Array)
  assert.deepEqual([...a], [...b])
  assert.deepEqual(decodeLobby(a), full)
  assert.deepEqual(decode(a), full)
})

test('encodeLobby omits undefined and never wires watch', () => {
  const body = {
    game: 'g',
    action: 'join',
    code: undefined,
    member: undefined,
    seats: undefined,
    firstSeat: undefined,
    watch: { ticket: 'x', contexts: { room: '1' } },
  }
  const bytes = encodeLobby(body)
  assert.deepEqual(decode(bytes), { game: 'g', action: 'join' })
  assert.deepEqual(decodeLobby(bytes), { game: 'g', action: 'join' })
  assert.deepEqual([...bytes], [...encode({ game: 'g', action: 'join' })])
  assert.equal(Object.hasOwn(decodeLobby(bytes), 'watch'), false)
})

test('encodeLobby rejects bad body fields', () => {
  assert.throws(() => encodeLobby(null))
  assert.throws(() => encodeLobby({ action: 'join' }))
  assert.throws(() => encodeLobby({ game: 'g', action: 1 }))
  assert.throws(() => encodeLobby({ game: 'g', action: 'join', seats: -1 }))
  assert.throws(() => encodeLobby({ game: 'g', action: 'join', seats: 1 }))
  assert.throws(() => encodeLobby({ game: 'g', action: 'join', seats: 9 }))
  assert.throws(() => encodeLobby({ game: 'g', action: 'join', firstSeat: 1.5 }))
  assert.throws(() => encodeLobby({ game: 'g', action: 'join', firstSeat: 2 }))
  assert.throws(() => encodeLobby({ game: 'g', action: 'join', code: 9 }))
})

test('decodeLobby matches msgpack for nested Arena-shaped responses', () => {
  const value = {
    kind: 'listing',
    rooms: [
      { id: 'a', seats: 2, open: true },
      { id: 'b', seats: 0, open: false },
    ],
    next: null,
    contexts: { lobby: { region: 'sa' }, nested: { ok: true, n: 1.5 } },
  }
  const bytes = encode(value)
  assert.deepEqual(decodeLobby(bytes), value)
  assert.deepEqual(decodeLobby(bytes), decode(bytes))
})

test('decodeLobby preserves integers floats bools strings arrays maps', () => {
  const samples = [
    null,
    false,
    true,
    0,
    127,
    128,
    255,
    256,
    65535,
    65536,
    -1,
    -32,
    -33,
    -128,
    -129,
    -32768,
    -32769,
    Number.MAX_SAFE_INTEGER,
    Number.MIN_SAFE_INTEGER,
    1.5,
    '',
    'привет',
    '🎮',
    [],
    {},
    { a: [1, { b: false }] },
  ]
  for (const v of samples) {
    const bytes = encode(v)
    assert.deepEqual(decodeLobby(bytes), decode(bytes))
  }
  const f32 = new Uint8Array(5)
  f32[0] = 0xca
  new DataView(f32.buffer).setFloat32(1, 0.5, false)
  assert.equal(decodeLobby(f32), 0.5)
  assert.equal(decodeLobby(Uint8Array.of(0xcf, 0, 0, 0, 0, 0, 0, 0x01, 0x00)), 256)
  assert.equal(
    decodeLobby(Uint8Array.of(0xd3, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)),
    -1,
  )
})

test('decodeLobby safe __proto__ like msgpack; rejects duplicates', () => {
  const input = {}
  Object.defineProperty(input, '__proto__', {
    value: { polluted: true },
    enumerable: true,
    writable: true,
    configurable: true,
  })
  const value = decodeLobby(encode(input))
  assert.equal(Object.getPrototypeOf(value), Object.prototype)
  assert.equal(Object.hasOwn(value, '__proto__'), true)
  assert.deepEqual(value['__proto__'], { polluted: true })
  assert.equal(Object.prototype.polluted, undefined)
  assert.throws(() =>
    decodeLobby(Uint8Array.of(0x82, 0xa1, 0x61, 0x01, 0xa1, 0x61, 0x02)),
  )
})

test('decodeLobby rejects malformed truncated trailing bin ext and bad utf8', () => {
  assert.throws(() => decodeLobby(new Uint8Array(0)))
  assert.throws(() => decodeLobby(Uint8Array.of(0x91)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xa5, 0x61)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xc0, 0xc0)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xc4, 0x02, 0x00, 0x00)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xc7, 0x01, 0x00, 0x00)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xd4, 0x00, 0x00)))
  assert.throws(() => decodeLobby({ length: 1, 0: 0xc0 }))
  assert.throws(() => decodeLobby(Uint8Array.of(0xa2, 0xc3, 0x28)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xdc, 0x00)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xde, 0x00, 0x01, 0xa1)))
})

test('decodeLobby rejects unsafe int non-finite float and claimed oversize', () => {
  const big = new Uint8Array(9)
  big[0] = 0xcf
  big[1] = 0x20
  assert.throws(() => decodeLobby(big))
  const nan = new Uint8Array(9)
  nan[0] = 0xcb
  new DataView(nan.buffer).setFloat64(1, NaN, false)
  assert.throws(() => decodeLobby(nan))
  assert.throws(() => decodeLobby(Uint8Array.of(0xc6, 0x01, 0x00, 0x00, 0x00)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xdd, 0xff, 0xff, 0xff, 0xff)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xdf, 0xff, 0xff, 0xff, 0xff)))
  assert.throws(() => decodeLobby(Uint8Array.of(0xdb, 0x00, 0x00, 0x01, 0x00, 0x61)))
})

test('decodeLobby caps input at 1 MiB and bounds depth', () => {
  const over = new Uint8Array((1 << 20) + 1)
  over[0] = 0xc0
  assert.throws(() => decodeLobby(over))
  let bytes = encode(null)
  for (let i = 0; i < 101; i++) bytes = Uint8Array.of(0x91, ...bytes)
  assert.throws(() => decodeLobby(bytes))
})

test('decodeLobby reads through non-zero byteOffset views', () => {
  const value = {
    kind: 'ok',
    n: -129,
    f: 0.5,
    s: 'привет',
    nest: { a: [true, null] },
  }
  const inner = encode(value)
  const pad = new Uint8Array(5 + inner.length + 4)
  pad.fill(0x7f)
  pad.set(inner, 5)
  const view = pad.subarray(5, 5 + inner.length)
  assert.equal(view.byteOffset, 5)
  assert.notEqual(view.buffer.byteLength, view.byteLength)
  assert.deepEqual(decodeLobby(view), value)
  assert.deepEqual(decodeLobby(view), decode(view))

  const f32 = new Uint8Array(3 + 5)
  f32[3] = 0xca
  new DataView(f32.buffer).setFloat32(4, 1.25, false)
  assert.equal(decodeLobby(f32.subarray(3)), 1.25)

  const u64 = new Uint8Array(2 + 9)
  u64.set([0xcf, 0, 0, 0, 0, 0, 0, 0x01, 0x00], 2)
  assert.equal(decodeLobby(u64.subarray(2)), 256)

  const i64 = new Uint8Array(1 + 9)
  i64.set([0xd3, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff], 1)
  assert.equal(decodeLobby(i64.subarray(1)), -1)
})

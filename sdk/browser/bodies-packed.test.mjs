import test from 'node:test'
import assert from 'node:assert/strict'
import { decodeBodyFrame, bodyStream } from './bodies.js'

const FLAG_CONTACT = 0x01
const FLAG_SUPPORTED = 0x02
const FLAG_SLEEPING = 0x04
const FLAG_OWNER = 0x08
const FLAG_LINEAR = 0x10
const FLAG_ANGULAR = 0x20

function packFrame(frame) {
  const bodies = frame.bodies
  let size = 26
  const flagsList = []
  for (const b of bodies) {
    let flags = 0
    if (b.contact) flags |= FLAG_CONTACT
    if (b.supported) flags |= FLAG_SUPPORTED
    if (b.sleeping) flags |= FLAG_SLEEPING
    if (b.owner !== null && b.owner !== undefined) flags |= FLAG_OWNER
    const lin = b.linearVelocity ?? [0, 0, 0]
    const ang = b.angularVelocity ?? [0, 0, 0]
    if (lin[0] !== 0 || lin[1] !== 0 || lin[2] !== 0) flags |= FLAG_LINEAR
    if (ang[0] !== 0 || ang[1] !== 0 || ang[2] !== 0) flags |= FLAG_ANGULAR
    flagsList.push(flags)
    size += 5 + ((flags & FLAG_OWNER) ? 4 : 0) + 28
      + ((flags & FLAG_LINEAR) ? 12 : 0) + ((flags & FLAG_ANGULAR) ? 12 : 0)
  }
  const buf = new Uint8Array(size)
  const dv = new DataView(buf.buffer)
  let o = 0
  dv.setUint32(o, frame.generation, true); o += 4
  dv.setUint32(o, frame.sequence, true); o += 4
  dv.setBigUint64(o, BigInt(frame.tick), true); o += 8
  dv.setBigUint64(o, BigInt(frame.timeMs), true); o += 8
  dv.setUint16(o, bodies.length, true); o += 2
  for (let i = 0; i < bodies.length; i++) {
    const b = bodies[i]
    const flags = flagsList[i]
    dv.setUint32(o, b.id, true); o += 4
    buf[o++] = flags
    if (flags & FLAG_OWNER) {
      dv.setUint32(o, b.owner, true); o += 4
    }
    for (const n of b.position) { dv.setFloat32(o, n, true); o += 4 }
    for (const n of b.rotation) { dv.setFloat32(o, n, true); o += 4 }
    if (flags & FLAG_LINEAR) {
      for (const n of b.linearVelocity) { dv.setFloat32(o, n, true); o += 4 }
    }
    if (flags & FLAG_ANGULAR) {
      for (const n of b.angularVelocity) { dv.setFloat32(o, n, true); o += 4 }
    }
  }
  return buf
}

const fixture = {
  generation: 1,
  sequence: 1,
  tick: 60,
  timeMs: 1000,
  bodies: [{
    id: 42,
    owner: null,
    contact: false,
    supported: true,
    sleeping: false,
    position: [1, 2, 3],
    rotation: [0, 0, 0, 1],
    linearVelocity: [1, 0, 0],
    angularVelocity: [0, 1, 0],
  }],
}

test('decodeBodyFrame matches shared JSON fixture shape', () => {
  const bytes = packFrame(fixture)
  assert.equal(bytes.byteLength, 83)
  assert.deepEqual(decodeBodyFrame(bytes), fixture)
})

test('decodeBodyFrame omits zero velocities and restores owner flags', () => {
  const frame = {
    generation: 2,
    sequence: 3,
    tick: 10,
    timeMs: 50,
    bodies: [{
      id: 7,
      owner: 9,
      contact: true,
      supported: false,
      sleeping: true,
      position: [0, 1, 0],
      rotation: [0, 0, 0, 1],
      linearVelocity: [0, 0, 0],
      angularVelocity: [0, 0, 0],
    }],
  }
  const bytes = packFrame(frame)
  assert.equal(bytes.byteLength, 26 + 5 + 4 + 28)
  assert.equal(bytes[30] & FLAG_OWNER, FLAG_OWNER)
  assert.equal(bytes[30] & (FLAG_LINEAR | FLAG_ANGULAR), 0)
  assert.deepEqual(decodeBodyFrame(bytes), frame)
})

test('decodeBodyFrame accepts Uint8Array subviews and feeds bodyStream', () => {
  const packed = packFrame(fixture)
  const outer = new Uint8Array(8 + packed.length)
  outer.set(packed, 4)
  const view = outer.subarray(4, 4 + packed.length)
  const decoded = decodeBodyFrame(view)
  assert.deepEqual(decoded, fixture)
  const stream = bodyStream(1, 2)
  assert.ok(stream.accept(decoded, 3000))
  assert.equal(stream.sample(42, 1000).id, 42)
})

test('decodeBodyFrame rejects malformed input before accepting budget overflow', () => {
  assert.throws(() => decodeBodyFrame(packFrame(fixture), 0))

  const two = {
    ...fixture,
    bodies: [
      fixture.bodies[0],
      { ...fixture.bodies[0], id: 99, linearVelocity: [0, 0, 0], angularVelocity: [0, 0, 0] },
    ],
  }
  const badDup = packFrame(two)
  // First body is 57 bytes after the 26-byte header; overwrite second id → duplicate 42.
  new DataView(badDup.buffer, badDup.byteOffset).setUint32(83, 42, true)
  assert.throws(() => decodeBodyFrame(badDup, 8))

  assert.throws(() => decodeBodyFrame(packFrame(fixture).subarray(0, 40)))
  const packed = packFrame(fixture)
  const trailing = new Uint8Array(packed.length + 1)
  trailing.set(packed)
  assert.throws(() => decodeBodyFrame(trailing))

  const reserved = packFrame(fixture)
  reserved[30] |= 0x40
  assert.throws(() => decodeBodyFrame(reserved))

  const unsafe = packFrame(fixture)
  new DataView(unsafe.buffer).setBigUint64(8, BigInt(Number.MAX_SAFE_INTEGER) + BigInt(1), true)
  assert.throws(() => decodeBodyFrame(unsafe))

  const nanPos = packFrame(fixture)
  new DataView(nanPos.buffer).setFloat32(31, NaN, true)
  assert.throws(() => decodeBodyFrame(nanPos))

  assert.throws(() => decodeBodyFrame(packFrame({
    ...fixture,
    bodies: [{
      ...fixture.bodies[0],
      rotation: [0, 0, 0, 0],
      linearVelocity: [0, 0, 0],
      angularVelocity: [0, 0, 0],
    }],
  })))

  assert.throws(() => decodeBodyFrame(new Uint8Array(0)))
  assert.throws(() => decodeBodyFrame({}))
  assert.throws(() => decodeBodyFrame(packFrame(fixture), -1))
})

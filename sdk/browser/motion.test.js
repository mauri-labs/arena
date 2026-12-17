import test from 'node:test'
import assert from 'node:assert/strict'
import {motionReader, predictionJournal} from './motion.js'

const HEX = {
  LIST_YAW: '04030201080706050c0b0a09000100014d',
  ALL_YAW: '04030201080706050c0b0a090201014d',
  SIGNED_LIST: '0100000002000000030000000002000130f6fe8009',
}

function bytes(hex) {
  const out = new Uint8Array(hex.length / 2)
  for (let i = 0; i < out.length; i++) out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16)
  return out
}

function view(hex) {
  const b = bytes(hex)
  return new DataView(b.buffer, b.byteOffset, b.byteLength)
}

test('motionReader decodes interop list yaw and advances tick', () => {
  const m = motionReader(8)
  const baseline = [
    [100, 200, 50],
    [300, 400, 60],
  ]
  assert.ok(m.reset(0x01020304, 0x05060708, baseline))
  const visits = []
  assert.ok(m.read(view(HEX.LIST_YAW), (slot, x, z, yaw) => visits.push({ slot, x, z, yaw })))
  assert.deepEqual(visits, [
    { slot: 0, x: 1, z: 2, yaw: (77 * Math.PI) / 128 },
  ])
  assert.equal(m.read(view(HEX.LIST_YAW), () => {}), false)
})

test('motionReader rejects roster or base mismatch and malformed tags without mutating state', () => {
  const m = motionReader(4)
  const baseline = [
    [100, 200, 50],
    [300, 400, 60],
  ]
  assert.ok(m.reset(0x01020304, 0x05060708, baseline))
  assert.equal(m.read(view(HEX.LIST_YAW), () => {}), true)
  assert.equal(m.reset(99, 0x05060708, baseline), true)
  assert.equal(m.read(view(HEX.LIST_YAW), () => {}), false)
  assert.ok(m.reset(0x01020304, 0x05060708, baseline))
  assert.equal(m.read(view(HEX.LIST_YAW), () => {}), true)
  assert.equal(m.reset(0x01020304, 0xdeadbeef, baseline), true)
  assert.equal(m.read(view(HEX.LIST_YAW), () => {}), false)
  const visits = []
  assert.ok(m.reset(1, 2, [[0, 0, 0], [0, 0, 0]]))
  const bad = bytes('0100000002000000030000000002000130f60509')
  assert.equal(m.read(new DataView(bad.buffer, bad.byteOffset, bad.byteLength), () => {}), false)
  assert.equal(m.read(view(HEX.SIGNED_LIST), (s, x, z, y) => visits.push([s, x, z, y])), true)
  assert.deepEqual(visits[0], [0, 0.12, -0.05, 0])
})

test('motionReader emits metres and radians for ALL and requires reset', () => {
  const m = motionReader(2)
  assert.equal(m.read(view(HEX.ALL_YAW), () => {}), false)
  assert.ok(m.reset(0x01020304, 0x05060708, [[100, 200, 50]]))
  let yaw
  assert.ok(m.read(view(HEX.ALL_YAW), (_, x, z, y) => { yaw = y; assert.equal(x, 1); assert.equal(z, 2) }))
  assert.ok(Math.abs(yaw - (77 * Math.PI) / 128) < 1e-9)
})

test('motionReader reset validates capacity and i24 poses', () => {
  const m = motionReader(1)
  assert.equal(m.reset(0, 0, []), false)
  assert.equal(m.reset(0, 0, [[0, 0, 0], [0, 0, 0]]), false)
  assert.equal(m.reset(0, 0, [[1 << 23, 0, 0]]), false)
  assert.ok(m.reset(1, 0, [[0, 0, 0]]))
})

test('motionReader skips visit and tick when quantization is unchanged', () => {
  const m = motionReader(2)
  assert.ok(m.reset(0x01020304, 0x05060708, [[100, 200, 77], [300, 400, 60]]))
  const visits = []
  assert.ok(m.read(view(HEX.LIST_YAW), (slot) => visits.push(slot)))
  assert.deepEqual(visits, [])
  // Base tick unchanged, so the same packet remains readable.
  assert.ok(m.read(view(HEX.LIST_YAW), () => {}))
})

test('motionReader reset copies rows; rejected masks leave state intact', () => {
  const m = motionReader(4)
  const row = [100, 200, 50]
  const rows = [row, [300, 400, 60]]
  assert.ok(m.reset(0x01020304, 0x05060708, rows))
  row[0] = 999
  rows[1][2] = 1

  const reserved = bytes(HEX.LIST_YAW)
  reserved[12] |= 0x08
  assert.equal(m.read(new DataView(reserved.buffer, reserved.byteOffset, reserved.byteLength), () => {
    assert.fail('visit')
  }), false)

  const badAddr = bytes(HEX.LIST_YAW)
  badAddr[12] = (badAddr[12] & ~0x03) | 0x03
  assert.equal(m.read(new DataView(badAddr.buffer, badAddr.byteOffset, badAddr.byteLength), () => {
    assert.fail('visit')
  }), false)

  // Copied baseline (not caller-mutated rows) still decodes after mask rejects.
  const visits = []
  assert.ok(m.read(view(HEX.LIST_YAW), (slot, x, z, yaw) => visits.push({ slot, x, z, yaw })))
  assert.deepEqual(visits, [{ slot: 0, x: 1, z: 2, yaw: (77 * Math.PI) / 128 }])

  // rosterLen=2 → one bitmap byte; pad bits 2..7 must be clear.
  const badPad = bytes('040302010c0b0a0909080706010105')
  assert.ok(m.reset(0x01020304, 0x090a0b0c, [[100, 200, 50], [300, 400, 60]]))
  assert.equal(m.read(new DataView(badPad.buffer, badPad.byteOffset, badPad.byteLength), () => {
    assert.fail('visit')
  }), false)
})

test('motionReader commit is atomic across a throwing visitor', () => {
  const m = motionReader(2)
  assert.ok(m.reset(0x01020304, 0x05060708, [[100, 200, 50]]))
  assert.throws(() => m.read(view(HEX.ALL_YAW), () => { throw Error('visit') }))
  // Tick/base unchanged after the throw, so the packet still applies once.
  const visits = []
  assert.ok(m.read(view(HEX.ALL_YAW), (slot, x, z, yaw) => visits.push({ slot, x, z, yaw })))
  assert.deepEqual(visits, [{ slot: 0, x: 1, z: 2, yaw: (77 * Math.PI) / 128 }])
})

test('partial confirmations replay only outstanding input and keep the unsent tail',()=>{
  const j=predictionJournal(3),add=(s,i)=>s+i
  for(const i of [1,2,3])assert.ok(j.append(i))
  assert.equal(j.append(4),false)
  assert.deepEqual(j.batch(2),{first:1,inputs:[1,2]})
  assert.equal(j.reconcile(1,10,add),15)
  assert.equal(j.reconcile(0,100,add),undefined)
  assert.ok(j.append(4))
  assert.deepEqual(j.batch(2),{first:2,inputs:[2,3]})
  assert.equal(j.reconcile(4,19,add),19)
  assert.equal(j.pending,0)
})
test('failed replay or impossible ack leaves the journal intact',()=>{
  const j=predictionJournal(2)
  j.append(1);j.append(2)
  assert.throws(()=>j.reconcile(3,0,()=>0))
  assert.throws(()=>j.reconcile(1,0,()=>{throw Error('missing terrain')}))
  assert.deepEqual(j.batch(2),{first:1,inputs:[1,2]})
})

test('wrapped append, batch and ack keep order without losing the unacked tail',()=>{
  const j=predictionJournal(4),add=(s,i)=>s+i
  for(const i of [10,20,30,40])assert.ok(j.append(i))
  assert.equal(j.reconcile(2,0,add),70)
  assert.equal(j.ack,2)
  assert.equal(j.pending,2)
  assert.ok(j.append(50))
  assert.ok(j.append(60))
  assert.equal(j.append(70),false)
  assert.deepEqual(j.batch(3),{first:3,inputs:[30,40,50]})
  assert.deepEqual(j.batch(10),{first:3,inputs:[30,40,50,60]})
  assert.equal(j.reconcile(5,100,add),160)
  assert.equal(j.pending,1)
  assert.deepEqual(j.batch(1),{first:6,inputs:[60]})
  assert.equal(j.reconcile(6,160,add),160)
  assert.equal(j.pending,0)
})

test('throwing replay after wrap leaves head and unacked commands untouched',()=>{
  const j=predictionJournal(3)
  j.append('a');j.append('b');j.append('c')
  assert.equal(j.reconcile(1,'',(s,i)=>s+i),'bc')
  assert.ok(j.append('d'))
  assert.throws(()=>j.reconcile(3,'',(s,i)=>{
    if(i==='d')throw Error('boom')
    return s+i
  }))
  assert.equal(j.ack,1)
  assert.equal(j.pending,3)
  assert.deepEqual(j.batch(3),{first:2,inputs:['b','c','d']})
})

test('stale and invalid confirmations do not drop pending inputs',()=>{
  const j=predictionJournal(3),add=(s,i)=>s+i
  j.append(1);j.append(2)
  assert.throws(()=>j.reconcile(-1,0,add))
  assert.throws(()=>j.reconcile(1.5,0,add))
  assert.throws(()=>j.reconcile(3,0,add))
  assert.deepEqual(j.batch(2),{first:1,inputs:[1,2]})
  assert.equal(j.reconcile(1,0,add),2)
  assert.equal(j.reconcile(0,0,add),undefined)
  assert.deepEqual(j.batch(1),{first:2,inputs:[2]})
  assert.equal(j.pending,1)
})

test('repeated snapshots with the same ack re-predict without consuming inputs',()=>{
  const j=predictionJournal(3),add=(s,i)=>s+i
  j.append(2);j.append(5)
  assert.equal(j.reconcile(0,10,add),17)
  assert.equal(j.reconcile(0,10,add),17)
  assert.equal(j.ack,0)
  assert.equal(j.pending,2)
  assert.equal(j.reconcile(2,10,add),10)
  assert.equal(j.pending,0)
})

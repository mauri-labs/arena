import test from 'node:test'
import assert from 'node:assert/strict'
import {sampleBody} from './bodies.js'

const identity = [0, 0, 0, 1]

function body(partial = {}) {
  return {
    tick: 1,
    timeMs: 1000,
    owner: null,
    contact: false,
    sleeping: false,
    supported: true,
    position: [0, 0, 0],
    rotation: identity.slice(),
    linearVelocity: [0, 0, 0],
    angularVelocity: [0, 0, 0],
    ...partial,
    position: (partial.position ?? [0, 0, 0]).slice(),
    rotation: (partial.rotation ?? identity).slice(),
    linearVelocity: (partial.linearVelocity ?? [0, 0, 0]).slice(),
    angularVelocity: (partial.angularVelocity ?? [0, 0, 0]).slice(),
  }
}

function approx(a, b, eps = 1e-6) {
  assert.equal(a.length, b.length)
  for (let i = 0; i < a.length; i++) assert.ok(Math.abs(a[i] - b[i]) < eps, `${a[i]} !~ ${b[i]}`)
}

test('interpolates vectors and shortest quaternion between snapshots', () => {
  const a = body({
    tick: 1,
    timeMs: 0,
    position: [0, 0, 0],
    linearVelocity: [0, 0, 0],
    angularVelocity: [0, 0, 0],
    rotation: [0, 0, 0, 1],
  })
  const b = body({
    tick: 2,
    timeMs: 100,
    position: [10, 0, 0],
    linearVelocity: [2, 0, 0],
    angularVelocity: [0, 1, 0],
    // Same orientation via opposite quaternion — shortest path stays near identity
    rotation: [0, 0, 0, -1],
  })
  const mid = sampleBody(a, b, 50)
  assert.equal(mid.timeMs, 50)
  assert.equal(mid.tick, 1)
  approx(mid.position, [5, 0, 0])
  approx(mid.linearVelocity, [1, 0, 0])
  approx(mid.angularVelocity, [0, 0.5, 0])
  approx(mid.rotation, [0, 0, 0, 1])
  assert.equal(a.position[0], 0)
  assert.equal(b.position[0], 10)
  assert.equal(b.rotation[3], -1)
})

test('does not blend across owner changes', () => {
  const a = body({tick: 1, timeMs: 0, owner: null, position: [0, 0, 0]})
  const b = body({tick: 2, timeMs: 100, owner: 7, position: [10, 0, 0]})
  approx(sampleBody(a, b, 50).position, [0, 0, 0])
  assert.equal(sampleBody(a, b, 50).owner, null)
  approx(sampleBody(a, b, 100).position, [10, 0, 0])
  assert.equal(sampleBody(a, b, 100).owner, 7)
  approx(sampleBody(a, b, 40).position, [0, 0, 0])
})

test('extrapolates up to 100ms with angular velocity only on trustworthy free motion', () => {
  const a = body({
    tick: 1,
    timeMs: 0,
    owner: null,
    contact: false,
    supported: true,
    position: [0, 0, 0],
    linearVelocity: [10, 0, 0],
    angularVelocity: [0, Math.PI, 0],
    rotation: [0, 0, 0, 1],
  })
  const b = body({
    tick: 2,
    timeMs: 50,
    owner: null,
    contact: false,
    supported: true,
    position: [0.5, 0, 0],
    linearVelocity: [10, 0, 0],
    angularVelocity: [0, Math.PI, 0],
    rotation: [0, 0, 0, 1],
  })
  const free = sampleBody(a, b, 100)
  assert.equal(free.timeMs, 100)
  approx(free.position, [1, 0, 0])
  // 50ms at π rad/s about Y from identity → q ≈ (0, sin(π/40), 0, cos(π/40))
  const half = (Math.PI * 0.05) / 2
  approx(free.rotation, [0, Math.sin(half), 0, Math.cos(half)], 1e-5)

  const capped = sampleBody(a, b, 200)
  assert.equal(capped.timeMs, 150)
  approx(capped.position, [1.5, 0, 0])

  const held = body({
    tick: 2,
    timeMs: 50,
    owner: 3,
    contact: false,
    supported: true,
    position: [0.5, 0, 0],
    linearVelocity: [10, 0, 0],
    angularVelocity: [0, Math.PI, 0],
    rotation: [0, 0, 0, 1],
  })
  const owned = sampleBody(a, held, 100)
  approx(owned.position, [0.5, 0, 0])
  approx(owned.rotation, [0, 0, 0, 1])

  const contacted = body({
    ...b,
    contact: true,
    position: [0.5, 0, 0],
    rotation: [0, 0, 0, 1],
  })
  const stuck = sampleBody(a, contacted, 100)
  approx(stuck.position, [0.5, 0, 0])
  approx(stuck.rotation, [0, 0, 0, 1])

  const unsupported = body({...b, supported: false})
  approx(sampleBody(a, unsupported, 100).position, [0.5, 0, 0])

  const transition = body({...b, contact: true, supported: true})
  const before = body({...a, contact: false, supported: true})
  approx(sampleBody(before, transition, 100).position, transition.position)
})

test('holds before the earlier snapshot and rejects invalid input', () => {
  const a = body({tick: 1, timeMs: 100, position: [1, 2, 3]})
  const b = body({tick: 2, timeMs: 200, position: [4, 5, 6]})
  approx(sampleBody(a, b, 50).position, [1, 2, 3])
  assert.equal(sampleBody(a, b, 50).tick, 1)

  assert.throws(() => sampleBody(null, b, 150))
  assert.throws(() => sampleBody(a, b, NaN))
  assert.throws(() => sampleBody(body({rotation: [0, 0, 0, 0]}), b, 150))
  assert.throws(() => sampleBody(body({position: [1, 2]}), b, 150))
  for (const owner of [{id:1}, '1', -1, 2**32]) {
    assert.throws(() => sampleBody(body({owner}), b, 150))
  }
  assert.throws(() => sampleBody(body({contact: 0}), b, 150))
})

import {bodyStream} from './bodies.js'
import {readFileSync} from 'node:fs'
test('Rust frame, tick spacing, stale session, removal and atomic validation',()=>{
  const a=JSON.parse(readFileSync(new URL('body-frame.json',import.meta.url)))
  const stream=bodyStream(1,2)
  assert.ok(stream.accept(a,3000))
  const b={...a,sequence:2,tick:66,timeMs:1100,bodies:[{...a.bodies[0],position:[2,2,3]}]}
  assert.throws(()=>stream.accept({...b,bodies:[...b.bodies,...b.bodies]},3100))
  assert.ok(stream.accept(b,3100))
  assert.equal(stream.delayMs(),100)
  assert.equal(stream.sample(42,1050).id,42)
  assert.equal(stream.sample(42,1500).id,42)
  assert.throws(()=>sampleBody(body({id:1}),body({id:2}),1000))
  assert.equal(stream.sample(42,1050).position[0],1.5)
  assert.equal(stream.sample(42,1500).position[0],2.1)
  assert.equal(stream.accept(a,3200),false)
  assert.ok(stream.accept({...a,sequence:3,tick:72,timeMs:1200,bodies:[]},3200))
  assert.equal(stream.sample(42,1150),undefined)
  stream.reset(2)
  assert.equal(stream.accept(a,3300),false)
})

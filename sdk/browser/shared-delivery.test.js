import test from 'node:test'
import assert from 'node:assert/strict'
import {createSharedDelivery} from './shared-delivery.js'

function clock(start = 20) {
  let t = start
  return {now: () => t, set: v => { t = v }, add: n => { t += n }}
}
function snap(over = {}) {
  return {kind: 'spectator', hops: 0, scope: 'demo-1', generation: 1, revision: 1,
    issued: 20, expiry: 40, bytes: Uint8Array.of(7, 8, 9), ...over}
}
const hop = (over = {}) => snap({hops: 1, ...over})
function make(over = {}) {
  const time = over.time || clock(), recoveries = []
  const d = createSharedDelivery({
    verify: over.verify || (() => true), authorize: over.authorize || (() => true),
    now: time.now, recover: r => recoveries.push(r),
    maxBytes: over.maxBytes || 8, maxFanout: over.maxFanout || 4,
    maxWindowBytes: over.maxWindowBytes || 24, windowMs: over.windowMs || 10,
    schedule: over.schedule, cancel: over.cancel,
  })
  return {d, time, recoveries}
}
function armed(over = {}) {
  const env = make(over), got = []
  env.d.bind('c', p => got.push(p))
  assert.equal(env.d.grant({scope: 'demo-1', generation: 1, sinks: ['c'], expiry: 50}), true)
  return {...env, got}
}

test('forward copies bounded bytes one hop to prebound sinks', () => {
  const {d, got} = armed(), src = Uint8Array.of(1, 2, 3)
  assert.deepEqual(d.forward(snap({bytes: src})), {ok: true, hops: 1, sinks: 1})
  src[0] = 9
  assert.equal(got[0].hops, 1)
  assert.deepEqual([...got[0].bytes], [1, 2, 3])
  const rx = make()
  rx.d.grant({scope: 'demo-1', generation: 1, expiry: 50})
  const acc = rx.d.accept(got[0])
  assert.equal(acc.ok, true)
  assert.deepEqual([...acc.bytes], [1, 2, 3])
})

test('forward and receive reject unverified, unauthorized, expired, replay, scope, generation, revoke', () => {
  for (const [over, reason] of [[{verify: () => false}, 'unverified'], [{authorize: () => false}, 'unauthorized']]) {
    const {d} = armed(over)
    assert.equal(d.forward(snap()).reason, reason)
    const rx = make(over)
    rx.d.grant({scope: 'demo-1', generation: 1, expiry: 50})
    assert.equal(rx.d.accept(hop()).reason, reason)
  }
  const {d, got} = armed()
  assert.equal(d.forward(snap({expiry: 20})).reason, 'expired')
  assert.equal(d.forward(snap({scope: 'other'})).reason, 'scope')
  assert.equal(d.forward(snap({generation: 2})).reason, 'generation')
  assert.equal(d.forward(snap({hops: 1})).reason, 'hop')
  assert.equal(d.forward(snap({kind: 'private'})).reason, 'forbidden')
  assert.equal(d.forward(snap({bytes: new Uint8Array(9)})).reason, 'bytes')
  assert.equal(d.forward(snap()).ok, true)
  assert.equal(d.forward(snap()).reason, 'replay')
  d.revoke()
  assert.equal(d.forward(snap({revision: 2})).reason, 'revoked')
  assert.equal(got.length, 1)
  const rx = make()
  rx.d.grant({scope: 'demo-1', generation: 1, expiry: 50})
  assert.equal(rx.d.accept(hop({hops: 0})).reason, 'hop')
  assert.equal(rx.d.accept(hop({scope: 'other'})).reason, 'scope')
  assert.equal(rx.d.accept(hop({generation: 2})).reason, 'generation')
  assert.equal(rx.d.accept(hop()).ok, true)
  assert.equal(rx.d.accept(hop()).reason, 'replay')
  rx.d.revoke()
  assert.equal(rx.d.accept(hop({revision: 2})).reason, 'revoked')
  const late = armed()
  late.time.set(50)
  assert.equal(late.d.forward(snap({issued: 40, expiry: 60})).reason, 'expired')
})

test('grant fanout stays on prebound sinks and respects byte/time rates', () => {
  const {d} = make({maxFanout: 2, maxWindowBytes: 6, windowMs: 10})
  const a = [], b = [], ids = ['a', 'b']
  assert.equal(d.bind('a', p => a.push(p)), true)
  assert.equal(d.bind('b', p => b.push(p)), true)
  assert.equal(d.bind('c', () => {}), false)
  assert.equal(d.grant({scope: 'demo-1', generation: 1, sinks: ['a', 'missing'], expiry: 50}), false)
  assert.equal(d.grant({scope: 'demo-1', generation: 1, sinks: ids, expiry: 50}), true)
  ids[0] = 'c'
  assert.equal(d.forward(snap({bytes: Uint8Array.of(1, 2, 3, 4)})).reason, 'rate')
  assert.equal(d.forward(snap({bytes: Uint8Array.of(1)})).ok, true)
  assert.equal(a.length + b.length, 2)
  assert.equal(d.forward(snap({revision: 2, bytes: Uint8Array.of(2, 3, 4)})).reason, 'rate')
  const later = make({maxWindowBytes: 6, windowMs: 10})
  later.d.bind('c', () => {})
  later.d.grant({scope: 'demo-1', generation: 1, sinks: ['c'], expiry: 50})
  assert.equal(later.d.forward(snap({bytes: Uint8Array.of(1, 2, 3, 4, 5, 6)})).ok, true)
  assert.equal(later.d.forward(snap({revision: 2, bytes: Uint8Array.of(1)})).reason, 'rate')
  later.time.add(10)
  assert.equal(later.d.forward(snap({revision: 2, issued: 30, bytes: Uint8Array.of(1)})).ok, true)
})

test('pressure and stall trigger dedicated recovery and stop relay delivery', () => {
  const p = armed()
  p.d.pressure()
  assert.deepEqual(p.recoveries, ['pressure'])
  assert.equal(p.d.forward(snap()).reason, 'recover')
  const s = make()
  s.d.bind('c', () => false)
  s.d.grant({scope: 'demo-1', generation: 1, sinks: ['c'], expiry: 50})
  assert.equal(s.d.forward(snap()).reason, 'stall')
  assert.deepEqual(s.recoveries, ['stall'])
  assert.equal(s.d.forward(snap({revision: 2})).reason, 'recover')
  const r = make(), seen = []
  r.d.bind('a', () => { r.d.revoke(); seen.push('a') })
  r.d.bind('b', () => seen.push('b'))
  r.d.grant({scope: 'demo-1', generation: 1, sinks: ['a', 'b'], expiry: 50})
  assert.equal(r.d.forward(snap()).reason, 'revoked')
  assert.deepEqual(seen, ['a'])
})
test('grant expiry is a one-shot deadline', () => {
  let fire, delay
  const {d} = armed({schedule: (fn, ms) => { fire = fn; delay = ms; return 1 }, cancel() {}})
  assert.equal(delay, 30)
  fire()
  assert.equal(d.forward(snap()).reason, 'expired')
})

test('live sink cannot be swapped and a new grant cannot replay old public frames', () => {
  const {d} = armed()
  assert.equal(d.bind('c', () => {}), false)
  assert.equal(d.forward(snap()).ok, true)
  d.revoke()
  assert.equal(d.grant({scope:'demo-1',generation:1,expiry:50,sinks:['c']}), true)
  assert.equal(d.forward(snap()).reason,'replay')
  assert.equal(d.grant({scope:'demo-1',generation:2,expiry:50,sinks:['c']}), true)
  assert.equal(d.grant({scope:'demo-1',generation:1,expiry:50,sinks:['c']}), false)
  assert.equal(d.forward(snap({generation:2})).ok, true)
})

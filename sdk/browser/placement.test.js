import test from 'node:test'
import assert from 'node:assert/strict'
import {choosePlacement, measureTicks} from './placement.js'

const playerOk = {
  mode: 'player',
  ranked: false,
  hidden: false,
  official: false,
  distributable: true,
  consent: true,
  foreground: true,
  compatible: true,
  peerAvailable: true,
  dedicatedAvailable: true,
  relayRequired: false,
  relayAvailable: false,
  allowDedicatedFallback: false,
}

function place(overrides) {
  return choosePlacement({...playerOk, ...overrides})
}

test('choosePlacement is deterministic and returns only mode and reason', () => {
  const a = choosePlacement(playerOk)
  const b = choosePlacement({...playerOk})
  assert.deepEqual(a, b)
  assert.deepEqual(Object.keys(a).sort(), ['mode', 'reason'])
  assert.equal(typeof a.reason, 'string')
})

test('missing or unknown mode fails closed', () => {
  assert.deepEqual(choosePlacement(), {mode: 'unavailable', reason: 'unknown-mode'})
  assert.deepEqual(choosePlacement(null), {mode: 'unavailable', reason: 'unknown-mode'})
  assert.deepEqual(choosePlacement({}), {mode: 'unavailable', reason: 'unknown-mode'})
  assert.deepEqual(place({mode: 'auto-host'}), {mode: 'unavailable', reason: 'unknown-mode'})
})

test('player placement requires explicit opt-in flags', () => {
  assert.deepEqual(place({}), {mode: 'player', reason: 'player'})
  assert.deepEqual(place({consent: true}), {mode: 'player', reason: 'player'})
})

const playerDenials = [
  [{compatible: false}, 'incompatible'],
  [{compatible: undefined}, 'incompatible'],
  [{compatible: 1}, 'incompatible'],
  [{ranked: true}, 'ranked'],
  [{ranked: undefined}, 'ranked'],
  [{ranked: null}, 'ranked'],
  [{hidden: true}, 'hidden'],
  [{hidden: undefined}, 'hidden'],
  [{official: true}, 'official'],
  [{official: undefined}, 'official'],
  [{distributable: false}, 'not-distributable'],
  [{distributable: undefined}, 'not-distributable'],
  [{consent: false}, 'no-consent'],
  [{consent: undefined}, 'no-consent'],
  [{foreground: false}, 'background'],
  [{foreground: undefined}, 'background'],
  [{peerAvailable: false}, 'no-peer'],
  [{peerAvailable: undefined}, 'no-peer'],
  [{relayRequired: true, relayAvailable: false}, 'relay-required'],
  [{relayRequired: true, relayAvailable: undefined}, 'relay-required'],
  [{relayRequired: undefined}, 'relay-policy'],
  [{relayRequired: 'yes'}, 'relay-policy'],
]

test('player policy matrix fails closed on each missing or unsafe flag', () => {
  for (const [overrides, reason] of playerDenials) {
    assert.deepEqual(place(overrides), {mode: 'unavailable', reason}, JSON.stringify(overrides))
  }
})

test('ranked, hidden information and official results deny player placement', () => {
  assert.equal(place({ranked: true}).mode, 'unavailable')
  assert.equal(place({hidden: true}).mode, 'unavailable')
  assert.equal(place({official: true}).mode, 'unavailable')
  assert.equal(place({ranked: true, allowDedicatedFallback: true}).mode, 'dedicated')
  assert.equal(place({hidden: true, consent: true, distributable: true}).mode, 'unavailable')
})

test('player denials fall back to dedicated only when explicitly allowed and available', () => {
  assert.deepEqual(
    place({consent: false, allowDedicatedFallback: true}),
    {mode: 'dedicated', reason: 'no-consent'},
  )
  assert.deepEqual(
    place({consent: false, allowDedicatedFallback: true, dedicatedAvailable: false}),
    {mode: 'unavailable', reason: 'no-dedicated'},
  )
  assert.deepEqual(
    place({consent: false, allowDedicatedFallback: false, dedicatedAvailable: true}),
    {mode: 'unavailable', reason: 'no-consent'},
  )
  assert.deepEqual(
    place({ranked: true, allowDedicatedFallback: true, dedicatedAvailable: true}),
    {mode: 'dedicated', reason: 'ranked'},
  )
})

test('relay-only privacy never selects player without a relay', () => {
  assert.deepEqual(
    place({relayRequired: true, relayAvailable: true}),
    {mode: 'player', reason: 'player'},
  )
  assert.deepEqual(
    place({relayRequired: true, relayAvailable: false}),
    {mode: 'unavailable', reason: 'relay-required'},
  )
})

test('dedicated is the trusted baseline when requested and available', () => {
  assert.deepEqual(place({mode: 'dedicated', ranked: true, hidden: true, official: true}), {
    mode: 'dedicated',
    reason: 'dedicated',
  })
  assert.deepEqual(place({mode: 'dedicated', dedicatedAvailable: false}), {
    mode: 'unavailable',
    reason: 'no-dedicated',
  })
  assert.deepEqual(place({mode: 'dedicated', compatible: false}), {
    mode: 'unavailable',
    reason: 'incompatible',
  })
  assert.deepEqual(place({mode: 'dedicated', peerAvailable: false, consent: false}), {
    mode: 'dedicated',
    reason: 'dedicated',
  })
})

test('auto chooses player only when fully eligible, otherwise dedicated or unavailable', () => {
  assert.deepEqual(place({mode: 'auto'}), {mode: 'player', reason: 'player'})
  assert.deepEqual(place({mode: 'auto', ranked: true}), {mode: 'dedicated', reason: 'ranked'})
  assert.deepEqual(place({mode: 'auto', hidden: true}), {mode: 'dedicated', reason: 'hidden'})
  assert.deepEqual(place({mode: 'auto', official: true}), {mode: 'dedicated', reason: 'official'})
  assert.deepEqual(place({mode: 'auto', consent: false}), {mode: 'dedicated', reason: 'no-consent'})
  assert.deepEqual(
    place({mode: 'auto', consent: false, dedicatedAvailable: false}),
    {mode: 'unavailable', reason: 'no-dedicated'},
  )
  assert.deepEqual(
    place({mode: 'auto', ranked: true, dedicatedAvailable: false}),
    {mode: 'unavailable', reason: 'no-dedicated'},
  )
  assert.deepEqual(place({mode: 'auto', compatible: false}), {
    mode: 'unavailable',
    reason: 'incompatible',
  })
})

test('local practice is unranked, unofficial and compatible', () => {
  assert.deepEqual(place({mode: 'local', peerAvailable: false, consent: false}), {
    mode: 'local',
    reason: 'local',
  })
  assert.deepEqual(place({mode: 'local', ranked: true}), {mode: 'unavailable', reason: 'ranked'})
  assert.deepEqual(place({mode: 'local', official: true}), {mode: 'unavailable', reason: 'official'})
  assert.deepEqual(place({mode: 'local', compatible: false}), {
    mode: 'unavailable',
    reason: 'incompatible',
  })
  assert.deepEqual(
    place({mode: 'local', ranked: true, allowDedicatedFallback: true}),
    {mode: 'dedicated', reason: 'ranked'},
  )
})

test('non-boolean capability flags never open player hosting', () => {
  assert.equal(place({consent: 'yes'}).mode, 'unavailable')
  assert.equal(place({foreground: 1}).mode, 'unavailable')
  assert.equal(place({distributable: 'true'}).mode, 'unavailable')
  assert.equal(place({peerAvailable: 1}).mode, 'unavailable')
})

test('measureTicks runs a bounded synthetic fixture without timers', () => {
  const seen = []
  const stats = measureTicks(i => {
    seen.push(i)
    let x = 0
    for (let n = 0; n < 20; n++) x += n
    return x
  })
  assert.equal(stats.count, 120)
  assert.equal(seen.length, 120)
  assert.deepEqual(seen, Array.from({length: 120}, (_, i) => i))
  assert.ok(Number.isFinite(stats.min) && stats.min >= 0)
  assert.ok(stats.min <= stats.p50 && stats.p50 <= stats.p95 && stats.p95 <= stats.p99)
  assert.ok(stats.p99 <= stats.max)
  assert.ok(stats.mean >= stats.min && stats.mean <= stats.max)
  assert.deepEqual(Object.keys(stats).sort(), ['count', 'max', 'mean', 'min', 'p50', 'p95', 'p99'])
})

test('measureTicks caps count at 120 and rejects invalid bounds', () => {
  let calls = 0
  assert.equal(measureTicks(() => { calls++ }, 8).count, 8)
  assert.equal(calls, 8)
  calls = 0
  assert.equal(measureTicks(() => { calls++ }, 1000).count, 120)
  assert.equal(calls, 120)
  assert.equal(measureTicks(() => {}, 0).count, 0)
  assert.equal(measureTicks(() => {}, 1.5).count, 0)
  assert.equal(measureTicks(null).count, 0)
})

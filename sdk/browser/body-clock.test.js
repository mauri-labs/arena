import test from 'node:test'
import assert from 'node:assert/strict'
import {bodyClock} from './body-clock.js'

function steady(clock, n, {tick0 = 1, time0 = 1000, arrival0 = 5000, period = 100, jitter = 0} = {}) {
  for (let i = 0; i < n; i++) {
    const j = typeof jitter === 'function' ? jitter(i) : jitter
    clock.observe(tick0 + i, time0 + i * period, arrival0 + i * period + j)
  }
}

test('defaults to 100ms and reset restores it', () => {
  const c = bodyClock()
  assert.equal(c.delayMs(), 100)
  steady(c, 8, {period: 50})
  assert.ok(c.delayMs() < 100)
  c.reset()
  assert.equal(c.delayMs(), 100)
})

test('ignores invalid values and reordered samples', () => {
  const c = bodyClock()
  c.observe(1, 1000, 5000)
  c.observe(2, 1100, 5100)
  const delay = c.delayMs()

  c.observe(NaN, 1200, 5200)
  c.observe(3, Infinity, 5200)
  c.observe(3, 1200, NaN)
  c.observe(1.5, 1200, 5200)
  c.observe(-1, 1200, 5200)
  c.observe(2, 1200, 5200)
  c.observe(3, 1100, 5200)
  c.observe(3, 1200, 5050)
  assert.equal(c.delayMs(), delay)

  c.observe(3, 1200, 5240)
  assert.notEqual(c.delayMs(), delay)
})

test('tracks actual snapshot period toward the 50–220ms bounds', () => {
  const slow = bodyClock()
  steady(slow, 40, {period: 50})
  assert.ok(slow.delayMs() >= 50)
  assert.ok(slow.delayMs() <= 55)

  const fast = bodyClock()
  steady(fast, 40, {period: 200})
  assert.ok(fast.delayMs() >= 195)
  assert.ok(fast.delayMs() <= 220)

  const wide = bodyClock()
  steady(wide, 40, {period: 300})
  assert.equal(wide.delayMs(), 220)
})

test('arrival jitter raises delay without using RTT', () => {
  const c = bodyClock()
  // Large clock offset between timeMs and arrivalMs must not inflate the buffer.
  steady(c, 5, {time0: 0, arrival0: 10_000, period: 100})
  const baseline = c.delayMs()
  assert.ok(baseline < 120)

  steady(c, 20, {
    tick0: 6,
    time0: 500,
    arrival0: 10_500,
    period: 100,
    jitter: (i) => (i % 2 === 0 ? 40 : -40),
  })
  assert.ok(c.delayMs() > baseline)
  assert.ok(c.delayMs() <= 220)
})

test('missing packets do not inflate delay like a long gap', () => {
  const withGaps = bodyClock()
  withGaps.observe(1, 0, 1000)
  withGaps.observe(2, 100, 1100)
  // Jump three ticks / 300ms of simulation time in one arrival step.
  withGaps.observe(5, 400, 1400)
  const afterMiss = withGaps.delayMs()

  const continuous = bodyClock()
  continuous.observe(1, 0, 1000)
  continuous.observe(2, 100, 1100)
  continuous.observe(3, 200, 1200)
  continuous.observe(4, 300, 1300)
  continuous.observe(5, 400, 1400)
  assert.ok(Math.abs(afterMiss - continuous.delayMs()) < 1)
})

test('resets after a >2s arrival or timeline stall', () => {
  const c = bodyClock()
  steady(c, 10, {period: 50})
  assert.ok(c.delayMs() < 90)

  c.observe(20, 2000, 5000 + 9 * 50 + 2001)
  assert.equal(c.delayMs(), 100)

  steady(c, 10, {tick0: 21, time0: 2100, arrival0: 5000 + 9 * 50 + 2001 + 100, period: 50})
  assert.ok(c.delayMs() < 90)

  c.observe(40, 2100 + 9 * 50 + 2001, 5000 + 9 * 50 + 2001 + 100 + 9 * 50 + 100)
  assert.equal(c.delayMs(), 100)
})

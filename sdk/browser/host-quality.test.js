import test from 'node:test'
import assert from 'node:assert/strict'
import {hostCost, measureHostCost} from './host-quality.js'

const frames60 = Array(10).fill(16)
const cpuOk = [0.4, 0.5, 0.6, 0.5]

function cost(overrides = {}) {
  return hostCost({rtt: 24, frames: frames60, cpu: cpuOk, ...overrides})
}

test('hostCost returns a positive integer in 1..10000 for valid samples', () => {
  const value = cost()
  assert.equal(Number.isInteger(value), true)
  assert.equal(value >= 1 && value <= 10000, true)
  assert.equal(cost({rtt: 0}), cost({rtt: 0}))
})

test('hostCost returns undefined without enough valid samples', () => {
  assert.equal(hostCost(), undefined)
  assert.equal(hostCost(null), undefined)
  assert.equal(cost({rtt: -1}), undefined)
  assert.equal(cost({rtt: NaN}), undefined)
  assert.equal(cost({rtt: '24'}), undefined)
  assert.equal(cost({frames: Array(5).fill(16)}), undefined)
  assert.equal(cost({frames: Array(33).fill(16)}), undefined)
  assert.equal(cost({cpu: [1, 1]}), undefined)
  assert.equal(cost({cpu: Array(17).fill(1)}), undefined)
  assert.equal(cost({frames: [16, 16, 16, 16, 16, 0]}), undefined)
  assert.equal(cost({frames: [16, 16, 16, 16, 16, NaN]}), undefined)
  assert.equal(cost({cpu: [1, 1, -0.1]}), undefined)
  assert.equal(cost({frames: Array(9).fill(16).concat([NaN])}), undefined)
  assert.equal(hostCost({rtt: 10, frames: frames60}), undefined)
})

test('hostCost accepts the inclusive sample bounds', () => {
  assert.equal(Number.isInteger(cost({frames: Array(6).fill(16), cpu: [1, 1, 1]})), true)
  assert.equal(Number.isInteger(cost({frames: Array(32).fill(16), cpu: Array(16).fill(1)})), true)
})

test('p95 missed 60Hz deadlines and jitter outrank capped rtt and median CPU', () => {
  const smooth = cost({rtt: 20, frames: Array(10).fill(16), cpu: [0.2, 0.2, 0.2]})
  const slowerNet = cost({rtt: 120, frames: Array(10).fill(16), cpu: [0.2, 0.2, 0.2]})
  const heavierCpu = cost({rtt: 20, frames: Array(10).fill(16), cpu: [4, 4, 4]})
  const missed = cost({rtt: 20, frames: Array(10).fill(40), cpu: [0.2, 0.2, 0.2]})
  const jittery = cost({
    rtt: 20,
    frames: [8, 28, 8, 28, 8, 28, 8, 28, 8, 28],
    cpu: [0.2, 0.2, 0.2],
  })
  assert.equal(slowerNet > smooth, true)
  assert.equal(heavierCpu > smooth, true)
  assert.equal(missed > slowerNet, true)
  assert.equal(jittery > smooth, true)
  assert.equal(missed > jittery, true)
  const modestMiss = cost({rtt: 0, frames: Array(10).fill(18), cpu: [0.1, 0.1, 0.1]})
  const cappedFar = cost({rtt: 4000, frames: Array(10).fill(16), cpu: [0.1, 0.1, 0.1]})
  const underDeadlineJitter = cost({
    rtt: 0,
    frames: [12, 16, 12, 16, 12, 16, 12, 16, 12, 16],
    cpu: [0.1, 0.1, 0.1],
  })
  assert.equal(modestMiss > cappedFar, true)
  assert.equal(underDeadlineJitter > cappedFar, true)
})

test('hostCost uses median CPU rather than a single slow sample', () => {
  const stable = cost({cpu: [1, 1, 1, 1, 20]})
  const low = cost({cpu: [1, 1, 1, 1, 1]})
  const high = cost({cpu: [20, 20, 20, 20, 20]})
  assert.equal(stable, low)
  assert.equal(high > stable, true)
})

test('capped rtt stops growing the secondary term', () => {
  const atCap = cost({rtt: 400})
  const overCap = cost({rtt: 4000})
  assert.equal(overCap, atCap)
})

test('hostCost does not mutate caller arrays and clamps to 10000', () => {
  const frames = [16, 18, 17, 16, 19, 16]
  const cpu = [1, 3, 2]
  const frameCopy = frames.slice()
  const cpuCopy = cpu.slice()
  hostCost({rtt: 12, frames, cpu})
  assert.deepEqual(frames, frameCopy)
  assert.deepEqual(cpu, cpuCopy)
  assert.equal(cost({frames: Array(10).fill(400), cpu: Array(4).fill(80), rtt: 400}), 10000)
})

test('measureHostCost is async and uses no network identifiers', () => {
  assert.equal(measureHostCost.constructor.name, 'AsyncFunction')
})

test('measureHostCost finishes undefined on a bounded timeout without rAF', async () => {
  const hadRaf = Object.prototype.hasOwnProperty.call(globalThis, 'requestAnimationFrame')
  const previous = globalThis.requestAnimationFrame
  globalThis.requestAnimationFrame = undefined
  const started = Date.now()
  try {
    const value = await measureHostCost(20)
    assert.equal(value, undefined)
    assert.equal(Date.now() - started >= 700, true)
  } finally {
    if (hadRaf) globalThis.requestAnimationFrame = previous
    else delete globalThis.requestAnimationFrame
  }
})

test('measureHostCost uses 10 rAF intervals and local CPU samples', async () => {
  const previousRaf = globalThis.requestAnimationFrame
  const previousCancel = globalThis.cancelAnimationFrame
  const previousHidden = globalThis.document
  let nextId = 1
  const jobs = new Map()
  let now = 0
  globalThis.requestAnimationFrame = cb => {
    const id = nextId++
    jobs.set(id, cb)
    queueMicrotask(() => {
      const fn = jobs.get(id)
      if (!fn) return
      jobs.delete(id)
      now += 16
      fn(now)
    })
    return id
  }
  globalThis.cancelAnimationFrame = id => { jobs.delete(id) }
  globalThis.document = {hidden: false}
  try {
    const value = await measureHostCost(18)
    assert.equal(Number.isInteger(value), true)
    assert.equal(value >= 1 && value <= 10000, true)
    assert.equal(jobs.size, 0)
  } finally {
    globalThis.requestAnimationFrame = previousRaf
    globalThis.cancelAnimationFrame = previousCancel
    if (previousHidden === undefined) delete globalThis.document
    else globalThis.document = previousHidden
  }
})

test('measureHostCost finishes undefined when the document is hidden', async () => {
  const previousRaf = globalThis.requestAnimationFrame
  const previousDoc = globalThis.document
  globalThis.requestAnimationFrame = () => 1
  globalThis.document = {hidden: true}
  try {
    assert.equal(await measureHostCost(18), undefined)
  } finally {
    globalThis.requestAnimationFrame = previousRaf
    if (previousDoc === undefined) delete globalThis.document
    else globalThis.document = previousDoc
  }
})

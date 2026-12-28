// Rank a local player host from admission RTT, display frames and CPU samples.
// Lower cost is better. No device identifiers, requests or polling.

const FRAME_MIN = 6
const FRAME_MAX = 32
const CPU_MIN = 3
const CPU_MAX = 16
const DEADLINE_MS = 1000 / 60 + 1 // tolerate timer quantisation
const RAF_INTERVALS = 10
const CPU_SAMPLES = 8
const MEASURE_MS = 800
const RTT_CAP = 400
const MISS_WEIGHT = 250
const JITTER_WEIGHT = 70
const RTT_DIV = 10
const RTT_TERM_CAP = 40
const CPU_TERM_CAP = 20

function finiteNonNeg(n) {
  return typeof n === 'number' && Number.isFinite(n) && n >= 0
}

function finitePos(n) {
  return typeof n === 'number' && Number.isFinite(n) && n > 0
}

function readSamples(list, min, max, ok) {
  if (!Array.isArray(list) || list.length < min || list.length > max) return null
  for (let i = 0; i < list.length; i++) {
    if (!ok(list[i])) return null
  }
  return list
}

function percentile(sorted, p) {
  const i = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))
  return sorted[i]
}

function median(values) {
  const sorted = values.slice().sort((a, b) => a - b)
  const lo = (sorted.length - 1) >> 1
  const hi = sorted.length >> 1
  return (sorted[lo] + sorted[hi]) / 2
}

function jitterMs(frames) {
  let sum = 0
  for (let i = 1; i < frames.length; i++) sum += Math.abs(frames[i] - frames[i - 1])
  return sum / (frames.length - 1)
}

function hidden() {
  if (typeof document === 'undefined') return false
  return document.hidden === true || document.visibilityState === 'hidden'
}

function hasRaf() {
  return typeof requestAnimationFrame === 'function'
}

let seed = 1
function cpuSample() {
  const start = performance.now()
  let acc = seed
  // Fixed work across devices, even with a coarse clock.
  for (let i = 1; i <= 120000; i++) acc = Math.imul(acc + i, 1597334677)
  seed = acc
  return performance.now() - start
}

export function hostCost(input) {
  const opts = input && typeof input === 'object' ? input : {}
  const {rtt, frames, cpu} = opts
  if (!finiteNonNeg(rtt)) return undefined
  const frameSamples = readSamples(frames, FRAME_MIN, FRAME_MAX, finitePos)
  const cpuSamples = readSamples(cpu, CPU_MIN, CPU_MAX, finiteNonNeg)
  if (!frameSamples || !cpuSamples) return undefined

  const sorted = frameSamples.slice().sort((a, b) => a - b)
  const missed = Math.max(0, percentile(sorted, 95) - DEADLINE_MS)
  const jitter = Math.max(0, jitterMs(frameSamples) - 1)
  const rttTerm = Math.min(RTT_TERM_CAP, (rtt < RTT_CAP ? rtt : RTT_CAP) / RTT_DIV)
  const cpuTerm = Math.min(CPU_TERM_CAP, median(cpuSamples))
  const cost = Math.round(1 + missed * MISS_WEIGHT + jitter * JITTER_WEIGHT + rttTerm + cpuTerm)
  if (cost < 1) return 1
  if (cost > 10000) return 10000
  return cost
}

export async function measureHostCost(rtt) {
  return new Promise(resolve => {
    let settled = false
    let rafId
    const stamps = []

    const finish = value => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      if (rafId !== undefined && typeof cancelAnimationFrame === 'function') {
        cancelAnimationFrame(rafId)
      }
      resolve(value)
    }

    const timer = setTimeout(() => finish(undefined), MEASURE_MS)

    if (!finiteNonNeg(rtt)) {
      finish(undefined)
      return
    }
    if (hidden() || !hasRaf()) return

    const onFrame = now => {
      rafId = undefined
      if (settled) return
      if (hidden() || !hasRaf()) return
      const t = typeof now === 'number' && Number.isFinite(now) ? now : performance.now()
      stamps.push(t)
      if (stamps.length <= RAF_INTERVALS) {
        rafId = requestAnimationFrame(onFrame)
        return
      }
      const frames = []
      for (let i = 1; i < stamps.length; i++) frames.push(stamps[i] - stamps[i - 1])
      const cpu = []
      for (let i = 0; i < CPU_SAMPLES; i++) cpu.push(cpuSample())
      finish(hostCost({rtt, frames, cpu}))
    }

    rafId = requestAnimationFrame(onFrame)
  })
}

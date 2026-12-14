// Playout delay from snapshot period and arrival jitter only.
// Missing ticks are normalized so gaps do not inflate the buffer like RTT.

const MIN_DELAY = 50
const MAX_DELAY = 220
const DEFAULT_DELAY = 100
const STALL_MS = 2000

function valid(tick, timeMs, arrivalMs) {
  return (
    Number.isSafeInteger(tick) &&
    tick >= 0 &&
    Number.isFinite(timeMs) &&
    Number.isFinite(arrivalMs)
  )
}

export function bodyClock() {
  let lastTick,
    lastTime,
    lastArrival,
    period = DEFAULT_DELAY,
    jitter = 0,
    delay = DEFAULT_DELAY

  function reset() {
    lastTick = lastTime = lastArrival = undefined
    period = DEFAULT_DELAY
    jitter = 0
    delay = DEFAULT_DELAY
  }

  function seed(tick, timeMs, arrivalMs) {
    lastTick = tick
    lastTime = timeMs
    lastArrival = arrivalMs
  }

  return {
    observe(tick, timeMs, arrivalMs) {
      if (!valid(tick, timeMs, arrivalMs)) return

      if (
        lastTick === undefined ||
        arrivalMs - lastArrival > STALL_MS ||
        timeMs - lastTime > STALL_MS
      ) {
        seed(tick, timeMs, arrivalMs)
        period = DEFAULT_DELAY
        jitter = 0
        delay = DEFAULT_DELAY
        return
      }

      // Ignore duplicates and reordered samples.
      if (tick <= lastTick || timeMs <= lastTime || arrivalMs <= lastArrival) return

      const steps = tick - lastTick
      const gap = (timeMs - lastTime) / steps
      const arrivalGap = (arrivalMs - lastArrival) / steps
      period += 0.2 * (gap - period)
      jitter += 0.125 * (Math.abs(arrivalGap - gap) - jitter)
      delay = Math.max(
        MIN_DELAY,
        Math.min(MAX_DELAY, delay + 0.2 * (period + 2 * jitter - delay)),
      )
      seed(tick, timeMs, arrivalMs)
    },
    delayMs() {
      return delay
    },
    reset,
  }
}

// Optional two-seat split of deterministic jobs. Local mode computes both seats.
// Direct mode computes one seat, exchanges the other, and falls back locally on
// loss or a one-shot deadline. No sockets, polling, or network defaults.

const MAX_PENDING = 8
const MAX_EARLY = 8
const I32_MIN = -2147483648
const I32_MAX = 2147483647

const isSeat = n => n === 0 || n === 1
const isTick = n => Number.isSafeInteger(n) && n > 0
const isI32 = n => Number.isInteger(n) && n >= I32_MIN && n <= I32_MAX

function copyValue(value) {
  if (!Array.isArray(value) || value.length < 1 || value.length > 16) return null
  const out = new Array(value.length)
  for (let i = 0; i < value.length; i++) {
    if (!isI32(value[i])) return null
    out[i] = value[i]
  }
  return out
}

function runCompute(compute, tick, seat) {
  try { return copyValue(compute(tick, seat)) } catch { return null }
}

export function createSubhosts(opts = {}) {
  const seat = opts.seat, compute = opts.compute, send = opts.send, onResult = opts.onResult
  const timeoutMs = opts.timeoutMs === undefined ? 160 : opts.timeoutMs
  if (!isSeat(seat) || typeof compute !== 'function' || typeof send !== 'function' ||
      typeof onResult !== 'function' || !Number.isSafeInteger(timeoutMs) ||
      timeoutMs < 1 || timeoutMs > 60000) {
    throw TypeError('Invalid subhost')
  }

  const other = 1 - seat
  let closed = false, direct = false, lastTick = null, flushing = false
  const jobs = new Map()
  const order = []
  const early = new Map()

  function clearTimer(job) {
    if (job.timer !== undefined) {
      clearTimeout(job.timer)
      job.timer = undefined
    }
  }

  function dropJob(job) {
    clearTimer(job)
    jobs.delete(job.tick)
    const i = order.indexOf(job.tick)
    if (i >= 0) order.splice(i, 1)
  }

  function pruneEarly(before) {
    for (const tick of early.keys()) {
      if (tick < before) early.delete(tick)
    }
  }

  function emitReady() {
    if (flushing || closed) return
    flushing = true
    try {
      while (order.length) {
        const job = jobs.get(order[0])
        if (!job || !job.ready) break
        order.shift()
        jobs.delete(job.tick)
        clearTimer(job)
        try {
          onResult({
            tick: job.tick,
            values: [job.values[0].slice(), job.values[1].slice()],
            source: job.source,
          })
        } catch {}
      }
    } finally {
      flushing = false
    }
    if (!closed && order.length && jobs.get(order[0])?.ready) emitReady()
  }

  function finish(job, source) {
    if (closed || job.ready) return
    if (!job.values[0] || !job.values[1]) return
    job.ready = true
    job.source = source
    clearTimer(job)
    emitReady()
  }

  function fallback(job) {
    if (closed || job.ready) return
    if (!jobs.has(job.tick)) return
    if (!job.values[other]) {
      const missing = runCompute(compute, job.tick, other)
      if (closed || job.ready) return
      if (!missing) {
        // An invalid optional projection must not block every newer job.
        dropJob(job)
        emitReady()
        return
      }
      job.values[other] = missing
    }
    finish(job, 'fallback')
  }

  function arm(job) {
    if (closed || job.ready || job.timer !== undefined || !jobs.has(job.tick)) return
    job.timer = setTimeout(() => {
      job.timer = undefined
      fallback(job)
    }, timeoutMs)
  }

  function takeEarly(tick) {
    const hit = early.get(tick)
    if (!hit) return null
    early.delete(tick)
    return hit
  }

  return {
    run(tick) {
      if (closed || !isTick(tick)) return false
      if (lastTick != null && tick <= lastTick) return false
      if (jobs.size >= MAX_PENDING) return false

      const prevTick = lastTick
      lastTick = tick
      const job = {tick, values: [null, null], ready: false, source: null, timer: undefined}
      jobs.set(tick, job)
      order.push(tick)

      if (!direct) {
        const v0 = runCompute(compute, tick, 0)
        const v1 = runCompute(compute, tick, 1)
        if (closed) return false
        if (!v0 || !v1) {
          dropJob(job)
          lastTick = prevTick
          return false
        }
        early.delete(tick)
        pruneEarly(tick)
        job.values[0] = v0
        job.values[1] = v1
        finish(job, 'local')
        return true
      }

      const own = runCompute(compute, tick, seat)
      if (closed) return false
      if (!own) {
        dropJob(job)
        lastTick = prevTick
        return false
      }
      job.values[seat] = own
      pruneEarly(tick)

      const buffered = takeEarly(tick)
      if (buffered && !job.values[other]) job.values[other] = buffered

      let sent = false
      try { sent = send({tick, seat, value: own.slice()}) === true } catch { sent = false }

      if (closed || !jobs.has(tick)) return false
      if (job.ready) return true
      if (job.values[other]) {
        finish(job, 'split')
        return true
      }
      if (!sent) {
        fallback(job)
        return true
      }
      arm(job)
      return true
    },

    receive(msg) {
      if (closed || !direct || !msg || typeof msg !== 'object') return false
      const tick = msg.tick, from = msg.seat
      if (!isTick(tick) || from !== other) return false
      const value = copyValue(msg.value)
      if (!value) return false

      const job = jobs.get(tick)
      if (job) {
        if (job.ready || job.values[other]) return false
        job.values[other] = value
        finish(job, 'split')
        return true
      }

      if (lastTick != null && tick <= lastTick) return false
      if (early.has(tick) || early.size >= MAX_EARLY) return false
      early.set(tick, value)
      return true
    },

    setDirect(flag) {
      if (closed || typeof flag !== 'boolean') return false
      direct = flag
      if (!direct) {
        early.clear()
        for (const job of [...jobs.values()]) fallback(job)
      }
      return true
    },

    close() {
      if (closed) return
      closed = true
      for (const job of jobs.values()) clearTimer(job)
      jobs.clear()
      order.length = 0
      early.clear()
    },
  }
}

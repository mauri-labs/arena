// Deterministic placement eligibility and a bounded synthetic tick measurement.
// Opt-in player hosting fails closed when policy or capability is uncertain.

const MAX_TICKS = 120
const REQUESTED = new Set(['local', 'player', 'dedicated', 'auto'])

function decide(mode, reason) {
  return {mode, reason}
}

function playerDenial(opts) {
  if (opts.compatible !== true) return 'incompatible'
  if (opts.ranked !== false) return 'ranked'
  if (opts.hidden !== false) return 'hidden'
  if (opts.official !== false) return 'official'
  if (opts.distributable !== true) return 'not-distributable'
  if (opts.consent !== true) return 'no-consent'
  if (opts.foreground !== true) return 'background'
  if (opts.peerAvailable !== true) return 'no-peer'
  if (opts.relayRequired === true) {
    if (opts.relayAvailable !== true) return 'relay-required'
  } else if (opts.relayRequired !== false) return 'relay-policy'
  return null
}

function dedicatedDenial(opts) {
  if (opts.compatible !== true) return 'incompatible'
  if (opts.dedicatedAvailable !== true) return 'no-dedicated'
  return null
}

function dedicatedOrUnavailable(opts, reason) {
  if (opts.dedicatedAvailable === true && opts.compatible === true) {
    return decide('dedicated', reason)
  }
  return decide('unavailable', dedicatedDenial(opts) || reason)
}

function fallbackPlayer(opts, denial) {
  if (opts.allowDedicatedFallback === true) return dedicatedOrUnavailable(opts, denial)
  return decide('unavailable', denial)
}

export function choosePlacement(input) {
  const opts = input && typeof input === 'object' ? input : {}
  if (!REQUESTED.has(opts.mode)) return decide('unavailable', 'unknown-mode')

  if (opts.mode === 'local') {
    if (opts.compatible !== true) return decide('unavailable', 'incompatible')
    if (opts.ranked !== false) {
      if (opts.allowDedicatedFallback === true) return dedicatedOrUnavailable(opts, 'ranked')
      return decide('unavailable', 'ranked')
    }
    if (opts.official !== false) {
      if (opts.allowDedicatedFallback === true) return dedicatedOrUnavailable(opts, 'official')
      return decide('unavailable', 'official')
    }
    return decide('local', 'local')
  }

  if (opts.mode === 'dedicated') {
    const denial = dedicatedDenial(opts)
    return denial ? decide('unavailable', denial) : decide('dedicated', 'dedicated')
  }

  const denial = playerDenial(opts)
  if (opts.mode === 'player') {
    return denial ? fallbackPlayer(opts, denial) : decide('player', 'player')
  }

  if (!denial) return decide('player', 'player')
  if (opts.dedicatedAvailable === true && opts.compatible === true) {
    return decide('dedicated', denial)
  }
  return decide('unavailable', dedicatedDenial(opts) || denial)
}

function percentile(sorted, p) {
  const i = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))
  return sorted[i]
}

function emptyTicks() {
  return {count: 0, min: 0, max: 0, mean: 0, p50: 0, p95: 0, p99: 0}
}

export function measureTicks(step, count = 120) {
  if (typeof step !== 'function') return emptyTicks()
  let n = MAX_TICKS
  if (arguments.length > 1) {
    if (!Number.isInteger(count) || count < 1) return emptyTicks()
    n = count > MAX_TICKS ? MAX_TICKS : count
  }
  const samples = new Array(n)
  for (let i = 0; i < n; i++) {
    const start = performance.now()
    step(i)
    samples[i] = performance.now() - start
  }
  samples.sort((a, b) => a - b)
  let sum = 0
  for (let i = 0; i < n; i++) sum += samples[i]
  return {
    count: n,
    min: samples[0],
    max: samples[n - 1],
    mean: sum / n,
    p50: percentile(samples, 50),
    p95: percentile(samples, 95),
    p99: percentile(samples, 99),
  }
}

// One-hop spectator snapshots. Sync verify and local authorize on forward and receive.
const pos = n => Number.isSafeInteger(n) && n > 0
const nat = n => Number.isSafeInteger(n) && n >= 0
const scopeOk = s => (typeof s === 'string' && s.length > 0 && s.length <= 128) || pos(s)
function copyBytes(bytes, max) {
  if (!(bytes instanceof Uint8Array) || bytes.byteLength < 1 || bytes.byteLength > max) return null
  const out = new Uint8Array(bytes.byteLength); out.set(bytes); return out
}
function syncTrue(fn, arg) {
  if (typeof fn !== 'function') return false
  try { return fn(arg) === true } catch { return false }
}
export function createSharedDelivery(opts = {}) {
  const verify = opts.verify, authorize = opts.authorize
  const now = typeof opts.now === 'function' ? opts.now : () => Date.now()
  const recover = typeof opts.recover === 'function' ? opts.recover : () => {}
  const schedule = opts.schedule, cancel = opts.cancel
  const maxBytes = pos(opts.maxBytes) ? opts.maxBytes : 65536
  const maxFanout = pos(opts.maxFanout) ? opts.maxFanout : 8
  const maxWindowBytes = pos(opts.maxWindowBytes) ? opts.maxWindowBytes : maxBytes * maxFanout
  const windowMs = pos(opts.windowMs) ? opts.windowMs : 1000
  const sinks = new Map()
  let previous, grant = null, last = 0, windowStart = 0, windowBytes = 0, timer, mode = 'idle'
  function clearTimer() {
    if (timer != null && typeof cancel === 'function') cancel(timer)
    timer = undefined
  }
  function halt(reason) {
    grant = null; clearTimer()
    if (reason === 'pressure' || reason === 'stall') {
      if (mode !== 'recover') { mode = 'recover'; recover(reason) }
    } else mode = reason
  }
  function live(t) {
    if (mode === 'recover' || mode === 'revoked' || mode === 'expired') return mode
    if (!grant || mode !== 'live') return 'revoked'
    if (t >= grant.expiry) { halt('expired'); return 'expired' }
    return null
  }
  function takeRate(n, t) {
    if (!windowBytes || t >= windowStart + windowMs) { windowStart = t; windowBytes = 0 }
    if (windowBytes + n > maxWindowBytes) return false
    windowBytes += n
    return true
  }
  function check(packet, hops, role, charge) {
    let t = now(), dead = live(t)
    if (dead) return {ok: false, reason: dead}
    if (!packet || typeof packet !== 'object') return {ok: false, reason: 'forbidden'}
    if (!syncTrue(verify, packet)) return {ok: false, reason: 'unverified'}
    if ((dead = live(t = now()))) return {ok: false, reason: dead}
    if (packet.kind !== 'spectator') return {ok: false, reason: 'forbidden'}
    if (packet.hops !== hops) return {ok: false, reason: 'hop'}
    const bytes = copyBytes(packet.bytes, grant.maxBytes)
    if (!bytes) return {ok: false, reason: 'bytes'}
    if (packet.scope !== grant.scope) return {ok: false, reason: 'scope'}
    if (packet.generation !== grant.generation) return {ok: false, reason: 'generation'}
    if (!syncTrue(authorize, {role, scope: packet.scope, generation: packet.generation, hops})) {
      return {ok: false, reason: 'unauthorized'}
    }
    if ((dead = live(t = now()))) return {ok: false, reason: dead}
    if (!nat(packet.issued) || !pos(packet.expiry) || packet.issued > t || t >= packet.expiry) {
      return {ok: false, reason: 'expired'}
    }
    if (!pos(packet.revision) || packet.revision <= last) return {ok: false, reason: 'replay'}
    if (!takeRate(bytes.byteLength * charge, t)) return {ok: false, reason: 'rate'}
    return {ok: true, bytes}
  }
  return {
    bind(id, sink) {
      if (typeof id !== 'string' || !id || id.length > 64 || typeof sink !== 'function') return false
      if (grant || sinks.has(id) || sinks.size >= maxFanout) return false
      sinks.set(id, sink); return true
    },
    grant(spec) {
      if (!spec || !scopeOk(spec.scope) || !pos(spec.generation) || !pos(spec.expiry)) return false
      const t = now()
      if (t >= spec.expiry) return false
      const raw = Array.isArray(spec.sinks) ? spec.sinks : []
      if (raw.length > maxFanout) return false
      const ids = [], seen = new Set()
      for (const id of raw) {
        if (typeof id !== 'string' || !sinks.has(id) || seen.has(id)) return false
        seen.add(id); ids.push(id)
      }
      if (previous && (spec.scope !== previous.scope || spec.generation < previous.generation)) return false
      if (previous?.generation !== spec.generation) last = 0
      clearTimer()
      grant = {scope: spec.scope, generation: spec.generation, expiry: spec.expiry, sinks: ids,
        maxBytes: pos(spec.maxBytes) ? Math.min(spec.maxBytes, maxBytes) : maxBytes}
      previous = grant; mode = 'live'
      const current = grant
      if (typeof schedule === 'function') timer = schedule(() => { if (grant === current) halt('expired') }, spec.expiry - t)
      return true
    },
    forward(packet) {
      const n = grant ? grant.sinks.length : 1
      const got = check(packet, 0, 'forward', Math.max(1, n))
      if (!got.ok) return got
      last = packet.revision
      const active = grant, ids = grant.sinks, out = {kind: 'spectator', hops: 1, scope: packet.scope,
        generation: packet.generation, revision: packet.revision, issued: packet.issued, expiry: packet.expiry}
      for (const id of ids) {
        const dead = live(now())
        if (dead) return {ok: false, reason: dead}
        if (grant !== active || now() >= out.expiry ||
            !syncTrue(authorize, {role:'forward', scope:out.scope, generation:out.generation, hops:0, sink:id}) ||
            grant !== active) return {ok:false,reason:'unauthorized'}
        try {
          const sink = sinks.get(id)
          if (typeof sink !== 'function' || sink({...out, bytes: copyBytes(got.bytes, grant.maxBytes)}) === false) {
            halt('stall'); return {ok: false, reason: 'stall'}
          }
        } catch { halt('stall'); return {ok: false, reason: 'stall'} }
      }
      return {ok: true, hops: 1, sinks: n}
    },
    accept(packet) {
      const got = check(packet, 1, 'receive', 1)
      if (!got.ok) return got
      last = packet.revision
      return {ok: true, bytes: got.bytes, revision: packet.revision, generation: packet.generation}
    },
    revoke() { halt('revoked') },
    pressure() { halt('pressure') },
    stall() { halt('stall') },
    mode() { return mode },
  }
}

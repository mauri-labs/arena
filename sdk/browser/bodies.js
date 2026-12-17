import { bodyClock } from './body-clock.js'
// Sample a rigid body between two immutable snapshots. Velocities are per second.

const uint = x => Number.isInteger(x) && x >= 0 && x <= 0xffffffff

function finite(n) {
  return typeof n === 'number' && Number.isFinite(n)
}

function vec(v, n) {
  if (!Array.isArray(v) || v.length !== n) return
  for (let i = 0; i < n; i++) if (!finite(v[i])) return
  return v
}

function copyVec(v) {
  return v.slice()
}

function validate(s) {
  if (
    !s ||
    typeof s !== 'object' ||
    !Number.isSafeInteger(s.tick) || s.tick < 0 ||
    !finite(s.timeMs) ||
    typeof s.contact !== 'boolean' ||
    typeof s.supported !== 'boolean' ||
    !vec(s.position, 3) ||
    !vec(s.rotation, 4) ||
    !vec(s.linearVelocity, 3) ||
    !vec(s.angularVelocity, 3)
  ) {
    throw Error('Invalid body snapshot')
  }
  const [x, y, z, w] = s.rotation
  if (Math.abs(Math.hypot(x,y,z,w)-1)>0.001) throw Error('Invalid body snapshot')
  if ((s.owner !== null && !uint(s.owner)) || (s.id !== undefined && !uint(s.id))) {
    throw Error('Invalid body snapshot')
  }
}

function clone(s, patch) {
  return {
    ...(s.id===undefined?{}:{id:s.id}),
    sleeping: s.sleeping ?? false,
    tick: patch.tick ?? s.tick,
    timeMs: patch.timeMs ?? s.timeMs,
    owner: Object.hasOwn(patch, 'owner') ? patch.owner : s.owner,
    contact: patch.contact ?? s.contact,
    supported: patch.supported ?? s.supported,
    position: patch.position ?? copyVec(s.position),
    rotation: patch.rotation ?? copyVec(s.rotation),
    linearVelocity: patch.linearVelocity ?? copyVec(s.linearVelocity),
    angularVelocity: patch.angularVelocity ?? copyVec(s.angularVelocity),
  }
}

function lerpVec(a, b, t) {
  return a.map((v, i) => v + (b[i] - v) * t)
}

function slerp(a, b, t) {
  let ax = a[0], ay = a[1], az = a[2], aw = a[3]
  let bx = b[0], by = b[1], bz = b[2], bw = b[3]
  let dot = ax * bx + ay * by + az * bz + aw * bw
  if (dot < 0) {
    bx = -bx
    by = -by
    bz = -bz
    bw = -bw
    dot = -dot
  }
  if (dot > 0.9995) {
    const x = ax + t * (bx - ax)
    const y = ay + t * (by - ay)
    const z = az + t * (bz - az)
    const w = aw + t * (bw - aw)
    const inv = 1 / Math.hypot(x, y, z, w)
    return [x * inv, y * inv, z * inv, w * inv]
  }
  const theta0 = Math.acos(Math.min(1, dot))
  const theta = theta0 * t
  const s0 = Math.sin(theta0 - theta) / Math.sin(theta0)
  const s1 = Math.sin(theta) / Math.sin(theta0)
  return [s0 * ax + s1 * bx, s0 * ay + s1 * by, s0 * az + s1 * bz, s0 * aw + s1 * bw]
}

function integrateAngular(q, w, dt) {
  const speed = Math.hypot(w[0], w[1], w[2])
  if (!(speed > 0) || !(dt > 0)) return copyVec(q)
  const half = speed * dt * 0.5
  const s = Math.sin(half) / speed
  const dx = w[0] * s, dy = w[1] * s, dz = w[2] * s, dw = Math.cos(half)
  const qx = q[0], qy = q[1], qz = q[2], qw = q[3]
  // World-space ω: dq * q
  const x = dw * qx + dx * qw + dy * qz - dz * qy
  const y = dw * qy - dx * qz + dy * qw + dz * qx
  const z = dw * qz + dx * qy - dy * qx + dz * qw
  const ww = dw * qw - dx * qx - dy * qy - dz * qz
  const inv = 1 / Math.hypot(x, y, z, ww)
  return [x * inv, y * inv, z * inv, ww * inv]
}

function freeMotion(s) {
  return !s.sleeping && s.owner === null && s.supported === true && s.contact === false
}

function transition(a, b) {
  return a.sleeping !== b.sleeping || a.contact !== b.contact || a.supported !== b.supported || !Object.is(a.owner, b.owner)
}

function extrapolate(anchor, other, timeMs) {
  const ahead = timeMs - anchor.timeMs
  if (!(ahead > 0) || !freeMotion(anchor) || transition(anchor, other)) {
    return clone(anchor, {})
  }
  const dtMs = Math.min(ahead, 100)
  const dt = dtMs / 1000
  return clone(anchor, {
    timeMs: anchor.timeMs + dtMs,
    position: [
      anchor.position[0] + anchor.linearVelocity[0] * dt,
      anchor.position[1] + anchor.linearVelocity[1] * dt,
      anchor.position[2] + anchor.linearVelocity[2] * dt,
    ],
    rotation: integrateAngular(anchor.rotation, anchor.angularVelocity, dt),
  })
}

function blend(early, late, timeMs) {
  const span = late.timeMs - early.timeMs
  if (!(span > 0)) return clone(late, { timeMs: late.timeMs })
  const t = Math.max(0, Math.min(1, (timeMs - early.timeMs) / span))
  const side = t < 1 ? early : late
  return {
    ...(side.id===undefined?{}:{id:side.id}),
    sleeping: side.sleeping ?? false,
    tick: side.tick,
    timeMs,
    owner: side.owner,
    contact: side.contact,
    supported: side.supported,
    position: lerpVec(early.position, late.position, t),
    rotation: slerp(early.rotation, late.rotation, t),
    linearVelocity: lerpVec(early.linearVelocity, late.linearVelocity, t),
    angularVelocity: lerpVec(early.angularVelocity, late.angularVelocity, t),
  }
}

export function sampleBody(a, b, timeMs) {
  validate(a)
  validate(b)
  if (a.id!==b.id) throw Error("Body mismatch")
  if (!finite(timeMs)) throw Error('Invalid sample time')

  let early = a
  let late = b
  if (a.timeMs > b.timeMs || (a.timeMs === b.timeMs && a.tick > b.tick)) {
    early = b
    late = a
  }

  if (!Object.is(early.owner, late.owner)) {
    if (timeMs < late.timeMs) return clone(early, {})
    return extrapolate(late, early, timeMs)
  }

  if (timeMs <= early.timeMs) return clone(early, {})
  if (timeMs >= late.timeMs) return extrapolate(late, early, timeMs)
  return blend(early, late, timeMs)
}

// Full snapshots. Absent bodies leave interest immediately. Session changes
// require an explicit reset, so a delayed frame cannot restore old ownership.
export function bodyStream(generation, limit = 1024) {
  const clock = bodyClock()
  if (!uint(generation) || !uint(limit)) throw Error('Invalid body stream')
  let history = []
  return {
    reset(next) {
      if (!uint(next)) throw Error('Invalid generation')
      generation = next
      history = []
      clock.reset()
    },
    accept(frame, arrivalMs) {
      const {sequence, tick, timeMs, bodies} = frame
      const last = history.at(-1)
      if (frame.generation !== generation) return false
      if (!uint(sequence) || !Number.isSafeInteger(tick) || tick < 0 ||
          !Number.isSafeInteger(timeMs) || timeMs < 0 || !finite(arrivalMs) ||
          !Array.isArray(bodies) || bodies.length > limit) throw Error('Invalid body frame')
      if (last && (sequence <= last.sequence || tick <= last.tick || timeMs <= last.timeMs)) return false
      const rows = new Map()
      for (const b of bodies) {
        if (!uint(b.id) || rows.has(b.id) || (b.owner !== null && !uint(b.owner)) ||
            typeof b.sleeping !== 'boolean') throw Error('Invalid body ID or flags')
        const snapshot = {...b,tick,timeMs}
        validate(snapshot)
        rows.set(b.id,clone(snapshot,{}))
      }
      if (last && (timeMs-last.timeMs>2000 || arrivalMs-last.arrivalMs>2000)) history=[]
      clock.observe(sequence,timeMs,arrivalMs)
      history.push({sequence,tick,timeMs,arrivalMs,rows})
      if (history.length>16) history.shift()
      return true
    },
    delayMs:clock.delayMs,
    // Supply the avatar presentation time for a held body.
    sample(id, displayMs) {
      if (!finite(displayMs)) throw Error('Invalid presentation time')
      let newer
      for (let i=history.length-1; i>=0; --i) {
        const row = history[i].rows.get(id)
        if (!row) break
        if (newer && row.timeMs<=displayMs) return sampleBody(row,newer,displayMs)
        newer=row
      }
      return newer && clone(newer,{})
    },
  }
}

const PACKED_HEADER = 26
const PACKED_MIN_BODY = 33
const FLAG_CONTACT = 0x01
const FLAG_SUPPORTED = 0x02
const FLAG_SLEEPING = 0x04
const FLAG_OWNER = 0x08
const FLAG_LINEAR = 0x10
const FLAG_ANGULAR = 0x20
const FLAG_RESERVED = 0xc0
const ZERO3 = [0, 0, 0]

function packedFail() {
  throw Error('Invalid packed body frame')
}

function readSafeU64(dv, o) {
  const bi = dv.getBigUint64(o, true)
  if (bi > BigInt(Number.MAX_SAFE_INTEGER)) packedFail()
  return Number(bi)
}

function readFiniteF32(dv, o) {
  const n = dv.getFloat32(o, true)
  if (!Number.isFinite(n)) packedFail()
  return n
}

function readVec3(dv, o) {
  return [readFiniteF32(dv, o), readFiniteF32(dv, o + 4), readFiniteF32(dv, o + 8)]
}

/** Decode shared LE absolute body frame bytes into a BodyFrame object. */
export function decodeBodyFrame(bytes, limit = 1024) {
  if (!(bytes instanceof Uint8Array) || !uint(limit)) packedFail()
  const len = bytes.byteLength
  if (len < PACKED_HEADER) packedFail()
  const dv = new DataView(bytes.buffer, bytes.byteOffset, len)
  let o = 0
  const generation = dv.getUint32(o, true)
  o += 4
  const sequence = dv.getUint32(o, true)
  o += 4
  const tick = readSafeU64(dv, o)
  o += 8
  const timeMs = readSafeU64(dv, o)
  o += 8
  const count = dv.getUint16(o, true)
  o += 2
  if (count > limit || o + count * PACKED_MIN_BODY > len) packedFail()

  const bodies = []
  const ids = new Set()
  for (let i = 0; i < count; i++) {
    if (o + 5 > len) packedFail()
    const id = dv.getUint32(o, true)
    o += 4
    const flags = dv.getUint8(o++)
    if ((flags & FLAG_RESERVED) !== 0 || ids.has(id)) packedFail()
    ids.add(id)

    let owner = null
    if (flags & FLAG_OWNER) {
      if (o + 4 > len) packedFail()
      owner = dv.getUint32(o, true)
      o += 4
    }

    const extra = ((flags & FLAG_LINEAR) ? 12 : 0) + ((flags & FLAG_ANGULAR) ? 12 : 0)
    if (o + 28 + extra > len) packedFail()

    const position = readVec3(dv, o)
    o += 12
    const rx = readFiniteF32(dv, o)
    const ry = readFiniteF32(dv, o + 4)
    const rz = readFiniteF32(dv, o + 8)
    const rw = readFiniteF32(dv, o + 12)
    o += 16
    if (Math.abs(Math.hypot(rx, ry, rz, rw) - 1) > 0.001) packedFail()

    let linearVelocity
    if (flags & FLAG_LINEAR) {
      linearVelocity = readVec3(dv, o)
      o += 12
    } else {
      linearVelocity = ZERO3.slice()
    }
    let angularVelocity
    if (flags & FLAG_ANGULAR) {
      angularVelocity = readVec3(dv, o)
      o += 12
    } else {
      angularVelocity = ZERO3.slice()
    }

    bodies.push({
      id,
      owner,
      contact: (flags & FLAG_CONTACT) !== 0,
      supported: (flags & FLAG_SUPPORTED) !== 0,
      sleeping: (flags & FLAG_SLEEPING) !== 0,
      position,
      rotation: [rx, ry, rz, rw],
      linearVelocity,
      angularVelocity,
    })
  }
  if (o !== len) packedFail()
  return { generation, sequence, tick, timeMs, bodies }
}

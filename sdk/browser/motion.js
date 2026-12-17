// Slots refer to the order of players in the preceding street roster.
const HEADER_LEN = 14
const FLAG_ADDR_MASK = 0x03
const FLAG_FULL = 0x04
const FLAG_RESERVED = 0xf8
const ADDR_LIST = 0
const ADDR_BITMAP = 1
const ADDR_ALL = 2
const TAG_DXYZ = 0
const TAG_YAW = 1
const TAG_DXYZ_YAW = 2
const TAG_ABS = 3

function uint32(n) {
  return Number.isInteger(n) && n >= 0 && n <= 0xffff_ffff
}

function i24Valid(v) {
  return v >= -(1 << 23) && v < (1 << 23)
}

function readU32(view, off) {
  if (off + 4 > view.byteLength) return null
  return view.getUint32(off, true)
}

function readI24(view, off) {
  if (off + 3 > view.byteLength) return null
  const u =
    view.getUint8(off) |
    (view.getUint8(off + 1) << 8) |
    (view.getUint8(off + 2) << 16)
  const x = u & 0x80_0000 ? (u | 0xff00_0000) >>> 0 : u
  return (x << 0) >> 0
}

function unpackI7(b) {
  const v = b & 0x7f
  return v & 0x40 ? v - 0x80 : v
}

function addDelta(base, dx, dz, yaw) {
  const x = base[0] + dx
  const z = base[1] + dz
  if (!i24Valid(x) || !i24Valid(z)) return null
  return [x, z, yaw]
}

function readTagged(view, off, base) {
  if (off >= view.byteLength) return null
  const b0 = view.getUint8(off)
  const tag = b0 & 3
  if (tag === TAG_DXYZ || tag === TAG_DXYZ_YAW) {
    if (off + 2 > view.byteLength) return null
    const word = view.getUint8(off) | (view.getUint8(off + 1) << 8)
    off += 2
    const pdx = (word >> 2) & 0x7f
    const pdz = (word >> 9) & 0x7f
    let yaw = base[2]
    if (tag === TAG_DXYZ_YAW) {
      if (off >= view.byteLength) return null
      yaw = view.getUint8(off++)
    }
    const pose = addDelta(base, unpackI7(pdx), unpackI7(pdz), yaw)
    return pose ? { pose, off } : null
  }
  if (tag === TAG_YAW) {
    if (b0 !== TAG_YAW) return null
    off += 1
    if (off >= view.byteLength) return null
    const yaw = view.getUint8(off++)
    return { pose: [base[0], base[1], yaw], off }
  }
  if (tag === TAG_ABS) {
    if (b0 !== TAG_ABS) return null
    off += 1
    const x = readI24(view, off)
    if (x === null) return null
    off += 3
    const z = readI24(view, off)
    if (z === null) return null
    off += 3
    if (off >= view.byteLength) return null
    const yaw = view.getUint8(off++)
    if (!i24Valid(x) || !i24Valid(z)) return null
    return { pose: [x, z, yaw], off }
  }
  return null
}

function readFull(view, off) {
  if (off + 7 > view.byteLength) return null
  const x = readI24(view, off)
  off += 3
  const z = readI24(view, off)
  off += 3
  const yaw = view.getUint8(off++)
  if (x === null || z === null || !i24Valid(x) || !i24Valid(z)) return null
  return { pose: [x, z, yaw], off }
}

function collectSlots(view, off, addrMode, rosterLen, count) {
  const slots = []
  if (addrMode === ADDR_LIST) {
    if (off + count > view.byteLength) return null
    for (let i = 0; i < count; i++) {
      const slot = view.getUint8(off++)
      if (slot >= rosterLen) return null
      if (slots.length && slot <= slots[slots.length - 1]) return null
      slots.push(slot)
    }
  } else if (addrMode === ADDR_BITMAP) {
    const blen = Math.ceil(rosterLen / 8)
    if (off + blen > view.byteLength) return null
    const pad = rosterLen % 8
    if (pad !== 0) {
      if (view.getUint8(off + blen - 1) >> pad) return null
    }
    for (let s = 0; s < rosterLen; s++) {
      if ((view.getUint8(off + (s >> 3)) >> (s & 7)) & 1) slots.push(s)
    }
    off += blen
    if (slots.length !== count) return null
  } else if (addrMode === ADDR_ALL) {
    if (count !== rosterLen) return null
    for (let s = 0; s < rosterLen; s++) slots.push(s)
  } else return null
  return { slots, off }
}

function decodeMotionBlock(view, expectRoster, expectBase, rosterLen, baseline) {
  if (view.byteLength < HEADER_LEN) return null
  let off = 0
  const roster = readU32(view, off)
  off += 4
  const base = readU32(view, off)
  off += 4
  const tick = readU32(view, off)
  off += 4
  if (roster === null || base === null || tick === null) return null
  if (roster !== expectRoster || base !== expectBase) return null
  const flags = view.getUint8(off++)
  const count = view.getUint8(off++)
  if (flags & FLAG_RESERVED) return null
  if (count > rosterLen) return null
  const addrMode = flags & FLAG_ADDR_MASK
  if (addrMode > ADDR_ALL) return null
  const collected = collectSlots(view, off, addrMode, rosterLen, count)
  if (!collected) return null
  off = collected.off
  const slots = collected.slots
  const useFull = (flags & FLAG_FULL) !== 0
  for (let i = 0; i < rosterLen; i++) {
    const p = baseline[i]
    if (!i24Valid(p[0]) || !i24Valid(p[1])) return null
  }
  // Scratch updates only — never mutate baseline until read() commits.
  const updates = []
  for (const slot of slots) {
    const record = useFull ? readFull(view, off) : readTagged(view, off, baseline[slot])
    if (!record) return null
    off = record.off
    updates.push({ slot, pose: record.pose })
  }
  if (off !== view.byteLength) return null
  return { tick, updates }
}

export function motionReader(capacity = 255) {
  if (!Number.isInteger(capacity) || capacity < 1 || capacity > 255)
    throw RangeError('Invalid capacity')
  let roster, tick, poses
  return {
    reset(rosterRev, tickLow, rows) {
      if (!uint32(rosterRev) || !uint32(tickLow)) return false
      if (!Array.isArray(rows) || !rows.length || rows.length > capacity) return false
      const next = []
      for (const row of rows) {
        if (!Array.isArray(row) || row.length !== 3) return false
        const [x, z, yaw] = row
        if (
          !Number.isInteger(x) ||
          !Number.isInteger(z) ||
          !Number.isInteger(yaw) ||
          yaw < 0 ||
          yaw > 255 ||
          !i24Valid(x) ||
          !i24Valid(z)
        )
          return false
        next.push([x, z, yaw])
      }
      roster = rosterRev >>> 0
      tick = tickLow >>> 0
      poses = next
      return true
    },
    read(data, visit) {
      if (!poses) return false
      const decoded = decodeMotionBlock(data, roster, tick, poses.length, poses)
      if (!decoded) return false
      const { tick: packetTick, updates } = decoded
      const applied = []
      for (const { slot, pose: cur } of updates) {
        const prev = poses[slot]
        if (prev[0] === cur[0] && prev[1] === cur[1] && prev[2] === cur[2]) continue
        applied.push({ slot, pose: cur })
      }
      // Visits before commit: a throwing visitor leaves poses/tick untouched.
      for (const { slot, pose: cur } of applied) {
        visit(slot, cur[0] / 100, cur[1] / 100, (cur[2] * Math.PI) / 128)
      }
      for (const { slot, pose: cur } of applied) poses[slot] = cur
      if (applied.length) tick = packetTick >>> 0
      return true
    },
  }
}

// One journal per visit. The caller supplies immutable inputs and a pure
// simulation step. Never discard unconfirmed ticks to make space.
// Pending inputs live in a lazily grown reusable ring; acked slots clear.
export function predictionJournal(capacity) {
  if (!Number.isSafeInteger(capacity) || capacity < 1) throw RangeError('Invalid capacity')
  let ack = 0,
    head = 0,
    size = 0,
    slots = []
  function slot(i) {
    return slots[(head + i) % slots.length]
  }
  function grow() {
    const next = new Array(Math.min(capacity, Math.max(1, slots.length * 2)))
    for (let i = 0; i < size; i++) next[i] = slot(i)
    slots = next
    head = 0
  }
  return {
    append(input) {
      if (size >= capacity || ack + size >= Number.MAX_SAFE_INTEGER) return false
      if (size === slots.length) grow()
      slots[(head + size) % slots.length] = input
      size++
      return true
    },
    batch(limit) {
      if (!Number.isSafeInteger(limit) || limit < 1) throw RangeError('Invalid batch size')
      const n = Math.min(limit, size),
        inputs = []
      for (let i = 0; i < n; i++) inputs.push(slot(i))
      return { first: ack + 1, inputs }
    },
    reconcile(confirmed, state, step) {
      if (!Number.isSafeInteger(confirmed) || confirmed < 0 || confirmed > ack + size)
        throw RangeError('Invalid confirmation')
      if (confirmed < ack) return undefined
      const count = confirmed - ack
      let predicted = state
      for (let i = count; i < size; i++) predicted = step(predicted, slot(i))
      for (let i = 0; i < count; i++) {
        slots[head] = undefined
        head = (head + 1) % slots.length
      }
      size -= count
      if (!size) head = 0
      ack = confirmed
      return predicted
    },
    get ack() {
      return ack
    },
    get pending() {
      return size
    },
  }
}
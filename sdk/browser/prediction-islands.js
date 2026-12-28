// Group bodies that can interact within a short prediction horizon.
// Disks use XZ swept relative motion. Previous islands stay joined inside
// an extra hysteresis band so groups split only after they have separated.

const MAX_BODIES = 128

function finite(n) {
  return typeof n === 'number' && Number.isFinite(n)
}

function fail() {
  throw Error('Invalid prediction islands')
}

function readOptions(options) {
  if (options === undefined) options = {}
  if (options === null || typeof options !== 'object' || Array.isArray(options)) fail()
  const horizon = options.horizon === undefined ? 0.25 : options.horizon
  const margin = options.margin === undefined ? 0.5 : options.margin
  const previous = options.previous === undefined ? [] : options.previous
  const hysteresis = options.hysteresis === undefined ? 1 : options.hysteresis
  if (!finite(horizon) || horizon < 0) fail()
  if (!finite(margin) || margin < 0) fail()
  if (!finite(hysteresis) || hysteresis < 0) fail()
  if (!Array.isArray(previous)) fail()
  return {horizon, margin, previous, hysteresis}
}

function readBodies(bodies) {
  if (!Array.isArray(bodies) || bodies.length < 1 || bodies.length > MAX_BODIES) fail()
  const seen = new Set()
  const out = new Array(bodies.length)
  for (let i = 0; i < bodies.length; i++) {
    const body = bodies[i]
    if (!body || typeof body !== 'object' || Array.isArray(body)) fail()
    const {id, x, z, vx, vz, radius} = body
    if (!Number.isSafeInteger(id) || seen.has(id)) fail()
    if (!finite(x) || !finite(z) || !finite(vx) || !finite(vz) || !finite(radius) || radius < 0) fail()
    seen.add(id)
    out[i] = {id, x, z, vx, vz, radius}
  }
  return out
}

function previousIndex(previous, ids) {
  const groupOf = new Map()
  for (let g = 0; g < previous.length; g++) {
    const group = previous[g]
    if (!Array.isArray(group) || group.length < 1) fail()
    for (let i = 0; i < group.length; i++) {
      const id = group[i]
      if (!Number.isSafeInteger(id) || !ids.has(id) || groupOf.has(id)) fail()
      groupOf.set(id, g)
    }
  }
  return groupOf
}

function sweptOverlap(a, b, horizon, reach) {
  const dx = a.x - b.x
  const dz = a.z - b.z
  const dvx = a.vx - b.vx
  const dvz = a.vz - b.vz
  const reach2 = reach * reach
  if (dx * dx + dz * dz <= reach2) return true
  const speed2 = dvx * dvx + dvz * dvz
  if (speed2 === 0 || horizon === 0) return false
  let t = -(dx * dvx + dz * dvz) / speed2
  if (t < 0) t = 0
  else if (t > horizon) t = horizon
  const px = dx + dvx * t
  const pz = dz + dvz * t
  return px * px + pz * pz <= reach2
}

function find(parent, i) {
  while (parent[i] !== i) {
    parent[i] = parent[parent[i]]
    i = parent[i]
  }
  return i
}

function unite(parent, a, b) {
  a = find(parent, a)
  b = find(parent, b)
  if (a !== b) parent[b] = a
}

export function predictionIslands(bodies, options = {}) {
  const {horizon, margin, previous, hysteresis} = readOptions(options)
  const items = readBodies(bodies)
  const ids = new Set(items.map(body => body.id))
  const groupOf = previousIndex(previous, ids)
  const parent = items.map((_, i) => i)

  for (let i = 0; i < items.length; i++) {
    for (let j = i + 1; j < items.length; j++) {
      const a = items[i]
      const b = items[j]
      const held = groupOf.has(a.id) && groupOf.get(a.id) === groupOf.get(b.id)
      const reach = a.radius + b.radius + margin + (held ? hysteresis : 0)
      if (sweptOverlap(a, b, horizon, reach)) unite(parent, i, j)
    }
  }

  const buckets = new Map()
  for (let i = 0; i < items.length; i++) {
    const root = find(parent, i)
    let group = buckets.get(root)
    if (!group) {
      group = []
      buckets.set(root, group)
    }
    group.push(items[i].id)
  }

  const islands = []
  for (const group of buckets.values()) {
    group.sort((a, b) => a - b)
    islands.push(group)
  }
  islands.sort((a, b) => a[0] - b[0])
  return islands
}

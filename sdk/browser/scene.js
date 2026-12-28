import { rowStream } from './session.js'

const uint = n => Number.isInteger(n) && n >= 0 && n <= 0xffffffff

function invalid(message = 'Invalid scene replica') {
  throw Error(message)
}

function redact(properties, allowlist) {
  if (!allowlist) {
    const copy = {}
    for (const key of Object.keys(properties)) copy[key] = properties[key]
    return copy
  }
  const out = {}
  for (const key of allowlist) {
    if (Object.hasOwn(properties, key)) out[key] = properties[key]
  }
  return out
}

function projectedView(row, project, allowlist) {
  if (!Array.isArray(row) || !uint(row[0])) invalid('Invalid scene row')
  const projected = project(row)
  if (!projected || typeof projected !== 'object') invalid('Invalid scene projection')
  const { owner, properties } = projected
  if (owner !== null && !uint(owner)) invalid('Invalid scene owner')
  if (!properties || typeof properties !== 'object' || Array.isArray(properties)) {
    invalid('Invalid scene properties')
  }
  return { id: row[0], owner, properties: redact(properties, allowlist) }
}

function effectiveProperties(entity) {
  if (!entity.local) return entity.properties
  return { ...entity.properties, ...entity.local }
}

function isFullBaseline(packet) {
  return (
    packet &&
    Array.isArray(packet.rows) &&
    packet.vectors === undefined &&
    packet.patch === undefined &&
    packet.remove === undefined &&
    packet.insert === undefined
  )
}

/** Authoritative scene entities from decoded protocol-1 row packets. */
export function createSceneReplica({
  project,
  create,
  update,
  remove,
  ownership,
  allowlist,
  localOwner,
}) {
  if (typeof project !== 'function' || typeof create !== 'function') invalid()
  let allowed
  if (allowlist !== undefined) {
    if (!Array.isArray(allowlist)) invalid('Invalid scene allowlist')
    for (const key of allowlist) if (typeof key !== 'string') invalid('Invalid scene allowlist')
    allowed = allowlist
  }
  if (localOwner !== undefined && !uint(localOwner)) invalid('Invalid local owner')

  const stream = rowStream()
  const entities = new Map()
  let epoch = 0
  let lastRev
  let needsBaseline = true
  let disposed = false

  function ensureActive() {
    if (disposed) invalid('Scene replica disposed')
  }

  function releaseAll() {
    for (const entity of entities.values()) remove?.(entity.handle)
    entities.clear()
  }

  function applyProjected(next) {
    const ids = new Set(next.map(row => row.id))
    for (const [id, entity] of entities) {
      if (ids.has(id)) continue
      remove?.(entity.handle)
      entities.delete(id)
    }
    for (const row of next) {
      let entity = entities.get(row.id)
      if (!entity) {
        const handle = create(row.id, row.owner, row.properties)
        entities.set(row.id, {
          handle,
          owner: row.owner,
          properties: row.properties,
          local: undefined,
        })
        continue
      }
      const previous = entity.owner
      entity.local = undefined
      if (!Object.is(previous, row.owner)) {
        ownership?.(entity.handle, row.owner, previous)
      }
      entity.owner = row.owner
      entity.properties = row.properties
      update?.(entity.handle, row.owner, effectiveProperties(entity))
    }
  }

  return {
    get epoch() {
      return epoch
    },
    get baselineReady() {
      return !needsBaseline
    },
    get size() {
      return entities.size
    },
    get(id) {
      return entities.get(id)?.handle
    },
    forEach(visit) {
      for (const [id, entity] of entities) visit(id, entity.handle)
    },
    apply(packet, packetEpoch = epoch) {
      ensureActive()
      if (!uint(packetEpoch) || packetEpoch !== epoch) return false
      if (
        !needsBaseline &&
        isFullBaseline(packet) &&
        lastRev !== undefined &&
        packet.rev <= lastRev
      ) {
        return false
      }
      const rows = stream.read(packet)
      let next
      try {
        next = []
        const seen = new Set()
        for (const row of rows) {
          const item = projectedView(row, project, allowed)
          if (seen.has(item.id)) invalid('Invalid scene projection')
          seen.add(item.id)
          next.push(item)
        }
      } catch (error) {
        // Keep entities unchanged; demand a full replacement like rowStream gaps.
        stream.reset()
        needsBaseline = true
        lastRev = undefined
        throw error
      }
      lastRev = packet.rev
      needsBaseline = false
      applyProjected(next)
      return true
    },
    reconnect(nextEpoch) {
      ensureActive()
      if (!uint(nextEpoch) || nextEpoch === epoch) invalid('Invalid scene epoch')
      epoch = nextEpoch
      stream.reset()
      needsBaseline = true
      lastRev = undefined
      for (const entity of entities.values()) entity.local = undefined
    },
    writeLocal(id, properties) {
      ensureActive()
      if (needsBaseline) return false
      if (!uint(id) || !properties || typeof properties !== 'object' || Array.isArray(properties)) {
        invalid('Invalid local write')
      }
      const entity = entities.get(id)
      // Authority is only the projected owner from the last accepted snapshot.
      if (!entity || localOwner === undefined || !Object.is(entity.owner, localOwner)) return false
      if (allowed) {
        for (const key of Object.keys(properties)) {
          if (!allowed.includes(key)) invalid('Forbidden scene property')
        }
      }
      entity.local = { ...entity.local, ...properties }
      update?.(entity.handle, entity.owner, effectiveProperties(entity))
      return true
    },
    dispose() {
      if (disposed) return
      disposed = true
      releaseAll()
      stream.reset()
    },
  }
}

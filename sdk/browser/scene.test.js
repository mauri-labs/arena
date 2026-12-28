import test from 'node:test'
import assert from 'node:assert/strict'
import { createSceneReplica } from './scene.js'

function project(row) {
  return { owner: row[1], properties: { ...(row[2] ?? {}) } }
}

function replica(extra = {}) {
  const created = []
  const updated = []
  const removed = []
  const ownership = []
  const r = createSceneReplica({
    project,
    create(id, owner, properties) {
      const handle = { id, owner, properties: { ...properties } }
      created.push(handle)
      return handle
    },
    update(handle, owner, properties) {
      handle.owner = owner
      handle.properties = { ...properties }
      updated.push([handle.id, owner, { ...properties }])
    },
    remove(handle) {
      removed.push(handle.id)
    },
    ownership(handle, owner, previous) {
      ownership.push([handle.id, owner, previous])
    },
    ...extra,
  })
  return { r, created, updated, removed, ownership }
}

test('two instances keep independent entity maps and streams', () => {
  const a = replica()
  const b = replica()
  assert.equal(a.r.apply({ rev: 1, rows: [[1, 9, { label: 'a' }]] }), true)
  assert.equal(b.r.apply({ rev: 1, rows: [[2, 8, { label: 'b' }]] }), true)
  assert.equal(a.r.size, 1)
  assert.equal(b.r.size, 1)
  assert.equal(a.r.get(1).properties.label, 'a')
  assert.equal(b.r.get(2).properties.label, 'b')
  assert.equal(a.r.get(2), undefined)
  a.r.dispose()
  b.r.dispose()
})

test('late join applies a full baseline and preserves handles across deltas', () => {
  const { r, created, removed } = replica()
  assert.equal(r.apply({ rev: 4, rows: [[7, 1, { hp: 3 }], [8, 2, { hp: 1 }]] }), true)
  const first = r.get(7)
  assert.equal(created.length, 2)
  assert.equal(
    r.apply({
      rev: 5,
      patch: [[0, 2, { hp: 2 }]],
    }),
    true,
  )
  assert.equal(r.get(7), first)
  assert.equal(first.properties.hp, 2)
  assert.equal(r.size, 2)
  assert.deepEqual(removed, [])
  r.dispose()
})

test('reconnect fences stale epochs and expects a new baseline', () => {
  const { r, created, removed } = replica()
  assert.equal(r.apply({ rev: 1, rows: [[3, 1, { n: 1 }]] }), true)
  const handle = r.get(3)
  const staleEpoch = r.epoch
  r.reconnect(2)
  assert.equal(r.baselineReady, false)
  assert.equal(r.writeLocal(3, { n: 9 }), false)
  assert.equal(r.apply({ rev: 2, rows: [[3, 1, { n: 9 }]] }, staleEpoch), false)
  assert.equal(r.get(3), handle)
  assert.equal(handle.properties.n, 1)
  assert.throws(() => r.apply({ rev: 2, patch: [] }, 2))
  assert.equal(r.apply({ rev: 1, rows: [[3, 1, { n: 4 }], [4, 2, { n: 0 }]] }, 2), true)
  assert.equal(r.baselineReady, true)
  assert.equal(r.get(3), handle)
  assert.equal(handle.properties.n, 4)
  assert.equal(r.size, 2)
  assert.equal(created.length, 2)
  assert.deepEqual(removed, [])
  r.dispose()
})

test('despawn removes entities omitted from the authoritative snapshot', () => {
  const { r, removed } = replica()
  r.apply({ rev: 1, rows: [[1, 1, {}], [2, 1, {}]] })
  r.apply({ rev: 2, remove: [0], insert: [], patch: [] })
  assert.equal(r.size, 1)
  assert.equal(r.get(1), undefined)
  assert.equal(r.get(2).id, 2)
  assert.deepEqual(removed, [1])
  r.dispose()
})

test('malformed delta leaves entities unchanged and demands a replacement', () => {
  const { r, updated, removed } = replica()
  r.apply({ rev: 1, rows: [[5, 1, { ok: true }]] })
  const before = r.get(5).properties.ok
  const updates = updated.length
  assert.throws(() => r.apply({ rev: 3, patch: [] }))
  assert.equal(r.get(5).properties.ok, before)
  assert.equal(updated.length, updates)
  assert.deepEqual(removed, [])
  assert.throws(() => r.apply({ rev: 2, patch: [[0, 2, { ok: false }]] }))
  assert.equal(r.apply({ rev: 9, rows: [[5, 1, { ok: false }]] }), true)
  assert.equal(r.get(5).properties.ok, false)
  r.dispose()
})

test('ownership transfer reports callback and revokes prior local writes', () => {
  const { r, ownership, updated } = replica({ localOwner: 1, allowlist: ['pose', 'held'] })
  r.apply({ rev: 1, rows: [[10, 1, { pose: [0, 0], held: true }]] })
  assert.equal(r.writeLocal(10, { pose: [1, 1] }), true)
  assert.deepEqual(r.get(10).properties.pose, [1, 1])
  const afterLocal = updated.length
  r.apply({ rev: 2, patch: [[0, 1, 2, 2, { pose: [9, 9], held: false }]] })
  assert.deepEqual(ownership, [[10, 2, 1]])
  assert.equal(r.writeLocal(10, { pose: [3, 3] }), false)
  assert.deepEqual(r.get(10).properties, { pose: [9, 9], held: false })
  assert.ok(updated.length > afterLocal)
  r.dispose()
})

test('allowlist redacts projected keys and rejects forbidden local writes', () => {
  const { r } = replica({
    localOwner: 4,
    allowlist: ['visible'],
    project(row) {
      return { owner: row[1], properties: { visible: row[2], secret: row[3] } }
    },
  })
  r.apply({ rev: 1, rows: [[1, 4, 'shown', 'hidden']] })
  assert.deepEqual(r.get(1).properties, { visible: 'shown' })
  assert.equal(r.writeLocal(1, { visible: 'mine' }), true)
  assert.throws(() => r.writeLocal(1, { secret: 'leak' }))
  assert.equal(r.get(1).properties.visible, 'mine')
  assert.equal(Object.hasOwn(r.get(1).properties, 'secret'), false)
  r.dispose()
})

test('invalid projection aborts before entity changes and clears the stream', () => {
  let calls = 0
  const { r, created } = replica({
    project(row) {
      calls++
      if (row[0] === 2) throw Error('bad projection')
      return { owner: row[1], properties: { ...(row[2] ?? {}) } }
    },
  })
  r.apply({ rev: 1, rows: [[1, 1, { ok: true }]] })
  assert.throws(() => r.apply({ rev: 2, rows: [[1, 1, { ok: false }], [2, 1, {}]] }))
  assert.equal(r.get(1).properties.ok, true)
  assert.equal(created.length, 1)
  assert.ok(calls >= 2)
  assert.throws(() => r.apply({ rev: 3, patch: [] }))
  assert.equal(r.apply({ rev: 4, rows: [[1, 1, { ok: false }]] }), true)
  assert.equal(r.get(1).properties.ok, false)
  r.dispose()
})

test('stale full snapshot in the current epoch is rejected without resetting baseline', () => {
  const { r } = replica()
  r.apply({ rev: 5, rows: [[1, 1, { v: 1 }]] })
  assert.equal(r.baselineReady, true)
  assert.equal(r.apply({ rev: 3, rows: [[1, 1, { v: 99 }]] }), false)
  assert.deepEqual(r.get(1).properties, { v: 1 })
  assert.equal(
    r.apply({
      rev: 6,
      patch: [[0, 2, { v: 2 }]],
    }),
    true,
  )
  assert.deepEqual(r.get(1).properties, { v: 2 })
  r.dispose()
})

test('authoritative update clears local prediction when owner is unchanged', () => {
  const { r, updated } = replica({ localOwner: 1, allowlist: ['x'] })
  r.apply({ rev: 1, rows: [[1, 1, { x: 0 }]] })
  assert.equal(r.writeLocal(1, { x: 5 }), true)
  assert.equal(r.get(1).properties.x, 5)
  const n = updated.length
  r.apply({ rev: 2, patch: [[0, 2, { x: 9 }]] })
  assert.equal(r.get(1).properties.x, 9)
  assert.ok(updated.length > n)
  r.dispose()
})

test('writeLocal requires baseline after malformed projection', () => {
  const { r } = replica({
    localOwner: 1,
    allowlist: ['k'],
    project(row) {
      if (row[0] === 2) throw Error('bad row')
      return { owner: row[1], properties: { ...(row[2] ?? {}) } }
    },
  })
  r.apply({ rev: 1, rows: [[1, 1, { k: 1 }]] })
  assert.throws(() => r.apply({ rev: 2, rows: [[1, 1, { k: 2 }], [2, 1, {}]] }))
  assert.equal(r.baselineReady, false)
  assert.equal(r.writeLocal(1, { k: 3 }), false)
  assert.throws(() => r.apply({ rev: 3, patch: [[0, 2, { k: 4 }]] }))
  assert.equal(r.apply({ rev: 4, rows: [[1, 1, { k: 4 }]] }), true)
  assert.equal(r.writeLocal(1, { k: 5 }), true)
  assert.equal(r.get(1).properties.k, 5)
  r.dispose()
})

test('dispose releases remaining handles', () => {
  const { r, removed } = replica()
  r.apply({ rev: 1, rows: [[1, 1, {}], [2, 1, {}]] })
  r.dispose()
  assert.equal(r.size, 0)
  assert.deepEqual(removed.sort(), [1, 2])
  assert.throws(() => r.apply({ rev: 2, rows: [] }))
})

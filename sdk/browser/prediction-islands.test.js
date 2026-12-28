import test from 'node:test'
import assert from 'node:assert/strict'
import {predictionIslands} from './prediction-islands.js'

function body(id, x, z, extras = {}) {
  return {id, x, z, vx: 0, vz: 0, radius: 0.4, ...extras}
}

test('defaults and a single body form one sorted island', () => {
  assert.deepEqual(predictionIslands([body(7, 0, 0)]), [[7]])
  assert.deepEqual(
    predictionIslands([body(3, 0, 0), body(1, 0.2, 0)]),
    [[1, 3]],
  )
})

test('fast crossing merges bodies that overlap only later in the horizon', () => {
  const left = body(2, 0, 0, {vx: 8})
  const right = body(1, 3, 0, {vx: -8})
  assert.deepEqual(predictionIslands([left, right]), [[1, 2]])
  assert.deepEqual(
    predictionIslands([left, right], {horizon: 0.05}),
    [[1], [2]],
  )
  assert.deepEqual(
    predictionIslands([left, right], {horizon: 0}),
    [[1], [2]],
  )
  // Meet mid-horizon, then separate again before t = horizon.
  const tunnelLeft = body(2, 0, 0, {vx: 20})
  const tunnelRight = body(1, 3, 0, {vx: -20})
  assert.deepEqual(predictionIslands([tunnelLeft, tunnelRight]), [[1, 2]])
})

test('separated stationary bodies stay in distinct islands', () => {
  assert.deepEqual(
    predictionIslands([body(4, 0, 0), body(9, 10, 0), body(2, 0, 8)]),
    [[2], [4], [9]],
  )
  assert.deepEqual(
    predictionIslands([
      body(1, 0, 0, {vx: 8}),
      body(2, 3, 0, {vx: 8}),
    ]),
    [[1], [2]],
  )
  assert.deepEqual(
    predictionIslands([body(1, 0, 0), body(2, 0.9, 0)], {margin: 0}),
    [[1], [2]],
  )
  assert.deepEqual(
    predictionIslands([body(1, 0, 0), body(2, 0.9, 0)]),
    [[1, 2]],
  )
})

test('hysteresis keeps a previous island until the extra band is cleared', () => {
  const near = [body(1, 0, 0), body(2, 2, 0)]
  assert.deepEqual(predictionIslands(near), [[1], [2]])
  assert.deepEqual(predictionIslands(near, {previous: [[2, 1]]}), [[1, 2]])
  assert.deepEqual(predictionIslands(near, {previous: [[1], [2]]}), [[1], [2]])
  const far = [body(1, 0, 0), body(2, 3, 0)]
  assert.deepEqual(predictionIslands(far, {previous: [[1, 2]]}), [[1], [2]])
})

test('chained contacts of four or more bodies including a prop form one island', () => {
  const chain = [
    body(4, 3.6, 0),
    body(1, 0, 0),
    body(10, 1.2, 0, {vx: 0, vz: 0}),
    body(3, 2.4, 0),
    body(2, 1.2, 1.2),
  ]
  // 1-10-3-4 lie on a line; 2 touches the prop. Ends do not overlap pairwise.
  assert.deepEqual(predictionIslands(chain), [[1, 2, 3, 4, 10]])
  assert.deepEqual(
    predictionIslands([
      body(1, 0, 0),
      body(2, 1.2, 0),
      body(3, 2.4, 0),
      body(4, 3.6, 0),
    ]),
    [[1, 2, 3, 4]],
  )
})

test('malformed bodies, options and previous groups fail closed', () => {
  const ok = [body(1, 0, 0)]
  const bad = [
    () => predictionIslands(),
    () => predictionIslands(null),
    () => predictionIslands([]),
    () => predictionIslands(Array.from({length: 129}, (_, i) => body(i, i, 0))),
    () => predictionIslands([{id: 1, x: 0, z: 0, vx: 0, vz: 0}]),
    () => predictionIslands([{id: 1.5, x: 0, z: 0, vx: 0, vz: 0, radius: 1}]),
    () => predictionIslands([body(1, NaN, 0)]),
    () => predictionIslands([body(1, 0, 0, {radius: -0.1})]),
    () => predictionIslands([body(1, 0, 0), body(1, 1, 0)]),
    () => predictionIslands(ok, null),
    () => predictionIslands(ok, {horizon: -1}),
    () => predictionIslands(ok, {margin: Infinity}),
    () => predictionIslands(ok, {hysteresis: NaN}),
    () => predictionIslands(ok, {previous: null}),
    () => predictionIslands(ok, {previous: [[]]}),
    () => predictionIslands(ok, {previous: [[2]]}),
    () => predictionIslands([body(1, 0, 0), body(2, 1, 0)], {previous: [[1], [1, 2]]}),
  ]
  for (const run of bad) assert.throws(run, /Invalid prediction islands/)
  assert.equal(predictionIslands(Array.from({length: 128}, (_, i) => body(i, i * 10, 0))).length, 128)
})

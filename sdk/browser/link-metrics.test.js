import test from 'node:test'
import assert from 'node:assert/strict'
import {measureLink} from './link-metrics.js'

test('null when empty, no finite samples, or last two are null', () => {
  assert.equal(measureLink([], 10), null)
  assert.equal(measureLink([NaN, Infinity, undefined], 10), null)
  assert.equal(measureLink([null, null], 10), null)
  assert.equal(measureLink([40, 50, null, null], 10), null)
})

test('median is rounded average of the middle pair of sorted finite samples', () => {
  assert.deepEqual(measureLink([7], 100), {median: 7, unstable: false})
  assert.deepEqual(measureLink([1, 2], 100), {median: 2, unstable: false})
  assert.deepEqual(measureLink([9, 1, 5], 100), {median: 5, unstable: false})
  assert.deepEqual(measureLink([10, 1, 4, 7], 100), {median: 6, unstable: false})
})

test('unstable when nonfinite present or at least two exceed max(good, median*1.6)', () => {
  assert.deepEqual(measureLink([10, 12, null], 100), {median: 11, unstable: true})
  assert.deepEqual(measureLink([10, 10, 10, 200, 200], 50), {median: 10, unstable: true})
  assert.deepEqual(measureLink([100, 100, 200, 200], 300), {median: 150, unstable: false})
  assert.deepEqual(measureLink([100, 100, 250], 50), {median: 100, unstable: false})
  assert.deepEqual(measureLink([100, 100, 250, 250], 50), {median: 175, unstable: false})
})

test('does not mutate inputs', () => {
  const samples = [3, 1, 2, null]
  const copy = samples.slice()
  measureLink(samples, 10)
  assert.deepEqual(samples, copy)
})

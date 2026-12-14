import test from 'node:test'
import assert from 'node:assert/strict'
import {predictInteraction, correctionMs} from './interaction.js'

const ok = {free: true, ageMs: 0, reachablePeers: 0, contested: false, rttMs: 50}

test('predictInteraction predicts only when fresh free uncontested low-rtt with known peers', () => {
  assert.equal(predictInteraction(ok), 'predict')
  assert.equal(predictInteraction({...ok, ageMs: 150}), 'predict')
  assert.equal(predictInteraction({...ok, ageMs: 151}), 'preview')
  assert.equal(predictInteraction({...ok, reachablePeers: null}), 'preview')
  assert.equal(predictInteraction({...ok, reachablePeers: 1}), 'preview')

  assert.equal(predictInteraction({...ok, contested: true}), 'preview')
  assert.equal(predictInteraction({...ok, rttMs: 350}), 'predict')
  assert.equal(predictInteraction({...ok, rttMs: 351}), 'preview')
  assert.equal(predictInteraction({...ok, free: false}), 'preview')
  assert.equal(predictInteraction({...ok, free: null}), 'preview')
})

test('correctionMs scales with distance and disables when unsafe', () => {
  assert.equal(correctionMs(0, false), 0)
  assert.equal(correctionMs(2, false), 0)
  assert.equal(correctionMs(0, true), 50)
  assert.equal(correctionMs(0.03, true), 50)
  assert.equal(correctionMs(0.031, true), 100)
  assert.equal(correctionMs(0.2, true), 100)
  assert.equal(correctionMs(0.21, true), 200)
  assert.equal(correctionMs(1, true), 200)
  assert.equal(correctionMs(1.01, true), 300)
})

test('unknown inputs never grant optimistic prediction',()=>{
  for (const k of Object.keys(ok)) assert.equal(predictInteraction({...ok,[k]:undefined}),'preview')
  assert.equal(predictInteraction({...ok,ageMs:NaN}),'preview')
  assert.equal(correctionMs(NaN,true),0)
})

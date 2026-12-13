import test from 'node:test'
import assert from 'node:assert/strict'
import {predictionJournal} from './motion.js'

test('partial confirmations replay only outstanding input and keep the unsent tail',()=>{
  const j=predictionJournal(3),add=(s,i)=>s+i
  for(const i of [1,2,3])assert.ok(j.append(i))
  assert.equal(j.append(4),false)
  assert.deepEqual(j.batch(2),{first:1,inputs:[1,2]})
  assert.equal(j.reconcile(1,10,add),15)
  assert.equal(j.reconcile(0,100,add),undefined)
  assert.ok(j.append(4))
  assert.deepEqual(j.batch(2),{first:2,inputs:[2,3]})
  assert.equal(j.reconcile(4,19,add),19)
  assert.equal(j.pending,0)
})
test('failed replay or impossible ack leaves the journal intact',()=>{
  const j=predictionJournal(2)
  j.append(1);j.append(2)
  assert.throws(()=>j.reconcile(3,0,()=>0))
  assert.throws(()=>j.reconcile(1,0,()=>{throw Error('missing terrain')}))
  assert.deepEqual(j.batch(2),{first:1,inputs:[1,2]})
})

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

test('wrapped append, batch and ack keep order without losing the unacked tail',()=>{
  const j=predictionJournal(4),add=(s,i)=>s+i
  for(const i of [10,20,30,40])assert.ok(j.append(i))
  assert.equal(j.reconcile(2,0,add),70)
  assert.equal(j.ack,2)
  assert.equal(j.pending,2)
  assert.ok(j.append(50))
  assert.ok(j.append(60))
  assert.equal(j.append(70),false)
  assert.deepEqual(j.batch(3),{first:3,inputs:[30,40,50]})
  assert.deepEqual(j.batch(10),{first:3,inputs:[30,40,50,60]})
  assert.equal(j.reconcile(5,100,add),160)
  assert.equal(j.pending,1)
  assert.deepEqual(j.batch(1),{first:6,inputs:[60]})
  assert.equal(j.reconcile(6,160,add),160)
  assert.equal(j.pending,0)
})

test('throwing replay after wrap leaves head and unacked commands untouched',()=>{
  const j=predictionJournal(3)
  j.append('a');j.append('b');j.append('c')
  assert.equal(j.reconcile(1,'',(s,i)=>s+i),'bc')
  assert.ok(j.append('d'))
  assert.throws(()=>j.reconcile(3,'',(s,i)=>{
    if(i==='d')throw Error('boom')
    return s+i
  }))
  assert.equal(j.ack,1)
  assert.equal(j.pending,3)
  assert.deepEqual(j.batch(3),{first:2,inputs:['b','c','d']})
})

test('stale and invalid confirmations do not drop pending inputs',()=>{
  const j=predictionJournal(3),add=(s,i)=>s+i
  j.append(1);j.append(2)
  assert.throws(()=>j.reconcile(-1,0,add))
  assert.throws(()=>j.reconcile(1.5,0,add))
  assert.throws(()=>j.reconcile(3,0,add))
  assert.deepEqual(j.batch(2),{first:1,inputs:[1,2]})
  assert.equal(j.reconcile(1,0,add),2)
  assert.equal(j.reconcile(0,0,add),undefined)
  assert.deepEqual(j.batch(1),{first:2,inputs:[2]})
  assert.equal(j.pending,1)
})

test('repeated snapshots with the same ack re-predict without consuming inputs',()=>{
  const j=predictionJournal(3),add=(s,i)=>s+i
  j.append(2);j.append(5)
  assert.equal(j.reconcile(0,10,add),17)
  assert.equal(j.reconcile(0,10,add),17)
  assert.equal(j.ack,0)
  assert.equal(j.pending,2)
  assert.equal(j.reconcile(2,10,add),10)
  assert.equal(j.pending,0)
})

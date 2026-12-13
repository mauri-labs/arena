import test from 'node:test'
import assert from 'node:assert/strict'
import {signalChannel} from './session.js'
test('signals are sent once and replayed snapshots do not restart them',()=>{
 const s=signalChannel(),pose=[1,2,3,4]
 assert.ok(s.queue('a',2))
 assert.ok(!s.queue('b'))
 assert.deepEqual(s.packet(pose),{pose,code:'a',target:2})
 assert.equal(s.packet(pose),pose)
 assert.ok(s.receive(2,[2,'a',0]))
 assert.ok(!s.receive(2,[2,'a',0]))
 assert.ok(!s.receive(2,[1,'a',0]))
 assert.ok(s.receive(3,[1,'a',0]))
 s.queue('b',2);s.remove(2)
 assert.equal(s.packet(pose),pose)
 s.reset();assert.ok(s.receive(3,[1,'a',0]))
})
test('replies carry the invitation sequence and paired effects deduplicate by sender',()=>{
 const s=signalChannel(),pose=[0,0,0,0]
 assert.ok(!s.queue('accept',3,0))
 assert.ok(!s.queue('accept',0,4))
 assert.ok(s.queue('accept',3,4))
 assert.deepEqual(s.packet(pose),{pose,code:'accept',target:3,invite:4})
 assert.ok(s.receive(3,[4,'link',7]))
 assert.ok(s.receive(3,[5,'pair:link',7]))
 assert.ok(!s.receive(3,[5,'pair:link',7]))
})
test('a valid release takes priority over a queued action',()=>{
 const s=signalChannel(),pose=[0,0,0,0]
 assert.ok(s.queue('wave'))
 assert.ok(!s.queue('release',2,0))
 assert.ok(s.queue('release',2,9))
 assert.ok(!s.queue('wave'))
 assert.deepEqual(s.packet(pose),{pose,code:'release',target:2,invite:9})
})
test('brief interest loss cannot replay a one-shot, reconnect clears history',()=>{
 let now=0
 const s=signalChannel({retainMs:5000,clock:()=>now})
 assert.ok(s.receive(2,[1,'wave',0]))
 s.remove(2);now=200
 assert.equal(s.receive(2,[1,'wave',0]),false)
 s.remove(2);now=6000
 assert.ok(s.receive(2,[1,'wave',0]))
 s.reset()
 assert.ok(s.receive(2,[1,'wave',0]))
})

import test from 'node:test'
import assert from 'node:assert/strict'
import {rowStream} from './session.js'
test('row stream clears revoked values, preserves previous snapshots and fences gaps',()=>{
 const stream=rowStream(),rows=[[7,[1,2],'private-to-recipient'],[8]]
 stream.read({rev:1,rows})
 stream.read({rev:2,patch:[]})
 assert.deepEqual(stream.read({rev:3,patch:[[0,1,[2,3],2,null]]}),[[7,[2,3],null],[8]])
 assert.equal(rows[0][2],'private-to-recipient')
 assert.throws(()=>stream.read({rev:5,patch:[]}))
 assert.throws(()=>stream.read({rev:4,patch:[]}))
 assert.deepEqual(stream.read({rev:6,rows:[]}),[])
 stream.reset()
 assert.throws(()=>stream.read({rev:7,patch:[]}))
})
test('reject ambiguous rows, identity mutations and invalid indices atomically',()=>{
 const s=rowStream()
 assert.throws(()=>s.read({rev:1,rows:[[7],[7]]}))
 for(const patch of [[[0,0,4]],[[0,2,4]],[[1,1,4]],[[0,1]],[[0,1,4],[0,1,5]]]){
  const rows=s.read({rev:1,rows:[[7,null]]})
  assert.throws(()=>s.read({rev:2,patch}))
  assert.deepEqual(rows,[[7,null]])
 }
})
test('component changes preserve baselines and cannot resize arrays or bypass column ordering',()=>{
 const s=rowStream(),rows=[[5,[1,2,3,4],true]]
 s.read({rev:1,rows})
 assert.deepEqual(s.read({rev:2,patch:[[0,-1,[3,9],2,false]]}),[[5,[1,2,3,9],false]])
 assert.equal(rows[0][1][3],4)
 for(const patch of [[0,-1,[4,0]],[0,-2,[0,1]],[0,-1,[1,2],1,null],[0,-1,[1]]]){
   s.read({rev:1,rows})
   assert.throws(()=>s.read({rev:2,patch:[patch]}))
 }
})
test('membership removes old slots, inserts final slots and patches retained poses atomically',()=>{
 const s=rowStream(),row=(id,x=0)=>[id,[x,0,0,0]]
 const before=[1,2,4,5].map(id=>row(id))
 s.read({rev:1,rows:before})
 const after=s.read({rev:2,remove:[0,3],insert:[[1,row(3)]],patch:[[2,-1,[0,9]]]})
 assert.deepEqual(after,[row(2),row(3),row(4,9)])
 assert.deepEqual(before[2],row(4))
 assert.deepEqual(s.read({rev:3,remove:[],insert:[[0,row(1)]],patch:[[3,1,null]]})[3],[4,null])
 for(const edit of [{remove:[0,0],insert:[]},{remove:[9],insert:[]},{remove:[],insert:[[0,row(2)]]},{remove:[],insert:[[5,row(8)]]},{remove:[0]}]){
   s.read({rev:1,rows:before})
   assert.throws(()=>s.read({rev:2,patch:[],...edit}))
   assert.throws(()=>s.read({rev:2,patch:[]}))
 }
})

test('packed vectors use final slots, preserve old rows and reject malformed edits atomically',()=>{
 const s=rowStream(),rows=Array.from({length:8},(_,i)=>[i,[0,0,0],true])
 const reset=()=>s.read({rev:1,rows})
 const packed=Uint8Array.of(0x00,0x05,0x00,0x00,0xc0,0x3f,0x00,0x00,0x00,0xc0,0x02,0x02,0x00,0x00,0x80,0x40)
 const host=new Uint8Array(4+packed.length+4)
 host.set(packed,4)
 const vectors=[1,host.subarray(4,4+packed.length),'xor1']
 reset()
 const result=s.read({rev:2,remove:[1],insert:[[7,[9,[0,0,0],true]]],patch:[[4,2,null]],vectors})
 assert.deepEqual(result[0],[0,[1.5,0,-2],true])
 assert.deepEqual(result[2],[3,[0,4,0],true])
 assert.equal(result[4][2],null)
 assert.deepEqual(rows[0][1],[0,0,0])
 for(const bad of [
  new Uint8Array(0),
  Uint8Array.of(0x80),
  Uint8Array.of(0x00),
  Uint8Array.of(0x00,0x00),
  Uint8Array.of(0x00,0x20,0x00,0x00,0x00,0x00),
  Uint8Array.of(0x00,0x01,0x00,0x00,0x80,0x7f),
  Uint8Array.of(0x10,0x01,0x00,0x00,0x00,0x00),
  Uint8Array.of(0x01,0x08,0x00),
  Uint8Array.of(0x01,0x01,0xff,0xff,0xff,0xff,0x10),
  Uint8Array.of(0x00,0x01,0x00),
 ]){
   reset()
   assert.throws(()=>s.read({rev:2,patch:[],vectors:[1,bad,'xor1']}))
   assert.throws(()=>s.read({rev:2,patch:[]}))
 }
 reset()
 const mixed=s.read({rev:2,patch:[[2,2,null]],vectors})
 assert.deepEqual(mixed[2],[2,[0,4,0],null])
 assert.deepEqual(rows[2],[2,[0,0,0],true])
 for(const edit of [[2,1,[1,2,3]],[2,-1,[0,1]]]){
   reset()
   assert.throws(()=>s.read({rev:2,patch:[edit],vectors}))
   assert.throws(()=>s.read({rev:2,patch:[]}))
   assert.deepEqual(rows[0],[0,[0,0,0],true])
 }
 reset()
 assert.throws(()=>s.read({rev:2,patch:[],remove:[0],insert:[[0,rows[0]]],vectors}))
})

import {catalogReader} from './session.js'
test('catalog records match the Rust vector and preserve absent fields',()=>{
 const read=catalogReader({z:[false,true],a:[null],m:[0,1]})
 assert.deepEqual(read('BAC'),{a:null,z:true})
 assert.deepEqual(read('ABB'),{m:0,z:false})
 for(const invalid of ['BA','BAAA','B!C','BAD',null])assert.throws(()=>read(invalid))
 assert.throws(()=>catalogReader({a:[1,1]}))
 assert.throws(()=>catalogReader({a:Array.from({length:64},(_,i)=>i)}))
})

test('relative motion preserves bits across revisions and rejects missing baselines',()=>{
 const xor=Uint8Array.of(0x01,0x01,0x01)
 const s=rowStream(),packet={rev:2,patch:[],vectors:[1,xor,'xor1']}
 const rows=[[0,[1]]]
 s.read({rev:1,rows})
 assert.equal(s.read(packet)[0][1][0],1+2**-23)
 assert.equal(s.read({...packet,rev:3})[0][1][0],1)
 assert.equal(rows[0][1][0],1)
 for(const old of [null,'1',0.1]){
   s.read({rev:1,rows:[[0,[old]]]})
   assert.throws(()=>s.read(packet))
 }
 s.read({rev:1,rows})
 assert.throws(()=>s.read({...packet,vectors:[1,xor]}))
 assert.throws(()=>s.read({...packet,vectors:[1,Uint8Array.of(0x01),'xor1']}))
})

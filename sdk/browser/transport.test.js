import test from 'node:test'
import assert from 'node:assert/strict'
import {getEventListeners} from 'node:events'
import {gameConnector} from './transport.js'
import {encode,decode} from './msgpack.js'

function fixture(t,ready=Promise.resolve()){
  const sessions=[],writes=[],packets=[]
  class Transport{
    constructor(){
      sessions.push(this)
      this.ready=ready
      this.closed=new Promise(resolve=>this.end=resolve)
      this.datagrams={
        writable:new WritableStream({write:data=>packets.push(data)}),
        readable:new ReadableStream({start:c=>this.states=c}),
        maxDatagramSize:64
      }
      this.stream={
        readable:new ReadableStream({start:c=>this.rx=c}),
        writable:new WritableStream({write:data=>writes.push(data)})
      }
    }
    close(){this.calls=(this.calls||0)+1;this.end({closeCode:0})}
    createBidirectionalStream(){return this.stream}
  }
  const previous=globalThis.WebTransport
  globalThis.WebTransport=Transport
  t.after(()=>{if(previous)globalThis.WebTransport=previous;else delete globalThis.WebTransport})
  return {sessions,writes,packets}
}
const flush=()=>new Promise(resolve=>setImmediate(resolve))

test('abort pending QUIC without opening fallback or retaining listeners', async t=>{
  const {sessions}=fixture(t,new Promise(()=>{}))
  const controller=new AbortController(),signal=controller.signal
  const opening=gameConnector()({url:'https://example.invalid',signal})
  controller.abort()
  await assert.rejects(opening,{name:'AbortError'})
  assert.equal(sessions[0].calls,1)
  assert.equal(getEventListeners(signal,'abort').length,0)
})

test('event barrier, size limit, fragmented stream, independent state and teardown',async t=>{
  const {sessions,writes,packets}=fixture(t)
  const controller=new AbortController(),signal=controller.signal
  const socket=await gameConnector()({url:'https://example.invalid',signal,replaceable:Array.isArray})
  const wt=sessions[0],seen=[]
  socket.onstate=p=>seen.push(p)
  socket.onmessage=e=>seen.push(e.data)
  socket.send('ticket')
  socket.send([1])
  socket.send([2])
  await flush()
  socket.send({event:3})
  socket.send([4])
  await flush()
  socket.send(Array(70).fill(1))
  await flush()
  assert.deepEqual(writes.map(b=>new DataView(b.buffer,b.byteOffset,b.byteLength).getUint32(4)),[1,2,4,6])
  assert.deepEqual(packets.map(b=>new DataView(b.buffer,b.byteOffset,b.byteLength).getUint32(4)),[2,4])
  assert.equal(decode(writes[2].slice(12)).event,3)
  wt.states.enqueue(encode([7]))
  await flush()
  const event=encode({event:8})
  wt.rx.enqueue(Uint8Array.of(0,0))
  wt.rx.enqueue(Uint8Array.of(0,event.length,...event,0,0,0,1,9))
  await flush()
  assert.deepEqual(seen,[[7],{event:8},9])
  controller.abort()
  socket.close()
  await flush()
  assert.equal(wt.calls,1)
  for(const channel of [wt.stream,wt.datagrams]){
    assert.equal(channel.readable.locked,false)
    assert.equal(channel.writable.locked,false)
  }
  assert.equal(getEventListeners(signal,'abort').length,0)
})

test('oversize body rejects before sequence advances',async t=>{
  const {writes,packets}=fixture(t)
  const socket=await gameConnector()({url:'https://example.invalid',replaceable:()=>false})
  socket.send('ticket')
  await flush()
  assert.equal(writes.length,1)
  assert.equal(packets.length,0)
  const huge=Array(4100).fill(1)
  assert.throws(()=>socket.send(huge),/msgpack output too large/)
  socket.send({ok:true})
  await flush()
  assert.equal(writes.length,2)
  assert.equal(new DataView(writes[1].buffer,writes[1].byteOffset).getUint32(4),2)
})

test('datagram uses real maxDatagramSize; owned frames stay binary',async t=>{
  const {writes,packets}=fixture(t)
  const socket=await gameConnector()({url:'https://example.invalid',replaceable:Array.isArray})
  socket.send('ticket')
  socket.send([0])
  socket.send([1,2,3])
  await flush()
  assert.equal(writes.length,2)
  assert.equal(packets.length,1)
  assert.ok(packets[0] instanceof Uint8Array)
  assert.equal(packets[0].byteLength,encode([1,2,3],{prefix:8}).byteLength)
  assert.ok(writes.every(b=>b instanceof Uint8Array))
  assert.deepEqual(decode(packets[0].subarray(8)),[1,2,3])
  const oversized=Array(60).fill(1)
  assert.ok(encode(oversized).byteLength+8>64)
  socket.send(oversized)
  await flush()
  assert.equal(packets.length,1)
  assert.equal(writes.length,3)
})

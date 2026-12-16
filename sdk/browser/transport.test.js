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
  const socket=await gameConnector()({url:'https://example.invalid',signal,replaceable:s=>s.startsWith('[')})
  const wt=sessions[0],seen=[]
  socket.onstate=p=>seen.push(p)
  socket.onmessage=e=>seen.push(JSON.parse(e.data))
  socket.send('ticket')
  socket.send('[1]')
  socket.send('[2]')
  await flush()
  socket.send('{"event":3}')
  socket.send('[4]')
  await flush()
  socket.send(JSON.stringify(Array(70).fill(1)))
  await flush()
  assert.deepEqual(writes.map(b=>new DataView(b.buffer).getUint32(4)),[1,2,4,6])
  assert.deepEqual(packets.map(b=>new DataView(b.buffer).getUint32(4)),[2,4])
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

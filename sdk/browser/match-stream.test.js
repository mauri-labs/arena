import test from 'node:test'
import assert from 'node:assert/strict'
import {MatchFrames} from "./match-v1.js"

const CLOSE = 0x80000000

function be32(n) {
  const bytes = new Uint8Array(4)
  new DataView(bytes.buffer).setUint32(0, n)
  return bytes
}

function concat(...parts) {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0))
  let o = 0
  for (const p of parts) {
    out.set(p, o)
    o += p.length
  }
  return out
}

function dataFrame(payload) {
  return concat(be32(payload.length), payload)
}

test('decodes normal frames, pings and close controls', () => {
  const frames = new MatchFrames(16)
  const payload = Uint8Array.of(1, 2, 3)
  assert.deepEqual(frames.push(dataFrame(payload)), [{data: payload}])
  assert.deepEqual(frames.push(be32(0)), [{ping: true}])
  assert.deepEqual(frames.push(be32(CLOSE + 4403)), [{closeCode: 4403}])
  assert.deepEqual(frames.push(be32(CLOSE + 65535)), [{closeCode: 65535}])
})

test('coalesces multiple frames and accepts arbitrary byte splits', () => {
  const frames = new MatchFrames(16)
  const a = Uint8Array.of(0xaa)
  const b = Uint8Array.of(0xbb, 0xcc)
  const stream = concat(dataFrame(a), be32(0), be32(CLOSE + 4403), dataFrame(b))
  assert.deepEqual(frames.push(stream), [
    {data: a},
    {ping: true},
    {closeCode: 4403},
    {data: b},
  ])

  const split = new MatchFrames(16)
  const one = dataFrame(Uint8Array.of(9, 8, 7, 6))
  assert.deepEqual(split.push(one.subarray(0, 1)), [])
  assert.deepEqual(split.push(one.subarray(1, 3)), [])
  assert.deepEqual(split.push(one.subarray(3, 5)), [])
  assert.deepEqual(split.push(one.subarray(5)), [{data: Uint8Array.of(9, 8, 7, 6)}])

  const across = new MatchFrames(16)
  const pingClose = concat(be32(0), be32(CLOSE + 1001))
  assert.deepEqual(across.push(pingClose.subarray(0, 2)), [])
  assert.deepEqual(across.push(pingClose.subarray(2, 6)), [{ping: true}])
  assert.deepEqual(across.push(pingClose.subarray(6)), [{closeCode: 1001}])
})

test('rejects oversize payloads before allocation and malformed close codes', () => {
  const frames = new MatchFrames(16)
  assert.throws(() => frames.push(be32(17)))
  assert.throws(() => frames.push(be32(0x7fffffff)))
  assert.throws(() => frames.push(be32(CLOSE + 65536)))
  assert.throws(() => frames.push(be32(0xffffffff)))

  const ok = new MatchFrames(16)
  const max = new Uint8Array(16).fill(0x5a)
  assert.deepEqual(ok.push(dataFrame(max)), [{data: max}])
})

test('honors Uint8Array input offset without reading outside the view', () => {
  const frames = new MatchFrames(16)
  const payload = Uint8Array.of(0x10, 0x20, 0x30)
  const framed = dataFrame(payload)
  const host = new Uint8Array(8 + framed.length + 8)
  host.fill(0xff)
  host.set(framed, 8)
  const view = host.subarray(8, 8 + framed.length)
  assert.equal(view.byteOffset, 8)
  assert.deepEqual(frames.push(view), [{data: payload}])

  const partial = new MatchFrames(16)
  const junk = new Uint8Array(12)
  junk.fill(0xee)
  junk.set(be32(2), 4)
  junk[8] = 0xab
  junk[9] = 0xcd
  assert.deepEqual(partial.push(junk.subarray(4, 10)), [{data: Uint8Array.of(0xab, 0xcd)}])
})

import {connectMatch} from './match-v1.js'

test('codec rejection falls back before auth and cools down direct retries', async t => {
  const original = [globalThis.WebSocket,globalThis.WebTransport]
  t.after(()=>{ [globalThis.WebSocket,globalThis.WebTransport]=original })
  const writes=[], sockets=[]
  let probes=0
  globalThis.WebTransport=class {
    ready=Promise.resolve()
    closed=new Promise(()=>{})
    async createBidirectionalStream(){
      probes++
      return {
        writable:new WritableStream({write(chunk){writes.push([...chunk])}}),
        readable:new ReadableStream({start(c){c.enqueue(Uint8Array.of(99))}})
      }
    }
    close(){}
  }
  globalThis.WebSocket=class {
    static OPEN=1
    readyState=1
    constructor(_, protocols){this.protocol="arena.json.v1";assert.ok(protocols.includes(this.protocol));sockets.push(this);queueMicrotask(()=>this.onopen())}
    send(data){this.auth=JSON.parse(data)}
    close(){}
  }
  const client=connectMatch({context:{matchId:'m',ticket:'test',wtUrl:'https://example.org/wt/m',wsUrl:'wss://example.org/ws/m'}})
  t.after(()=>client.dispose())
  await new Promise(ok=>setImmediate(ok))
  assert.deepEqual(writes,[[2]])
  assert.equal(sockets[0].auth.ticket,'test')
  sockets[0].onclose({code:1006})
  await new Promise(ok=>setTimeout(ok,450))
  assert.equal(probes,1)
  assert.equal(sockets.length,2)
})

test('dispose while waiting for a stream prevents WS and ticket delivery',async t=>{
  const original=[globalThis.WebSocket,globalThis.WebTransport]
  t.after(()=>{ [globalThis.WebSocket,globalThis.WebTransport]=original })
  let opened=0,closed=0
  globalThis.WebTransport=class {
    ready=new Promise(()=>{})
    closed=new Promise(()=>{})
    close(){closed++}
  }
  globalThis.WebSocket=class {constructor(){opened++}}
  const client=connectMatch({context:{matchId:'m',ticket:'test',wtUrl:'https://example.org/wt/m',wsUrl:'wss://example.org/ws/m'}})
  await Promise.resolve()
  client.dispose()
  await new Promise(ok=>setImmediate(ok))
  assert.equal(closed,1)
  assert.equal(opened,0)
})

import test from 'node:test'
import assert from 'node:assert/strict'
import { socketSession, peerRoster } from './session.js'

test('replacing a socket fences delayed messages, admission and close', () => {
  const attempts = [], messages = []
  const session = socketSession({
    start(attempt) {
      attempts.push(attempt)
      attempt.attach({ readyState: 1, close() { this.readyState = 3 } }, {
        open: attempt.ready, message: event => messages.push(event.data)
      })
    }
  })
  session.connect()
  const first = session.socket
  const late = first.onmessage, close = first.onclose
  session.connect()
  late({ data: 'old' })
  close()
  attempts[0].stop()
  session.socket.onmessage({ data: 'new' })
  assert.equal(first.readyState, 3)
  assert.ok(attempts[0].signal.aborted)
  assert.deepEqual(messages, ['new'])
  session.stop()
  assert.equal(session.socket, undefined)
})

test('retry cancels on stop and resets after admission', t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const attempts = []
  const session = socketSession({
    initialDelay: 5, maxDelay: 20, handshakeTimeout: 10,
    start(attempt) {
      attempts.push(attempt)
      attempt.attach({ readyState: 0, close() {} }, { open() {}, message() {} })
    }
  })
  session.connect()
  t.mock.timers.tick(10)
  t.mock.timers.tick(5)
  assert.equal(attempts.length, 2)
  attempts[1].ready()
  session.socket.onclose()
  t.mock.timers.tick(5)
  assert.equal(attempts.length, 3)
  session.socket.onclose()
  session.stop()
  t.mock.timers.tick(100)
  assert.equal(attempts.length, 3)
})

test('roster follows identities, blends shortest yaw and snaps teleports', () => {
  const removed = []
  const peers = peerRoster({
    create: ([id]) => ({ id }), update: (peer, row) => { peer.name = row[2] },
    remove: peer => removed.push(peer.id), smoothing: Math.log(2), snapDistance: 4
  })
  peers.sync([[1,[0,0,0,3],'one'], [2,[0,0,0,0],'two']])
  peers.sync([[2,[50,0,0,0],'two'], [1,[2,0,0,-3],'renamed']])
  const poses = new Map()
  peers.sample(1, (id, pose, peer) => poses.set(id, {pose, peer}))
  assert.equal(poses.get(2).pose[0], 50)
  assert.equal(poses.get(1).pose[0], 1)
  assert.equal(poses.get(1).peer.name, 'renamed')
  assert.ok(Math.abs(poses.get(1).pose[3] - Math.PI) < 1e-6)
  peers.sync([[1,[2,0,0,-3],'renamed']])
  peers.move(2, [8,0,0,0])
  peers.move(1, [10,0,0,0])
  assert.equal(peers.size, 1)
  peers.sample(1, (id, pose) => assert.equal(pose[0], 10))
  assert.deepEqual(removed, [2])
})

test('terminal close can stop the attempt before automatic retry', () => {
  let failures = 0
  const session = socketSession({
    start({attach,stop}) {
      attach({readyState:1,close(){}}, {
        open(){}, message(){}, close(event){if(event.code===4001)stop()}
      })
    },
    disconnected(){failures++}
  })
  session.connect()
  session.socket.onclose({code:4001})
  assert.equal(failures,0)
  assert.equal(session.socket,undefined)
  session.connect()
  session.socket.onclose({code:1006})
  assert.equal(failures,1)
  session.stop()
})

test('independent sender survives delayed replies, skips idle and preserves pending edges under pressure',async()=>{
 const {startSnapshotSender,nearbySelection}=await import('./session.js')
 const sent=[],abort=new AbortController()
 let reads=0,edge=false
 const pose={kind:'pose'},edgePacket={kind:'edge'}
 const socket={readyState:1,bufferedAmount:20000,send:data=>sent.push(data)}
 const wait=()=>new Promise(r=>setTimeout(r,24))
 startSnapshotSender(socket,()=>{reads++;return {data:edge?edgePacket:pose,idleKey:edge?null:'idle'}},{period:5,signal:abort.signal})
 await wait()
 assert.equal(reads,0)
 socket.bufferedAmount=0
 await wait()
 assert.deepEqual(sent,[pose])
 edge=true
 await wait()
 abort.abort()
 const n=sent.length
 assert.ok(n>2)
 assert.equal(sent[sent.length-1],edgePacket)
 await wait()
 assert.equal(sent.length,n)
 const pick=nearbySelection(2,1)
 assert.deepEqual([...pick([[3,3],[2,2],[1,1]])],[1,2])
 assert.deepEqual([...pick([[3,1.5],[2,2],[1,1]])],[1,2])
 assert.deepEqual([...pick([[3,20],[2,2],[1,1]],[3])],[3,1])
})

test('packed vectors use final slots, preserve old rows and reject malformed edits atomically',async()=>{
 const {rowStream}=await import('./session.js')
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
  'AAUAAMA/AAAAwAICAACAQA==',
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

test('relative motion preserves bits across revisions and rejects missing baselines',async()=>{
 const {rowStream}=await import('./session.js')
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
 assert.throws(()=>s.read({...packet,vectors:[1,'AQEB','xor1']}))
})

test('server timeline interpolates across yaw wrap, holds on stalls and resets on teleport or clock discontinuity',()=>{
 let now=0
 const r=peerRoster({create:()=>null,clock:()=>now,smoothing:17,snapDistance:4})
 const push=(t,x,yaw=0)=>r.sync([[1,[x,0,0,yaw]]],1700000000000+t)
 function read(){let result;r.sample(.016,(_,p)=>result=p.slice());return result}
 push(0,0,3.1);now=100;push(100,1,-3.1);now=150
 assert.equal(read()[0],.5)
 assert.ok(Math.abs(read()[3]-Math.PI)<1e-6)
 now=350;assert.equal(read()[0],1)
 push(200,2);const previous=read()[0]
 now=351;push(300,3);assert.ok(read()[0]>=previous)
 now=450;push(400,30);assert.equal(read()[0],30)
 now=2100;push(500,31);assert.equal(read()[0],31)
 push(1,32);assert.equal(read()[0],32)
 r.sync([]);assert.equal(r.size,0)
})

test('different clock origins and paths recover the same pair phase despite publication wait',async()=>{
 const {serverClock}=await import('./session.js')
 for(const [origin,oneWay] of [[400,20],[99000,110]]){
   let t=0
   const c=serverClock(()=>origin+t)
   c.sent()
   t=2*oneWay+70
   c.observe({ack:1,receivedMs:8000+oneWay,serverMs:8070+oneWay})
   t=500
   assert.equal(c.now(),8500)
   c.sent()
   t=900
   c.observe({ack:2,receivedMs:8510,serverMs:8520})
   assert.equal(c.now(),8900)
   t=1000
   c.observe({ack:2,receivedMs:8510,serverMs:8900})
   assert.equal(c.now(),9000)
 }
})

test('finite pairs wait, seek once per frame, cancel on filtering and resume without replay',async()=>{
 const {timedPairs}=await import('./session.js'),events=[]
 const tick=timedPairs({start(){events.push('start');return true},seek(_,w,f){events.push(f)},stop(){events.push('stop')}})
 const rows=new Map([[1,{seq:4,to:2,action:'dance',begin:100,end:1100}]])
 for(const t of [10,100,350])tick(rows,t,()=>true)
 tick(rows,450,()=>false)
 tick(rows,850,()=>true)
 tick(rows,1100,()=>true)
 assert.deepEqual(events,['start',0,.25,'stop','start',.75,'stop'])
})

test('slow samples cross a cell continuously, promote after rest and snap teleports',()=>{
 let now=0
 const r=peerRoster({create:()=>null,clock:()=>now,smoothing:17,snapDistance:4,sampleIntervalMs:row=>row[2]})
 const push=(x,interval=500)=>r.sync([[1,[x,0,0,0],interval]],now+50000)
 function read(){
   let result
   r.sample(.02,(_,p,__,goal,time)=>result=[p[0],goal[0],time])
   return result
 }
 for(now=0;now<=3000;now+=20){
   if(now%100===0)push(18+2*Math.floor(now/500))
   const [x,goal,t]=read()
   if(now>=500){
     assert.ok(Math.abs(x-(18+(now-500)*.004))<1e-6)
     assert.equal(t,50000+now-500)
     assert.ok(x<=goal)
   }
 }
 for(;now<9000;now+=20){if(now%100===0)push(30);read()}
 push(30.4,0)
 read()
 for(now+=20;now<=9300;now+=20){if(now%100===0)push(30.4,0);read()}
 assert.equal(read()[0],30.4)
 push(100)
 assert.equal(read()[0],100)
 r.sync([],now+50001)
 assert.equal(r.size,0)
})

test('ordered bursts cannot replay backward or sprint through a held sample',()=>{
 let now=0,x=0
 const r=peerRoster({create:()=>null,clock:()=>now,smoothing:17,snapDistance:4})
 for(;now<2500;now+=10){
   const push=t=>r.sync([[1,[t*.004,0,0,0]]],10000+t)
   if(now===1400)for(let t=1100;t<1400;t+=100)push(t)
   if(now%100===0&&(now<=1000||now>=1400))push(now)
   r.sample(.01,(_,p)=>{
     assert.ok(p[0]>=x-1e-8&&p[0]-x<=.080001)
     x=p[0]
   })
 }
})

test('clock removes processing time, forgets stale samples on wake and keeps ack numbers',async()=>{
 const {serverClock}=await import('./session.js')
 let t=0
 const c=serverClock(()=>t)
 c.sent()
 t=380
 c.observe({ack:1,receivedMs:1175,serverMs:1205})
 assert.deepEqual(c.metrics(),{rttMs:350,jitterMs:0})
 c.sent()
 t+=300
 c.observe({ack:2,receivedMs:1510,serverMs:1550})
 assert.equal(c.metrics().jitterMs,11.25)
 const before=c.now()
 t+=6000
 assert.equal(c.now(),undefined)
 c.sent()
 t+=40
 c.observe({ack:3,receivedMs:7700,serverMs:7700})
 assert.deepEqual(c.metrics(),{rttMs:40,jitterMs:0})
 assert.ok(c.now()>before)
})

test('snap clears interpolation history and peer removal drops the ring',()=>{
 let now=0
 const removed=[]
 const r=peerRoster({
   create:([id])=>({id}),remove:peer=>removed.push(peer.id),
   clock:()=>now,smoothing:17,snapDistance:4
 })
 const push=(id,t,x)=>r.sync([[id,[x,0,0,0]]],10000+t)
 push(1,0,0)
 for(let t=100;t<=500;t+=100){now=t;push(1,t,t*.01)}
 now=550
 let before
 r.sample(.016,(_,p)=>before=p[0])
 assert.ok(before>0&&before<5)
 now=600;push(1,600,50)
 assert.equal((()=>{let p;r.sample(.016,(_,pose)=>p=pose[0]);return p})(),50)
 now=700;push(1,700,51)
 r.sync([],10000+800)
 assert.equal(r.size,0)
 assert.deepEqual(removed,[1])
})

test('interpolation stays continuous after the history ring wraps past 24 samples',()=>{
 let now=0,x=0
 const r=peerRoster({create:()=>null,clock:()=>now,smoothing:17,snapDistance:40})
 for(;now<=4000;now+=20){
   if(now%100===0)r.sync([[1,[now*.004,0,0,0]]],20000+now)
   r.sample(.02,(_,p)=>{
     assert.ok(p[0]>=x-1e-8)
     assert.ok(p[0]-x<=.12)
     x=p[0]
   })
 }
 assert.ok(x>10)
})

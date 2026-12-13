import test from 'node:test'
import assert from 'node:assert/strict'
import {eventStream} from './events.js'
test('one stream, bounded retry, stale events ignored and no idle timer',()=>{
  const sockets=[], events=[]
  let retry
  const stream=eventStream('/events',e=>events.push(e),{
    connect:()=>{const s={close(){this.closed=true}};sockets.push(s);return s},
    random:()=>0.5,schedule:(fn,ms)=>retry={fn,ms},cancel:()=>{retry=undefined}
  })
  stream.start();stream.start()
  assert.equal(sockets.length,1);assert.equal(retry,undefined)
  sockets[0].onerror();assert.equal(retry.ms,1000);assert.ok(sockets[0].closed)
  retry.fn();sockets[1].onerror();assert.equal(retry.ms,2000)
  retry.fn();sockets[0].onmessage({data:'stale'});sockets[2].onmessage({data:'sync'})
  assert.deepEqual(events,['sync']);assert.equal(retry,undefined)
  sockets[2].onerror();assert.equal(retry.ms,1000)
  stream.stop();assert.equal(retry,undefined)
})

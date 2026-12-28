import {test} from "node:test";
import assert from "node:assert/strict";
import {drivePlayerHost} from "./distributed.js";

function setup(tickHz) {
  const signal=new AbortController(), jobs=new Set(), frames=[], times=[];
  let time=0, stops=0;
  const host={players:2,tickHz,initial:{tick:0,clockUs:0},stop(){stops++;},
    async step(clockUs,batch,project){
      const tick=times.push(clockUs);
      if (!tickHz && tick===1) assert.equal(batch[0].bytes[0],7);
      return {tick,clockUs,schedule:!tickHz && tick===1 ? {wakeAtMs:time+10}:null,
        frames:project?[tick]:[],terminal:tick===360?[1]:[]};
    }};
  const driver=drivePlayerHost(host,{signal:signal.signal,now:()=>time,projectEvery:3,
    schedule(fn,delay){const job={fn,delay};jobs.add(job);return job;},
    cancel(job){jobs.delete(job);},publish(out){frames.push(...out.frames);}});
  return {driver,signal,jobs,frames,times,get stops(){return stops;},idle(ms){time+=ms;},
    async fire(){
      assert.equal(jobs.size,1);
      const [job]=jobs; jobs.clear(); time+=job.delay; await job.fn();
    }};
}

test("ten virtual minutes idle with no work, one-shot deadline, revocation",async()=>{
  const s=setup(0);
  s.idle(600000);
  assert.equal(s.jobs.size,0);
  const bytes=Uint8Array.of(7);
  assert.ok(s.driver.input(0,bytes));
  bytes[0]=9;
  await s.fire();
  await s.fire();
  assert.deepEqual(s.times,[600000000,600010000]);
  assert.equal(s.jobs.size,0);
  s.driver.input(1,bytes);
  s.signal.abort();
  assert.equal(s.jobs.size,0);
  assert.equal(s.driver.input(1,bytes),false);
  assert.equal(s.stops,1);
});
test("bounded admission and exact fixed clock across timer rounding",async()=>{
  const s=setup(60);
  for(let i=0;i<128;i++) assert.ok(s.driver.input(i%2,Uint8Array.of(1)));
  assert.equal(s.driver.input(0,Uint8Array.of(1)),false);
  for(let t=1;t<=360;t++){
    await s.fire();
    assert.equal(s.times.at(-1),Math.floor(t*1e6/60));
  }
  assert.equal(s.jobs.size,0);
  assert.equal(s.frames.length,120);
  assert.equal(s.stops,1);
});

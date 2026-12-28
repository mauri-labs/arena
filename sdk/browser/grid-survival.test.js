import test from "node:test";
import assert from "node:assert/strict";
import { gridSurvival } from "./grid-survival.js";
import { makeReport } from "./grid-election.js";

function axes(tick, count) {
  return Array.from({ length: count }, (_, seat) => [
    (tick + seat) % 2001 - 1000, -(tick % 1001), seat, tick % 1001,
  ]).flat();
}

function hist(first, tick, count) {
  return new Map(Array.from({ length: tick - first + 1 }, (_, offset) => {
    const at = first + offset;
    return [at, axes(at, count)];
  }));
}

function client({mask=7,seat=1,owner=0,offline=false,allowBranches=false,nowTick=0,history,digests}={}) {
  const events=[], sent=[], timers=new Map();
  const count=mask>7?4:3;
  let now=0, next=1, tick=nowTick;
  function schedule(fn,ms) {
    const id=next++;
    timers.set(id,{fn,when:now+ms});
    return id;
  }
  function elapse(duration) {
    const until=now+duration;
    for (;;) {
      const due=[...timers.entries()].sort((a,b)=>a[1].when-b[1].when)[0];
      if(!due || due[1].when>until) break;
      now=due[1].when;
      timers.delete(due[0]);
      due[1].fn();
    }
    now=until;
  }
  const api=gridSurvival({
    mask,seat,owner,count,offline,allowBranches,history:history??new Map(),digests:digests??new Map(),
    tick:()=>tick,schedule,cancel:id=>timers.delete(id),
    send:(to,msg)=>sent.push([to,msg]),
    freeze:()=>events.push("freeze"),notifyLoss:()=>events.push("notify"),
    detach:()=>events.push("offline"),failed:()=>events.push("failed"),
    isolated:()=>events.push("resume"),
    advance:(members,e)=>events.push([members,e.owner,e.tick])
  });
  return {api,events,sent,elapse,timers,count,setTick:(value)=>{tick=value;}};
}

function voteOf(c) {
  return c.sent.find(([,msg])=>msg.startsWith("vote:"))?.[1];
}

test("loss of one control socket allows normal server recovery",()=>{
  const c=client({seat:0});
  c.api.disconnected();
  c.elapse(4600);
  assert.deepEqual(c.events,["resume"]);
  assert.equal(c.timers.size,0);
});

test("Arena-only loss retains current generation, no idle network probes",()=>{
  const c=client({seat:0});
  c.api.receive(1,"away");
  c.api.disconnected();
  c.elapse(10000);
  assert.deepEqual(c.events,["offline"]);
  assert.deepEqual(c.sent,[[1,"away"],[2,"away"]]);
  c.api.close();
});

test("silent outage uses local deadlines, one vote each and no old timers",()=>{
  const a=client(), b=client({seat:2});
  for (const c of [a,b]) {
    c.elapse(2601);
    assert.deepEqual(c.events,["freeze","notify"]);
    assert.equal(c.sent.length,1);
    assert.equal(c.sent[0][1],"away");
  }
  a.api.receive(2,"away");
  b.api.receive(1,"away");
  b.api.receive(1,a.sent[1][1]);
  a.api.receive(2,b.sent[1][1]);
  for (const c of [a,b]) {
    c.elapse(10000);
    assert.deepEqual(c.events,["freeze","notify","offline",[6,1,0]]);
    assert.equal(c.timers.size,0);
  }
});

test("a live owner is retained while remaining guests wait for votes",()=>{
  const owner=client({mask:15,seat:0,owner:0,offline:true});
  const guest=client({mask:15,seat:1,owner:0,offline:true});
  const other=client({mask:15,seat:2,owner:0,offline:true});
  for (const c of [owner,guest,other]) c.api.dropped(3);
  owner.elapse(2000);
  guest.elapse(2000);
  other.elapse(2000);
  const votes=[voteOf(owner),voteOf(guest),voteOf(other)];
  owner.api.receive(1,votes[1]);
  owner.api.receive(2,votes[2]);
  guest.api.receive(0,votes[0]);
  guest.api.receive(2,votes[2]);
  other.api.receive(0,votes[0]);
  other.api.receive(1,votes[1]);
  for (const c of [owner,guest,other]) {
    assert.deepEqual(c.events.at(-1),[7,0,0]);
    assert.equal(c.timers.size,0);
  }
});

test("a minority and conflicting membership cannot take over",()=>{
  const c=client({offline:true,mask:15});
  c.api.dropped(0);
  c.api.receive(2,"vote:6:0::");
  assert.equal(c.events.at(-1),"failed");
  const d=client({offline:true,mask:6,owner:2});
  d.api.dropped(2);
  assert.equal(d.events.at(-1),"failed");
});

test("missing final vote expires once; a late vote cannot revive the race",()=>{
  const c=client({offline:true});
  c.api.dropped(0);
  c.elapse(5000);
  c.api.receive(2,"vote:6:0::");
  assert.deepEqual(c.events,["freeze","failed"]);
  assert.equal(c.timers.size,0);
});

test("allowBranches coalesces a simultaneous 2+2 split onto exact common members",()=>{
  const a=client({mask:15,seat:0,owner:0,offline:true,allowBranches:true});
  const b=client({mask:15,seat:1,owner:0,offline:true,allowBranches:true});
  for (const c of [a,b]) {
    c.api.dropped(2);
    c.api.dropped(3);
    assert.equal(voteOf(c),undefined);
    c.elapse(1000);
  }
  assert.equal(voteOf(a),"vote:3:0::");
  assert.equal(voteOf(b),"vote:3:0::");
  a.elapse(2000);
  b.elapse(2000);
  a.api.receive(1,voteOf(b));
  b.api.receive(0,voteOf(a));
  for (const c of [a,b]) {
    assert.deepEqual(c.events,["freeze","freeze",[3,0,0]]);
    assert.equal(c.timers.size,0);
  }
});

test("allowBranches elects a solo survivor without deadlock",()=>{
  const c=client({offline:true,allowBranches:true,seat:1,owner:0});
  c.api.dropped(0);
  c.api.dropped(2);
  c.elapse(1000);
  assert.deepEqual(c.events,["freeze","freeze",[2,1,0]]);
  assert.equal(c.sent.length,0);
  assert.equal(c.timers.size,0);
  const d=client({offline:true,mask:6,owner:2});
  d.api.dropped(2);
  assert.equal(d.events.at(-1),"failed");
});

test("allowBranches still fails conflicting histories and mismatched members",()=>{
  const left=hist(1,20,4), right=hist(1,20,4);
  right.get(18)[0]++;
  const a=client({
    mask:15,seat:0,owner:0,offline:true,allowBranches:true,nowTick:20,history:left,
  });
  a.api.dropped(2);
  a.api.dropped(3);
  a.elapse(1000);
  const peer=makeReport({tick:20,history:right,digests:new Map(),count:4});
  a.api.receive(1,"vote:3:"+peer);
  assert.equal(a.events.at(-1),"failed");
  const b=client({mask:15,seat:0,owner:0,offline:true,allowBranches:true});
  b.api.dropped(2);
  b.api.dropped(3);
  b.elapse(1000);
  b.api.receive(1,"vote:7:0::");
  assert.equal(b.events.at(-1),"failed");
});

test("allowBranches recovers a lone socket through Arena and detaches a split after grace",()=>{
  const live=client({seat:0,allowBranches:true});
  live.api.disconnected();
  live.elapse(4600);
  assert.deepEqual(live.events,["resume"]);
  assert.equal(live.timers.size,0);

  const split=client({mask:15,seat:0,owner:0,allowBranches:true});
  split.api.disconnected();
  split.api.dropped(2);
  split.api.dropped(3);
  split.api.receive(1,"away");
  split.elapse(1000);
  assert.equal(split.events.includes("offline"),false);
  assert.equal(split.events.includes("resume"),false);
  split.elapse(3500);
  assert.equal(split.events.includes("offline"),true);
  assert.equal(voteOf(split),"vote:3:0::");
  split.api.receive(1,"vote:3:0::");
  assert.deepEqual(split.events.at(-1),[3,0,0]);
  assert.equal(split.timers.size,0);

  const closed=client({mask:15,seat:0,owner:0});
  closed.api.disconnected();
  closed.api.dropped(2);
  closed.api.dropped(3);
  closed.api.receive(1,"away");
  closed.elapse(4600);
  assert.deepEqual(closed.events,["freeze","notify","freeze","resume"]);
});

test("allowBranches drops a silent nonowner after seen progress stalls",()=>{
  const c=client({
    mask:15,seat:1,owner:0,offline:true,allowBranches:true,nowTick:0,history:hist(1,120,4),
  });
  c.api.receive(0,"seen");
  c.api.receive(2,"seen");
  c.api.receive(3,"seen");
  c.setTick(120);
  c.api.receive(0,"seen");
  c.api.receive(3,"seen");
  c.api.progress();
  c.elapse(1000);
  assert.equal(voteOf(c).startsWith("vote:11:120:"),true);
});

test("Arena freeze before or after socket close preserves warm recovery",()=>{
  for(const first of [true,false]) {
    const c=client({allowBranches:true,seat:1});
    if(first) c.api.disconnected();
    c.api.receive(0,"fenced");
    if(!first) c.api.disconnected();
    c.api.dropped(0);
    c.api.dropped(2);
    c.elapse(6000);
    assert.deepEqual(c.events,["resume"]);
    assert.equal(c.timers.size,0);
  }
});

import test from "node:test";
import assert from "node:assert/strict";
import { duelJournal } from "./duel-journal.js";
import { resumeDuel } from "./duel-resume.js";
import { resumeCodec } from "./duel-resume-codec.js";

const a = {steer:1,gas:12,brake:0,hand:0};
const b = {...a,steer:-19};
function replay() {
  const journal = duelJournal();
  for (let tick=1;tick<=200;tick++) {
    if (tick===10 || tick===156) journal.transition(0,false);
    if (tick===35) journal.transition(0,true);
    journal.step({tick,a,b});
  }
  return journal;
}
test("no channel before consent, no recovery from a truncated journal", () => {
  const pair = () => assert.fail("peer started");
  assert.throws(()=>resumeDuel({direct:false,pair}), /Unavailable/);
  assert.throws(()=>resumeDuel({direct:true,hostSeat:2,pair}), /Unavailable/);
  const journal=replay();
  journal.step({tick:202,a,b});
  assert.throws(()=>resumeDuel({direct:true,journal,generation:2,pair}), /Unavailable/);
  assert.throws(()=>resumeDuel({direct:true,journal:replay(),generation:2,hostSeat:2,pair}), /Unavailable/);
});
test("resume forwards ice options and maps the survivor to wire seat 1", () => {
  for (const hostSeat of [1,0]) {
    const seen=[];
    const iceServers=[{urls:"stun:stun.example.invalid"}];
    const pair = callbacks => {
      seen.push(callbacks);
      return {send:()=>true,close(){}};
    };
    const client=resumeDuel({direct:true,hostSeat,iceServers,relayOnly:true,pair,
      onStep:()=>true,onTransition:()=>true,onState:()=>{}});
    const host=resumeDuel({direct:true,journal:replay(),generation:2,hostSeat,iceServers,
      relayOnly:false,pair,onState:()=>{},onAppliedInput:()=>true,onTransition:()=>true});
    try {
      assert.equal(seen.length,2);
      assert.equal(seen[0].seat,0);
      assert.equal(seen[1].seat,1);
      assert.equal(seen[0].iceServers,iceServers);
      assert.equal(seen[1].iceServers,iceServers);
      assert.equal(seen[0].relayOnly,true);
      assert.equal(seen[1].relayOnly,false);
    } finally {host.close();client.close();}
  }
});
test("a previous rejoin cannot activate the returning client during catch-up", () => {
  const journal=replay(), peers=[], messages=[], states=[], inputs=[], transitions=[];
  const pair = callbacks => {
    const i=callbacks.seat;
    peers[i]=callbacks;
    return {
      send(bytes) { messages.push(()=>peers[1-i].onFrame(bytes)); return true; },
      close() { callbacks.onClose(); }
    };
  };
  function drain() {
    let limit=100;
    while (messages.length && --limit) messages.shift()();
    assert(limit);
  }
  let cursor=0;
  const client=resumeDuel({direct:true,pair,onStep(d) {
    assert.equal(d.tick,++cursor);
    return true;
  },onTransition(seat,returned,tick) { transitions.push([tick,seat,returned]);return true; },
    onState:s=>states.push(s)});
  const host=resumeDuel({direct:true,journal,generation:2,pair,onState:()=>{},
    onAppliedInput(p) {inputs.push(p);return true;},
    onTransition(seat,returned) { journal.transition(seat,returned); return true; }});
  try {
    peers[0].onOpen(); peers[1].onOpen();
    client.input(b);
    drain();
    assert.equal(cursor,96);
    client.played(96); drain();
    assert.equal(cursor,192);
    client.played(192); drain();
    assert.equal(cursor,200);
    assert.deepEqual(inputs,[]);
    assert.deepEqual(states,["replay"]);
    client.played(200); drain();
    journal.step({tick:201,a,b}); host.step();drain();
    journal.step({tick:202,a,b}); host.step();drain();
    assert.deepEqual(inputs,[]);
    client.played(202); drain();
    assert.deepEqual(states,["replay","live"]);
    assert.deepEqual(inputs,[]);
    journal.step({tick:203,a,b}); host.step();drain();
    assert.deepEqual(inputs,[b]);
    assert.deepEqual(transitions,[[9,0,false],[34,0,true],[155,0,false],[201,0,true]]);
    host.close();
    journal.step({tick:204,a,b});
    assert.deepEqual(journal.get(204).transition,{seat:0,returned:false});
    assert.equal(inputs.at(-1).brake,1000);
  } finally {host.close();client.close();}
});
function replaySeat(seat) {
  const journal = duelJournal();
  for (let tick=1;tick<=200;tick++) {
    if (tick===10 || tick===156) journal.transition(seat,false);
    if (tick===35) journal.transition(seat,true);
    if (tick===48) journal.transition(1-seat,false);
    if (tick===72) journal.transition(1-seat,true);
    journal.step({tick,a,b});
  }
  return journal;
}
test("either surviving seat replays both seats and returns on wire seat 1", () => {
  for (const hostSeat of [1,0]) {
    const returnSeat=1-hostSeat;
    const journal=replaySeat(returnSeat), peers=[], messages=[], states=[], inputs=[], transitions=[], wire=[];
    const pair = callbacks => {
      const i=callbacks.seat;
      wire.push(i);
      peers[i]=callbacks;
      return {
        send(bytes) { messages.push(()=>peers[1-i].onFrame(bytes)); return true; },
        close() { callbacks.onClose(); }
      };
    };
    function drain() {
      let limit=100;
      while (messages.length && --limit) messages.shift()();
      assert(limit);
    }
    let cursor=0;
    const client=resumeDuel({direct:true,hostSeat,pair,onStep(d) {
      assert.equal(d.tick,++cursor);
      return true;
    },onTransition(seat,returned,tick) { transitions.push([tick,seat,returned]);return true; },
      onState:s=>states.push(s)});
    const host=resumeDuel({direct:true,journal,generation:2,hostSeat,pair,onState:()=>{},
      onAppliedInput(p) {inputs.push(p);return true;},
      onTransition(seat,returned) { journal.transition(seat,returned); return true; }});
    try {
      assert.deepEqual(wire,[0,1]);
      peers[0].onOpen(); peers[1].onOpen();
      client.input(b);
      drain();
      assert.equal(cursor,96);
      client.played(96); drain();
      assert.equal(cursor,192);
      client.played(192); drain();
      assert.equal(cursor,200);
      assert.deepEqual(states,["replay"]);
      client.played(200); drain();
      assert.deepEqual(states,["replay"]);
      journal.step({tick:201,a,b}); host.step();drain();
      journal.step({tick:202,a,b}); host.step();drain();
      client.played(202); drain();
      assert.deepEqual(states,["replay","live"]);
      journal.step({tick:203,a,b}); host.step();drain();
      assert.deepEqual(inputs,[b]);
      assert.deepEqual(transitions,[
        [9,returnSeat,false],[34,returnSeat,true],[47,hostSeat,false],
        [71,hostSeat,true],[155,returnSeat,false],[201,returnSeat,true]
      ]);
      host.close();
      journal.step({tick:204,a,b});
      assert.deepEqual(journal.get(204).transition,{seat:returnSeat,returned:false});
    } finally {host.close();client.close();}
  }
});
function liveReturn() {
  const journal=replay(), peers=[], messages=[], inputs=[], states=[];
  const pair = callbacks => {
    const i=callbacks.seat;
    peers[i]=callbacks;
    return {
      send(bytes) { messages.push(()=>peers[1-i].onFrame(bytes)); return true; },
      close() { callbacks.onClose(); }
    };
  };
  function drain() {
    let limit=100;
    while (messages.length && --limit) messages.shift()();
    assert(limit);
  }
  const client=resumeDuel({direct:true,pair,onStep:()=>true,onTransition:()=>true,onState:()=>{}});
  const host=resumeDuel({direct:true,journal,generation:2,pair,onState:s=>states.push(s),
    onAppliedInput(p) {inputs.push(p);return true;},
    onTransition(seat,returned) { journal.transition(seat,returned); return true; }});
  peers[0].onOpen(); peers[1].onOpen();
  drain();
  client.played(96); drain();
  client.played(192); drain();
  client.played(200); drain();
  journal.step({tick:201,a,b}); host.step();drain();
  journal.step({tick:202,a,b}); host.step();drain();
  client.played(202); drain();
  return {journal,host,client,drain,inputs,states};
}
test("short tap and release received together apply on later live steps", () => {
  const tap={steer:0,gas:1000,brake:0,hand:0};
  const release={steer:0,gas:0,brake:0,hand:0};
  const {journal,host,client,drain,inputs}=liveReturn();
  try {
    client.input(tap);
    client.input(release);
    drain();
    assert.deepEqual(inputs,[]);
    journal.step({tick:203,a,b}); host.step();drain();
    assert.deepEqual(inputs,[tap]);
    journal.step({tick:204,a,b}); host.step();drain();
    assert.deepEqual(inputs,[tap,release]);
  } finally {host.close();client.close();}
});
test("overflow of the live return input queue fails closed", () => {
  const {host,client,drain,inputs,states}=liveReturn();
  try {
    for (let i=0;i<32;i++) client.input(i%2?a:b);
    drain();
    assert.deepEqual(inputs,[]);
    assert.equal(states.at(-1),"live");
    client.input(a); drain();
    assert.equal(states.at(-1),"closed");
    assert.equal(inputs.at(-1).brake,1000);
    assert.equal(inputs.length,1);
  } finally {host.close();client.close();}
});
test("reject an ACK past the sent window without disturbing solo controls", () => {
  let receive, closed=0;
  const host=resumeDuel({direct:true,journal:replay(),generation:2,
    pair(c) {receive=c;return {send:()=>true,close:()=>{closed++}};},
    onState:()=>{}});
  receive.onOpen();
  receive.onFrame(resumeCodec().encode({type:"ack",seq:2,tick:97}));
  assert.equal(closed,1);
  host.close();
});

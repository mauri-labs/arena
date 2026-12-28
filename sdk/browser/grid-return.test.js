import test from "node:test";
import assert from "node:assert/strict";
import { gridReturnSession, preferBranch } from "./grid-return.js";
import { recoveryKeys } from "./grid-repair.js";
import { gridJournal } from "./grid-journal.js";

test("private partitions prefer size, then lowest seat, never overlapping rosters", () => {
  for (let a=1; a<=255; a++) for (let b=1; b<=255; b++) {
    if (a&b) assert.equal(preferBranch(a,b),false);
    else assert.notEqual(preferBranch(a,b),preferBranch(b,a));
  }
  assert.equal(preferBranch(1,14),true);
  assert.equal(preferBranch(12,3),true);
  assert.equal(preferBranch(3,0),false);
});

test("return credentials bind a seat and exact roster width", () => {
  const key="de".repeat(32);
  assert.deepEqual(recoveryKeys("1:"+key+",,",3), {seat:1,keys:[key,"",""]});
  for(const s of ["0:,,","1:,"+key+",","2:"+key+",", "8:"+key+",,", "1:"+key+"x,,"])
    assert.equal(recoveryKeys(s,3),undefined);
});

function scenario(bad=false) {
  const journal=gridJournal(3), frames=[], queue=[], commits=[];
  for(let i=1;i<=125;i++) journal.append(i,[i,...Array(11).fill(0)]);
  const hashes=new Map([[60,78],[120,65]]);
  const member=(seat,mask,owner,tick)=>gridReturnSession({
    seat,count:3,journal,digests:seat===0 && bad ? new Map([[60,79]]) : hashes,
    state:()=>({tick:seat===0&&reset?frames.length:tick,mask,owner,generation:2,ready:true}),
    send(to,signal) {queue.push([seat,to,signal]);return true;},
    commit(...args) {commits.push([seat,...args]);},
    reset() {reset++;return true;},
    append(row) {frames.push(row[0]);return true;},
    failed() {failures++;},
  });
  let reset=0, failures=0;
  const players=[member(0,1,0,500),member(1,6,1,125),member(2,6,1,125)];
  try {
    for(const [i,player] of players.entries())
      for(let j=0;j<3;j++) if(i!==j) player.ready(j);
    players[2].receive(0,"enter:7:0:3:125:0");
    players[0].receive(1,"enter:7:1:3:500:0");
    assert.equal(commits.length,0);
    while(queue.length) {
      const [from,to,signal]=queue.shift();
      players[to].receive(from,signal);
      if(signal.startsWith("rows:")) players[to].played(frames.length);
    }
    assert.equal(reset,1);
    return {frames,commits,failures};
  } finally {for(const player of players) player.close();}
}

test("a solitary owner rewinds, catches up in order and joins as a client",()=>{
  const {frames,commits,failures}=scenario();
  assert.equal(failures,0);
  assert.deepEqual(frames,Array.from({length:125},(_,i)=>i+1));
  assert.deepEqual(commits.sort(),[[0,7,1,3],[1,7,1,3],[2,7,1,3]]);
});

test("digest mismatch refuses admission without changing the live roster",()=>{
  const {frames,commits,failures}=scenario(true);
  assert.equal(frames.length,60);
  assert.deepEqual(commits,[]);
  assert.equal(failures,1);
});

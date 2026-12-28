// An established, private mesh can outlive its signaling process. Peers never
// obtain new addresses or admit new seats here. Each edge is bound to a seat by
// Arena before the initial barrier. A vote travels directly to every survivor.
import { electGrid, makeReport } from "./grid-election.js";

function majority(mask, subset) {
  let balance=0;
  for (let i=1; i<=mask; i*=2) if (mask&i) balance += subset&i ? 1 : -1;
  return balance>0;
}

export function gridSurvival({mask,owner,seat,count,tick,history,digests,send,
  freeze,notifyLoss,detach,advance,failed,isolated,offline=false,
  allowBranches=false,schedule=setTimeout,cancel=clearTimeout}) {
  const self=1<<seat, votes=new Map(), seen=new Map();
  const branches=allowBranches===true;
  let away=offline?mask:0, survivors=mask, ended=false, election=false;
  let ownerTimer, authorityTimer, electionTimer, isolationTimer, coalesceTimer;
  let coalesceDone=!branches, serverFreeze=false;
  function close() {
    ended=true;
    for(const t of [ownerTimer,authorityTimer,electionTimer,isolationTimer,coalesceTimer]) if(t!==undefined) cancel(t);
  }
  function fail() {
    if(ended) return;
    close();
    failed();
  }
  function multicast(signal) {
    for(let i=0;i<count;i++) if(i!==seat && (survivors&(1<<i))) send(i,signal);
  }
  function quorum() {
    return branches ? !!(survivors&self) : majority(mask,survivors);
  }
  function ballot() {
    if(ended || !offline || survivors===mask) return;
    if(branches && !coalesceDone) return;
    if(!quorum()) return fail();
    if(!election) {
      election=true;

      electionTimer=schedule(fail,4500);
      let report;
      try { report=makeReport({tick:tick(),history,digests,count}); }
      catch { return fail(); }
      votes.set(seat,{members:survivors,report});
      multicast("vote:"+survivors+":"+report);
    }
    const reports=new Map();
    for(let i=0;i<count;i++) if(survivors&(1<<i)) {
      const vote=votes.get(i);
      if(!vote) return;
      if(vote.members!==survivors) return fail();
      reports.set(i,vote.report);
    }
    let result;
    try { result=electGrid({count,mask,owner,survivors,reports,allowBranches:branches}); }
    catch { return fail(); }
    if(result.tick>108000) return fail();
    close();
    advance(survivors,result);
  }
  function requestBallot() {
    if(ended) return;
    if(branches && survivors!==mask && !coalesceDone) {
      if(coalesceTimer===undefined) {
        coalesceTimer=schedule(()=>{
          coalesceTimer=undefined;
          coalesceDone=true;
          ballot();
        },1000);
      }
      return;
    }
    ballot();
  }
  function becomeOffline() {
    if(ended || offline) return;
    offline=true;
    if(isolationTimer!==undefined) cancel(isolationTimer);
    if(authorityTimer!==undefined) cancel(authorityTimer);
    detach();
  }
  function check() {
    if(ended || !(away&self)) return;
    if(!offline && majority(mask,away)) becomeOffline();
    requestBallot();
  }
  function disconnected() {
    if(ended || (away&self)) return;
    away|=self;
    if(serverFreeze) {
      close();
      isolated();
      return;
    }
    // Losing just this socket must still allow normal resume via Arena.
    isolationTimer=schedule(()=>{
      if(ended || offline) return;
      // Split before a control majority: remaining sockets lost and peers gone.
      if(branches && survivors!==mask && (survivors&~away)===0) {
        becomeOffline();
        requestBallot();
        return;
      }
      close();
      isolated();
    },4500);
    multicast("away");
    check();
  }
  function dropped(i) {
    if(ended || !(survivors&(1<<i)) || i===seat) return;
    survivors &= ~(1<<i);
    if(election) return fail(); // one immutable vote per generation
    if(ownerTimer!==undefined) {
      cancel(ownerTimer);
      ownerTimer=undefined;
    }
    freeze();
    if(!offline && authorityTimer===undefined) {
      // A powered-off coordinator can leave the TCP socket half open.
      // Arena can still fence this generation with a freeze before this deadline.
      authorityTimer=schedule(disconnected,1000);
      notifyLoss();
    }
    requestBallot();
  }
  function progress() {
    if(ended || election) return;
    // Freeze stops tick progress, so a live owner must not be dropped by this
    // wall-clock deadline while survivors exchange immutable votes.
    if(owner!==seat && survivors===mask) {
      if(ownerTimer!==undefined) cancel(ownerTimer);
      ownerTimer=schedule(()=>dropped(owner),1600);
    }
    // Owner tracks guest liveness. Branch mode also watches nonowner links
    // because seen is delivered to every survivor.
    if(seat===owner || branches) {
      for(const [i,last] of seen) if(tick()-last>=120) dropped(i);
    }
  }
  for(let i=0;i<count;i++) if(i!==seat && mask&(1<<i)) seen.set(i,tick());
  progress();
  function receive(from,signal) {
    if(ended || !seen.has(from)) return;
    // Arena initiated a coordinated handoff. Closing the old mesh in
    // this case is not evidence that a solitary branch should take over.
    if(signal==="fenced") {
      if(!offline) {
        serverFreeze=true;
        if(away&self) { close(); isolated(); }
      }
      return;
    }
    if(signal==="away") {
      away|=1<<from;
      check();
      return;
    }
    if(signal==="seen") {
      if(seat===owner || branches) seen.set(from,tick());
      return;
    }
    const match=/^vote:([1-9]\d{0,2}):(.+)$/.exec(signal);
    if(!match || votes.has(from) || match[2].length>8200) return fail();
    const members=Number(match[1]);
    if((members&mask)!==members || !(members&self) || !(members&(1<<from))) return fail();
    // Never evict another seat on the strength of a remote accusation.
    votes.set(from,{members,report:match[2]});
    requestBallot();
  }
  return {disconnected,dropped,progress,receive,close};
}

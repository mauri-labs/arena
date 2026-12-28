import { decodeGridTail } from "./grid-tail.js";

function seats(mask) {
  const members=[];
  for(let i=0;i<8;i++) if(mask & (1<<i)) members.push(i);
  return members;
}

// For private branches only. Prefer retaining more drivers. Ties favor the
// lowest occupied seat. No remote wall clock or self-reported tick is trusted.
export function preferBranch(local,remote) {
  if (!remote || (local&remote)) return false;
  const delta=seats(remote).length-seats(local).length;
  return delta ? delta>0 : (remote&-remote)<(local&-local);
}

// Live members keep driving while a returning seat replays the journal.
// Each transfer has one bounded batch in flight, acknowledged by the solver.
export function gridReturnSession({seat,count,state,send,reset,commit,append,journal,digests,
  schedule=setTimeout,cancel=clearTimeout,failed}) {
  const available=new Set(), offers=new Map();
  let serving, following, timeout, ended=false;
  const self=1<<seat;
  function close() {
    ended=true;
    if(timeout!==undefined) cancel(timeout);
    offers.clear();
    available.clear();
  }
  function announce(to) {
    const {mask,owner,generation}=state();
    if(!(mask&(1<<to))) send(to,"live:"+mask+":"+(owner??0)+":"+generation);
  }
  function changed() {
    if (ended) return;
    if (serving) {
      cancel(timeout);
      serving=undefined;
    }
    for(const i of available) announce(i);
    choose();
  }
  function choose() {
    if (ended || following || !state().ready || state().frozen) return;
    let winner;
    for (const offer of offers.values()) {
      if (offer.from!==offer.owner || !preferBranch(state().mask,offer.mask)) continue;
      if (!seats(offer.mask).every(i=>available.has(i))) continue;
      if (!winner || preferBranch(winner.mask,offer.mask)) winner=offer;
    }
    if(!winner) return;
    following=winner;
    send(winner.owner,"join:"+winner.generation);
  }
  function stream() {
    const {tick,mask,owner,generation}=state();
    const {to,last}=serving;
    cancel(timeout);
    timeout=schedule(()=>{
      serving=undefined;
      for(const i of available) if(i!==to) announce(i);
    },12000);
    const end=Math.min(tick,last+60);
    if (last<end) {
      send(to,"rows:"+(last+1)+":"+journal.batch(last+1,end));
      serving.last=end;
    }
    if (end!==tick || tick-last>12 || !serving.checked) return;
    const next=mask|(1<<to);
    const packet="enter:"+next+":"+owner+":"+(generation+1)+":"+tick+":"+to;
    if (!send(to,packet)) return;
    for(const i of seats(mask)) if(i!==seat) send(i,packet);
    serving=undefined;
    cancel(timeout);
    commit(next,owner,generation+1);
  }
  function played(n) {
    if (!following || !following.started || n!==following.wait || ended) return;
    const at=n-n%30;
    const hash=digests.get(at);
    if(at && hash===undefined) return;
    following.wait=0;
    send(following.owner,"played:"+n+":"+at+":"+(hash??0));
  }
  function receive(from,signal) {
    if (ended || !available.has(from)) return;
    const {mask,owner,tick,generation,frozen}=state();
    const bit=1<<from;
    let m;
    if ((m=/^live:(\d{1,3}):([0-7]):(\d{1,9})$/.exec(signal))) {
      const other=+m[1],host=+m[2],gen=+m[3];
      if (!other || (mask&bit) || other>=1<<count || !(other&bit) || !(other&(1<<host))) return;
      offers.set(from,{from,mask:other,owner:host,generation:gen});
      if(following?.owner===from && !following.started && following.generation!==gen) following=undefined;
      choose();
    } else if ((m=/^join:(\d{1,9})$/.exec(signal))) {
      if (frozen || serving || following || owner!==seat || mask&bit || generation!==+m[1] ||
          journal.first!==1 || journal.last!==tick || tick<30) return;
      serving={to:from,last:0,checked:false};
      stream();
    } else if ((m=/^rows:(\d{1,6}):(.+)$/.exec(signal))) {
      if (following?.owner!==from) return;
      const first=+m[1];
      if (!following.started) {
        if (first!==1 || !reset()) return failed();
        following.started=true;
      }
      if (state().tick+1!==first || following.wait) return failed();
      let rows;
      try { rows=decodeGridTail(m[2],count); } catch {return failed();}
      if (!rows.length || rows.length>60 || first+rows.length-1>108000) return failed();
      following.wait=first+rows.length-1;
      for (const axes of rows) if(!append(axes)) return failed();
    } else if ((m=/^played:(\d{1,6}):(\d{1,6}):(-?\d{1,10})$/.exec(signal))) {
      if (serving?.to!==from || +m[1]!==serving.last || frozen) return;
      const at=+m[2];
      if(at!==serving.last-serving.last%30) return;
      if (at && digests.has(at)) {
        if(digests.get(at)!==+m[3]) {
          send(from,"diverged");
          cancel(timeout);
          serving=undefined;
          return;
        }
        serving.checked=true;
      }
      stream();
    } else if (signal==="diverged" && following?.owner===from) {
      failed();
    } else if ((m=/^enter:(\d{1,3}):([0-7]):(\d{1,9}):(\d{1,6}):([0-7])$/.exec(signal))) {
      const next=+m[1], gen=+m[3], joined=+m[5];
      if (from!==+m[2] || joined>=count || next>=1<<count || tick!==+m[4] || frozen) return;
      if (joined===seat) {
        if (!following?.started || following.owner!==from || gen!==following.generation+1 ||
            next!==(following.mask|self)) return;
      } else if (owner!==from || gen!==generation+1 || next!==(mask|(1<<joined)) ||
                 (mask&(1<<joined)) || !available.has(joined)) return;
      following=undefined;
      offers.clear();
      commit(next,from,gen);
    }
  }
  return {close,receive,changed,played,choose,
    ready(i) {available.add(i); announce(i); choose();},
    drop(i) {
      available.delete(i);
      offers.delete(i);
      if (following?.owner===i) {
        if (following.started) return failed();
        following=undefined;
      }
      if (serving?.to===i) changed();
    }
  };
}

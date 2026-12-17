// Each attempt owns its socket, timers and asynchronous admission work.
// A new attempt invalidates callbacks from all older connections.
export function socketSession({ start, disconnected, initialDelay = 500, maxDelay = 10000, handshakeTimeout = 0 }) {
  let current, retry, delay = initialDelay

  function stop() {
    clearTimeout(retry)
    retry = undefined
    const previous = current
    current = undefined
    if (!previous) return
    previous.abort.abort()
    clearTimeout(previous.deadline)
    const ws = previous.socket
    if (ws) {
      ws.onopen = ws.onmessage = ws.onclose = null
      if (ws.readyState < 2) ws.close()
    }
  }

  function connect() {
    stop()
    const attempt = { abort: new AbortController() }
    current = attempt
    const active = () => current === attempt
    function fail() {
      if (!active()) return
      stop()
      const timer = setTimeout(() => { if (retry === timer) connect() }, delay)
      retry = timer
      delay = Math.min(maxDelay, delay * 2)
      disconnected?.()
    }
    function ready() {
      if (!active()) return
      delay = initialDelay
      clearTimeout(attempt.deadline)
    }
    function attach(ws, { open, message, close }) {
      if (!active() || attempt.socket) {
        ws.close()
        return
      }
      attempt.socket = ws
      if (handshakeTimeout > 0) attempt.deadline = setTimeout(fail, handshakeTimeout)
      function invoke(callback, event) {
        if (!active()) return
        try { callback(event) } catch { fail() }
      }
      ws.onclose = event => {
        if (close) invoke(close, event)
        fail()
      }
      ws.onmessage = event => invoke(message, event)
      ws.onopen = () => invoke(open)
      if (ws.readyState === 1) ws.onopen()
      else if (ws.readyState >= 2) fail()
    }
    const halt = () => { if (active()) stop() }
    try {
      Promise.resolve(start({ attach, ready, stop: halt, active, signal: attempt.abort.signal })).catch(fail)
    } catch { fail() }
  }
  return { connect, stop, get socket() { return current?.socket } }
}

// Bounded pose history for interpolation. Grows lazily to 24, reuses slots,
// and clears retired references. Same public ordering as a shifting array.
// Shared prototype methods avoid allocating a fresh closure set per peer.
class FrameRing {
  constructor() {
    this.buf = []
    this.head = 0
    this.len = 0
  }
  get length() { return this.len }
  index(i) {
    return this.buf[(this.head + i) % this.buf.length]
  }
  grow() {
    const next = new Array(Math.min(24, Math.max(1, this.buf.length * 2)))
    for (let i = 0; i < this.len; i++) next[i] = this.index(i)
    this.buf = next
    this.head = 0
  }
  at(i) {
    if (!this.len) return undefined
    if (i < 0) i += this.len
    if (i < 0 || i >= this.len) return undefined
    return this.index(i)
  }
  push(frame) {
    if (this.len === 24) {
      this.buf[this.head] = undefined
      this.head = (this.head + 1) % this.buf.length
      this.len--
    }
    if (this.len === this.buf.length) this.grow()
    this.buf[(this.head + this.len) % this.buf.length] = frame
    this.len++
  }
  shift() {
    if (!this.len) return undefined
    const frame = this.buf[this.head]
    this.buf[this.head] = undefined
    this.head = (this.head + 1) % this.buf.length
    this.len--
    if (!this.len) this.head = 0
    return frame
  }
  clear() {
    for (let i = 0; i < this.len; i++) this.buf[(this.head + i) % this.buf.length] = undefined
    this.head = this.len = 0
  }
}

// Keep application objects alive across roster changes. Each row is
// [stable id, [x,y,z,yaw], ...application metadata].
export function peerRoster({ create, update, remove, smoothing, snapDistance, sampleIntervalMs, clock=()=>performance.now() }) {
  // Estimate the server timeline from the fastest recent delivery. Never
  // assume that client and server clocks share an epoch. Hold on underrun.
  let last, arrival, offset, cursor, sampled, jitter=0, delay=100, period=100
  function timestamp(time){
    const now=clock()
    if(!Number.isFinite(time)||last===undefined||time<=last||time-last>1000||now-arrival>1000){
      for(const peer of peers.values())peer.frames=undefined
      last=Number.isFinite(time)?time:undefined
      arrival=now;offset=time-now;cursor=-Infinity;sampled=undefined;jitter=0;delay=period=100
      return
    }
    const gap=time-last
    period+=.1*(gap-period)
    jitter+=0.125*(Math.abs(now-arrival-gap)-jitter)
    delay=Math.max(75,Math.min(220,delay+0.2*(gap+2*jitter-delay)))
    offset=Math.max(time-now,offset-gap*0.002)
    last=time;arrival=now
  }
  const peers = new Map()
  function sync(rows,serverMs) {
    if(last!==undefined||Number.isFinite(serverMs))timestamp(serverMs)
    const ids = new Set(rows.map(row => row[0]))
    for (const [id, peer] of peers) {
      if (ids.has(id)) continue
      remove?.(peer.value)
      peers.delete(id)
    }
    for (const row of rows) {
      const [id, goal] = row
      let peer = peers.get(id)
      if (!peer) {
        peer = { value: create(row), pose: [...goal] }
        peers.set(id, peer)
      }
      if(last!==undefined){
        const jump=peer.goal&&Math.hypot(...goal.slice(0,3).map((x,i)=>x-peer.goal[i]))>snapDistance
        const previousInterval=peer.interval
        const interval=sampleIntervalMs?.(row)??0
        peer.interval=Number.isFinite(interval)?Math.max(0,Math.min(1000,interval)):0
        if(peer.interval>previousInterval)peer.slowing=true
        if(!peer.frames||jump){
          if(peer.frames)peer.frames.clear()
          else peer.frames=new FrameRing()
          peer.cursor=undefined;peer.slowing=false
        }
        const prior=peer.frames.at(-1)
        // Publications between slow samples repeat the same coordinates.
        // Treating them as new keyframes creates a stop followed by a sprint.
        if(!prior||!peer.interval||goal.some((v,i)=>v!==prior[1][i])){
          const span=peer.interval||(previousInterval?period:0)
          if(prior&&span&&last-prior[0]>Math.max(span,previousInterval)+period){
            // After resting, start the next movement from a recent held pose.
            const anchor=last-span
            peer.frames.push([anchor,prior[1]])
            if(peer.cursor>=prior[0])peer.cursor=anchor
          }
          peer.frames.push([last,goal])
        }
      }
      peer.goal = goal
      update?.(peer.value, row)
    }
  }
  // Compact motion deltas can arrive between complete rosters. Only
  // membership snapshots create peers, so a delayed delta cannot revive one.
  function move(id, goal) {
    const peer = peers.get(id)
    if (peer) {peer.frames=undefined;peer.goal = goal}
  }
  function forEach(visit) {
    for (const [id, peer] of peers) visit(id, peer.value, peer.pose)
  }
  function sample(dt, visit) {
    const blend = 1 - Math.exp(-Math.max(0, dt) * smoothing)
    let elapsed=0
    if(last!==undefined){
      const now=clock(),target=now+offset-delay
      elapsed=sampled===undefined?Infinity:Math.max(0,now-sampled)
      sampled=now
      // Slew toward a new jitter estimate rather than moving the entire
      // roster abruptly on each packet. Never run past the latest sample.
      if(elapsed>500)cursor=Math.min(last,Math.max(cursor,target))
      else {
        const step=elapsed+(target-cursor-elapsed)*Math.min(1,elapsed/300)
        cursor=Math.min(last,cursor+Math.max(.8*elapsed,Math.min(1.2*elapsed,step)))
      }
    }
    for (const [id, peer] of peers) {
      const {pose,goal,value,frames}=peer
      if(frames?.length){
        const target=cursor-Math.max(0,peer.interval-period)
        const prior=peer.cursor
        // Catch up progressively on promotion. A teleport starts a fresh
        // history. A slow peer may hold its newest pose during an underrun.
        if(target>=prior||elapsed>500)peer.slowing=false
        const next=prior===undefined||elapsed>500?target:
          Math.min(prior+elapsed*2,Math.max(prior+(peer.slowing?elapsed*.5:0),target))
        const time=peer.cursor=Math.max(frames.at(0)[0],Math.min(frames.at(-1)[0],next))
        while(frames.length>1&&frames.at(1)[0]<=time)frames.shift()
        const [t,a]=frames.at(0), [end,b]=frames.at(1)??frames.at(0)
        const f=end===t?0:Math.max(0,Math.min(1,(time-t)/(end-t)))
        for(let i=0;i<3;i++)pose[i]=a[i]+f*(b[i]-a[i])
        const angle=b[3]-a[3]
        pose[3]=a[3]+f*Math.atan2(Math.sin(angle),Math.cos(angle))
        visit(id,pose,value,goal,t+f*(end-t))
        continue
      }
      const distance = Math.hypot(goal[0]-pose[0], goal[1]-pose[1], goal[2]-pose[2])
      const k = distance > snapDistance ? 1 : blend
      for (let i = 0; i < 3; i++) pose[i] += k * (goal[i] - pose[i])
      const yaw = goal[3] - pose[3]
      pose[3] += k * Math.atan2(Math.sin(yaw), Math.cos(yaw))
      visit(id, pose, value, goal)
    }
  }
  return { sync, move, forEach, sample, get size() { return peers.size } }
}

// One optional action per movement packet. Sequence numbers are scoped to
// a sender's visit. A repeated snapshot must not restart a visual effect.
export function signalChannel({retainMs=0,clock=()=>performance.now()}={}) {
  let pending
  const seen = new Map(), expires = new Map()
  function prune(now){
    for(const [id,until] of expires){
      if(until>now)break
      expires.delete(id)
      seen.delete(id)
    }
  }
  return {
    queue(code, target = 0, invite) {
      if ((pending && !(code === 'release' && invite !== undefined)) || typeof code !== 'string' || !code || !Number.isSafeInteger(target) || target < 0) return false
      if (invite !== undefined && (!Number.isSafeInteger(invite) || invite < 1 || !target)) return false
      pending = invite === undefined ? {code, target} : {code, target, invite}
      return true
    },
    packet(pose) {
      if (!pending) return pose
      const action = pending
      pending = undefined
      return {pose, ...action}
    },
    receive(id, signal) {
      if(expires.size){prune(clock());expires.delete(id)}
      if (!Array.isArray(signal) || !Number.isSafeInteger(signal[0]) || signal[0] <= (seen.get(id) ?? 0)) return false
      seen.set(id, signal[0])
      return true
    },
    remove(id) {
      if(retainMs>0&&seen.has(id)){
        const now=clock()
        prune(now)
        expires.delete(id)
        expires.set(id,now+retainMs)
      }else seen.delete(id)
      if (pending?.target === id) pending = undefined
    },
    reset() { pending = undefined; seen.clear(); expires.clear() }
  }
}

// One decoder per reliable socket. Returned rows and nested values are read-only.
// A malformed patch invalidates the baseline until another full roster arrives.
export function rowStream() {
  let revision, rows
  const uint=n=>Number.isInteger(n)&&n>=0&&n<=0xffffffff
  function reset(){revision=rows=undefined}
  function invalid(){reset();throw Error('Invalid row stream or missing baseline')}
  return {reset,read(packet){
    if(!packet||!uint(packet.rev))invalid()
    if(Array.isArray(packet.rows)&&packet.vectors===undefined&&packet.patch===undefined&&packet.remove===undefined&&packet.insert===undefined){
      const ids=new Set()
      for(const row of packet.rows){
        if(!Array.isArray(row)||!uint(row[0])||ids.has(row[0]))invalid()
        ids.add(row[0])
      }
      rows=packet.rows
    }else{
      if(!rows||packet.rows!==undefined||!Array.isArray(packet.patch)||packet.rev!==revision+1)invalid()
      let next
      if(packet.remove!==undefined||packet.insert!==undefined){
        const {remove,insert}=packet
        if(!Array.isArray(remove)||!Array.isArray(insert))invalid()
        for(let i=0;i<remove.length;i++)
          if(!uint(remove[i])||remove[i]>=rows.length||(i&&remove[i]<=remove[i-1]))invalid()
        const size=rows.length-remove.length+insert.length
        for(let i=0;i<insert.length;i++){
          const item=insert[i]
          if(!Array.isArray(item)||item.length!==2||!uint(item[0])||item[0]>=size||
             (i&&item[0]<=insert[i-1][0])||!Array.isArray(item[1])||!uint(item[1][0]))invalid()
        }
        next=[]
        const ids=new Set()
        let old=0,del=0,add=0
        for(let slot=0;slot<size;slot++){
          while(remove[del]===old){old++;del++}
          const row=insert[add]?.[0]===slot?insert[add++][1]:rows[old++]
          if(!row||ids.has(row[0]))invalid()
          ids.add(row[0]);next.push(row)
        }
      }else next=rows.slice()
      let previous=-1
      for(const patch of packet.patch){
        if(!Array.isArray(patch)||patch.length<3||patch.length%2!==1)invalid()
        const slot=patch[0]
        if(!uint(slot)||slot<=previous||slot>=next.length)invalid()
        previous=slot
        const row=next[slot]=next[slot].slice()
        let column=0
        for(let i=1;i<patch.length;i+=2){
          const key=patch[i], index=Math.abs(key)
          if(!Number.isInteger(key)||!uint(index)||index<=column||index>=row.length)invalid()
          column=index
          if(key<0){
            const change=patch[i+1],base=row[column]
            if(!Array.isArray(base)||!Array.isArray(change)||change.length!==2||!uint(change[0])||change[0]>=base.length)invalid()
            row[column]=base.slice()
            row[column][change[0]]=change[1]
          }else row[column]=patch[i+1]
        }
      }
      if(packet.vectors!==undefined){
        const v=packet.vectors
        if(!Array.isArray(v)||v.length!==3||v[2]!=='xor1'||!uint(v[0])||!v[0]||typeof v[1]!=='string')invalid()
        const column=v[0]
        let raw
        try{raw=atob(v[1])}catch{invalid()}
        if(!raw.length)invalid()
        const bytes=new Uint8Array(raw.length)
        for(let i=0;i<raw.length;i++)bytes[i]=raw.charCodeAt(i)
        const view=new DataView(bytes.buffer)
        let pos=0,slot=-1,patch=0,insert=0
        const bits=new DataView(new ArrayBuffer(4))
        function readUint(){
          let gap=0
          for(let shift=0;;shift+=7){
            if(pos>=bytes.length||shift>28)invalid()
            const b=bytes[pos++]
            if(shift===28&&b>15)invalid()
            gap+=(b&127)*2**shift
            if(b<128)return gap
          }
        }
        while(pos<bytes.length){
          const header=readUint()
          slot+=1+(header>>>1)
          while(packet.patch[patch]?.[0]<slot)patch++
          while(packet.insert?.[insert]?.[0]<slot)insert++
          if(slot>=next.length||packet.insert?.[insert]?.[0]===slot)invalid()
          const edit=packet.patch[patch]
          const mixed=edit?.[0]===slot
          if(mixed)for(let i=1;i<edit.length;i+=2)if(Math.abs(edit[i])===column)invalid()
          const base=next[slot][column],mask=bytes[pos++]
          if(!Array.isArray(base)||base.length>8||!mask||mask>=2**base.length)invalid()
          const row=mixed?next[slot]:(next[slot]=next[slot].slice()),values=row[column]=base.slice()
          for(let i=0;i<base.length;i++)if(mask&(1<<i)){
            let n
            if(header&1){
              const old=base[i]
              if(!Number.isFinite(old)||Math.fround(old)!==old)invalid()
              bits.setFloat32(0,old||0)
              bits.setUint32(0,bits.getUint32(0)^readUint())
              n=bits.getFloat32(0)
            }else{
              if(pos+4>bytes.length)invalid()
              n=view.getFloat32(pos,true)
              pos+=4
            }
            if(!Number.isFinite(n))invalid()
            values[i]=n
          }
        }
      }
      rows=next
    }
    revision=packet.rev
    return rows
  }}
}

/** One independent outbound clock per negotiated socket. Sample only when
 * writable so reading an edge-triggered action cannot discard it under load.
 * A null idleKey forces delivery even if two actions encode identically. */
export function startSnapshotSender(socket, sample, {signal, onSend, period=100, heartbeat=1000, highWater=16384}={}) {
  if (![period,heartbeat,highWater].every(Number.isFinite)||period<=0||heartbeat<period||highWater<0)
    throw Error('Invalid snapshot clock')
  let timer, last=-Infinity, key, stopped=false
  function stop(){
    stopped=true
    clearInterval(timer)
    signal?.removeEventListener('abort',stop)
  }
  function send(){
    if(stopped||signal?.aborted||socket.readyState!==1)return stop()
    if(socket.bufferedAmount>highWater)return
    try{
      const next=sample(),now=performance.now()
      if(next.idleKey!=null&&next.idleKey===key&&now-last<heartbeat)return
      socket.send(next.data)
      onSend?.()
      last=now
      key=next.idleKey
    }catch{
      stop()
      socket.close()
    }
  }
  signal?.addEventListener('abort',stop,{once:true})
  timer=setInterval(send,period)
  send()
  return stop
}

/** Local presentation budget only. Stable ties and a distance margin prevent
 * nearby actors swapping slots every frame. Priority IDs precede distance. */
export function nearbySelection(limit,margin=1){
  if(!Number.isSafeInteger(limit)||limit<1||!Number.isFinite(margin)||margin<0)throw Error('Invalid presentation budget')
  let previous=new Set()
  return (rows,priority=[])=>{
    const rank=new Map(priority.map((id,i)=>[id,i]))
    const ordered=rows.map(([id,distance])=>({id,rank:rank.get(id)??priority.length,
      distance:distance-(previous.has(id)?margin:0)}))
    ordered.sort((a,b)=>a.rank-b.rank||a.distance-b.distance||a.id-b.id)
    previous=new Set(ordered.slice(0,limit).map(x=>x.id))
    return new Set(previous)
  }
}

/** Map local monotonic time to the host clock using acknowledged inputs.
 * Subtract host processing and publication wait before estimating path delay.
 * A short minimum-RTT window rejects queue spikes. Never rewind playback. */
export function serverClock(clock=()=>performance.now()){
  let sequence=0,offset,shown=-Infinity,previous,rttMs,jitterMs=0
  function time(){
    const now=clock()
    if(now-previous>5000){
      sent.clear()
      samples.length=0
      offset=rttMs=undefined
      jitterMs=0
    }
    previous=now
    return now
  }
  const sent=new Map(),samples=[]
  return {
    sent(){
      sent.set(++sequence,time())
      sent.delete(sequence-128)
    },
    observe({ack,receivedMs,serverMs}){
      const now=time(),start=sent.get(ack)
      if(!Number.isFinite(serverMs))return
      if(offset===undefined)offset=serverMs-now
      if(start===undefined||!Number.isFinite(receivedMs)||receivedMs>serverMs)return
      sent.delete(ack)
      const rtt=now-start-(serverMs-receivedMs)
      if(rtt < -2 || rtt>5000)return
      const current=Math.max(0,rtt)
      if(rttMs!==undefined)jitterMs+=(Math.abs(current-rttMs)-jitterMs)/8
      rttMs=current
      samples.push({now,rtt:current,offset:(receivedMs-start+serverMs-now)/2})
      while(samples[0].now<now-10000)samples.shift()
      offset=samples.reduce((a,b)=>b.rtt<a.rtt?b:a).offset
    },
    metrics(){return {rttMs,jitterMs}},
    now(){
      const now=time()
      if(offset===undefined)return undefined
      return shown=Math.max(shown,now+offset)
    }
  }
}

/** Reconcile authorized finite actions on every rendered frame. A late
 * observer seeks to the current phase. Loss of visibility cancels immediately.
 * Keys are sender IDs, sequences distinguish successive actions. */
export function timedPairs({start,seek,stop}){
  const active=new Map()
  return (windows,now,visible)=>{
    for(const [id,old] of active){
      const next=windows.get(id)
      if(next?.seq===old.seq&&next.to===old.to&&visible(id,old.to)&&now<old.end)continue
      stop(id,old)
      active.delete(id)
    }
    let pending=false
    for(const [id,w] of windows){
      if(!visible(id,w.to)||!Number.isFinite(now)||!(w.end>w.begin)||now>=w.end)continue
      pending=true
      if(now<w.begin)continue
      if(!active.has(id)){
        if(!start(id,w))continue
        active.set(id,w)
      }
      seek(id,w,(now-w.begin)/(w.end-w.begin))
    }
    return pending
  }
}

/** Decode server::catalog::pack records. Pin the same catalog at both ends. */
export function catalogReader(catalog) {
  const digits='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'
  const fields=Object.keys(catalog).sort().map(key=>{
    const values=catalog[key]
    if(/[^\x00-\x7f]/.test(key)||!Array.isArray(values)||values.length>63||
       new Set(values).size!==values.length||values.some(v=>v!==null&&
         typeof v!=='string'&&typeof v!=='boolean'&&!Number.isFinite(v)))throw Error('Invalid catalog')
    return [key,values.slice()]
  })
  return wire=>{
    if(typeof wire!=='string'||wire.length!==fields.length)throw Error('Invalid catalog record')
    const entries=[]
    for(let i=0;i<fields.length;i++){
      const n=digits.indexOf(wire[i]),[key,values]=fields[i]
      if(n<0||n>values.length)throw Error('Invalid catalog choice')
      if(n)entries.push([key,values[n-1]])
    }
    return Object.fromEntries(entries)
  }
}

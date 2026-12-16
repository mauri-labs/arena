import {encode,decode} from './msgpack.js'

function encoder(){
  let sequence=0, barrier=0
  return (data,limit=0)=>{
    const payload=encode(sequence===0?data:JSON.parse(data))
    if(++sequence>0xffffffff || payload.length>4088)throw Error('Input limit exceeded')
    const reliable=sequence<=2 || sequence%10===0 || payload.length+8>limit
    if(reliable)barrier=sequence
    const bytes=new Uint8Array(payload.length+8)
    const header=new DataView(bytes.buffer)
    header.setUint32(0,sequence)
    header.setUint32(4,barrier)
    bytes.set(payload,8)
    return {bytes,reliable}
  }
}

// Adapt a fresh WebSocket before attaching any application listeners.
export function binarySocket(ws){
  const pack=encoder(),send=ws.send.bind(ws)
  ws.binaryType='arraybuffer'
  ws.send=data=>send(pack(data).bytes)
  ws.addEventListener('message',event=>{
    try{
      if(!(event.data instanceof ArrayBuffer))throw Error('Expected binary')
      Object.defineProperty(event,'data',{value:JSON.stringify(decode(new Uint8Array(event.data)))})
    }catch{
      event.stopImmediatePropagation()
      ws.close(4002,'Invalid frame')
    }
  },true)
  return ws
}

async function receive(reader,deliver){
  let frame,offset=0
  const header=new Uint8Array(4)
  for(;;){
    const {done,value}=await reader.read()
    if(done)return
    for(let i=0;i<value.length;){
      const target=frame??header
      const n=Math.min(target.length-offset,value.length-i)
      target.set(value.subarray(i,i+n),offset)
      offset+=n
      i+=n
      if(offset!==target.length)continue
      offset=0
      if(frame){
        deliver(decode(frame))
        frame=undefined
      }else{
        const size=new DataView(header.buffer).getUint32(0)
        if(!size||size>8388608)throw Error('Invalid stream frame')
        frame=new Uint8Array(size)
      }
    }
  }
}

function connected(wt,stream,replaceable,onFailure){
  const pack=encoder(),tx=stream.writable.getWriter(),dg=wt.datagrams.writable.getWriter()
  const incoming=wt.datagrams.readable.getReader(),rx=stream.readable.getReader()
  let watchdog,pending=false
  function reset(){
    clearTimeout(watchdog)
    watchdog=setTimeout(fail,6500)
  }
  function finish(code){
    if(socket.readyState!==1)return
    socket.readyState=3
    socket.detach?.()
    clearTimeout(watchdog)
    try{wt.close()}catch{}
    for(const lock of [tx,dg,incoming,rx])lock.releaseLock()
    socket.onclose?.({code})
  }
  function fail(){
    if(socket.readyState===1)onFailure()
    finish(1006)
  }
  const socket={
    readyState:1,bufferedAmount:0,
    close:()=>finish(1000),
    send(data){
      if(socket.readyState!==1)throw Error('Disconnected')
      const limit=!pending && replaceable(data)?wt.datagrams.maxDatagramSize:0
      const {bytes,reliable}=pack(data,limit)
      if(!reliable){
        pending=true
        dg.write(bytes).then(()=>{pending=false},fail)
        return
      }
      const chunk=new Uint8Array(4+bytes.length)
      new DataView(chunk.buffer).setUint32(0,bytes.length)
      chunk.set(bytes,4)
      socket.bufferedAmount+=chunk.length
      tx.write(chunk).then(()=>{socket.bufferedAmount-=chunk.length},fail)
    }
  }
  reset()
  async function states(){
    while(socket.readyState===1){
      const {done,value}=await incoming.read()
      if(done)return
      if(socket.readyState===1)socket.onstate?.(decode(value))
    }
  }
  states().catch(fail)
  wt.closed.then(info=>finish(info.closeCode),fail)
  receive(rx,packet=>{
    if(socket.readyState!==1)return
    if(Number.isInteger(packet.closeCode))return finish(packet.closeCode)
    reset()
    socket.onmessage?.({data:JSON.stringify(packet)})
  }).then(fail,fail)
  return socket
}

// Scope cooldown to one game's connection manager. Never reuse a ticket after send.
export function gameConnector(){
  let retryAfter=0
  const cool=()=>{retryAfter=Date.now()+60000}
  return async ({url,wsUrl,signal,replaceable=()=>false,options={},timeout=1800})=>{
    signal?.throwIfAborted()
    function own(socket){
      if(signal){
        const abort=()=>{if(socket.readyState<2)socket.close()}
        signal.addEventListener('abort',abort,{once:true})
        const detach=()=>signal.removeEventListener('abort',abort)
        if(socket.addEventListener)socket.addEventListener('close',detach,{once:true})
        else socket.detach=detach
      }
      return socket
    }
    if(url && globalThis.WebTransport && Date.now()>=retryAfter){
      let wt,timer,cancel
      try{
        wt=new WebTransport(url,options)
        wt.closed.catch(()=>{})
        const deadline=new Promise((_,reject)=>{
          timer=setTimeout(()=>reject(Error('QUIC timeout')),timeout)
          cancel=()=>reject(Error('Cancelled'))
          signal?.addEventListener('abort',cancel,{once:true})
        })
        const stream=await Promise.race([deadline,wt.ready.then(()=>wt.createBidirectionalStream())])
        signal?.throwIfAborted()
        return own(connected(wt,stream,replaceable,cool))
      }catch{
        try{wt?.close()}catch{}
        signal?.throwIfAborted()
        cool()
      }finally{
        clearTimeout(timer)
        if(cancel)signal?.removeEventListener('abort',cancel)
      }
    }
    signal?.throwIfAborted()
    return own(binarySocket(new WebSocket(wsUrl)))
  }
}

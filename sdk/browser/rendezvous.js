import {GRID_SCHEMA} from './grid.js'
// A one-shot, ticket-bound introduction. The broker multiplexes transport
// envelopes, never owns a simulation, and drops out after direct admission.
import {createPeerLink} from './peer-link.js'
import {peerRoom} from './peer-room.js'
import {WireCodec,PROTOBUF} from './match-v1.js'

const utf8=new TextEncoder()
const noop=()=>{}
const uuid=/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/
export function connectRoom({url,count,room,ticket,release,creator=false,iceServers=[],onRoute=noop}){
  const target=new URL(url)
  if((target.protocol!=='wss:' && !(target.protocol==='ws:' && target.hostname==='127.0.0.1'))||
    target.search||target.hash||target.username||target.password||!uuid.test(room)||!uuid.test(ticket)||
    !Number.isInteger(count)||count<2||count>8||!release)throw Error('Invalid introduction')
  const grants=creator?Array.from({length:count},()=>crypto.randomUUID()):null
  const wire=new WireCodec()
  wire.encode({type:'schema',matchId:room,release,wireSchema:GRID_SCHEMA})
  let local,host,slot,rtc,phase='register',timer,detached=false,disconnected=false
  const peers=new Map()
  const channel=new WebSocket(target.href,[PROTOBUF])
  channel.binaryType='arraybuffer'
  const socket={protocol:PROTOBUF,readyState:0,binaryType:'arraybuffer',
    get bufferedAmount(){return phase==='direct'?0:channel.bufferedAmount},
    send(bytes){
      if(socket.readyState!==1)throw Error('Not admitted')
      if(creator)queueMicrotask(()=>local?.receive(bytes))
      else if(!forward(slot,bytes))finish()
    },
    close:finish
  }
  const registration=setTimeout(finish,12000)
  function finish(){
    if(socket.readyState===3)return
    socket.readyState=3
    clearTimeout(registration)
    clearTimeout(timer)
    phase='closed'
    rtc?.close()
    host?.stop()
    channel.close()
    socket.onclose?.()
  }
  function open(){
    if(socket.readyState!==0)return
    clearTimeout(registration)
    socket.readyState=1
    socket.onopen?.()
  }
  function incoming(bytes){
    const data=Uint8Array.from(bytes).buffer
    queueMicrotask(()=>{if(socket.readyState===1)socket.onmessage?.({data})})
    return true
  }
  function route(kind,index,bytes=new Uint8Array()){
    if(channel.readyState!==1||bytes.byteLength>16384||channel.bufferedAmount>512*1024)return false
    const packet=new Uint8Array(2+bytes.byteLength)
    packet.set([kind,index])
    packet.set(new Uint8Array(bytes.buffer??bytes,bytes.byteOffset??0,bytes.byteLength),2)
    channel.send(packet)
    return true
  }
  function forward(id,bytes){return phase==='direct'?rtc.send(bytes):route(4,id,bytes)}
  function attach(id){
    const p=host.attach({local:false,send:bytes=>forward(id,bytes),close(){
      peers.delete(id)
      if(!detached)route(6,id)
    }})
    peers.set(id,p)
  }
  function signal(text){
    if(!route(5,slot,wire.encode({type:'signal',signal:text})))finish()
  }
  function commit(mode){
    if(phase!=='negotiating')return
    clearTimeout(timer)
    phase=mode
    if(mode==='relay')rtc?.close()
    if(creator){
      attach(slot)
      signal(mode)
    }else open()
    onRoute(mode)
    if(mode==='direct'){
      // The host discards its introduction socket after the guest sends
      // the first authenticated frame over the reliable data channel.
      detached=true
      if(!creator)channel.close()
    }
  }
  let localReady=false,remoteReady=false
  function fallback(){
    if(phase==='direct')return finish()
    if(phase!=='negotiating')return
    if(creator)commit('relay')
    else signal('fallback')
  }
  function negotiate(){
    phase='negotiating'
    if(creator)timer=setTimeout(fallback,6500)
    try{
      rtc=createPeerLink({initiator:creator,iceServers,relayOnly:false,
        authorize:()=>phase==='negotiating'||phase==='direct',
        signal:body=>{if(phase==='negotiating')signal('rtc:'+JSON.stringify(body))},
        onOpen(){
          localReady=true
          if(!creator)signal('ready')
          else if(remoteReady)commit('direct')
        },
        onFrame(bytes){
          if(phase!=='direct')return finish()
          if(creator){if(!disconnected)channel.close();peers.get(slot)?.receive(bytes)}
          else incoming(bytes)
        },
        onClose:fallback})
      rtc.start().catch(fallback)
    }catch{fallback()}
  }
  function control(bytes){
    if(phase!=='negotiating')return
    const {type,signal:text}=wire.decode(bytes)
    if(type!=='signal'||typeof text!=='string')return finish()
    if(text.startsWith('rtc:')){
      rtc?.receive(JSON.parse(text.slice(4))).catch(fallback)
    }else if(creator && text==='ready'){
      remoteReady=true
      if(localReady)commit('direct')
    }else if(creator && text==='fallback')fallback()
    else if(!creator && (text==='relay'||(text==='direct'&&localReady)))commit(text)
    else finish()
  }
  channel.onopen=()=>{
    if(channel.protocol!==PROTOBUF||!route(creator?1:2,0,utf8.encode(count+'.'+ticket)))finish()
  }
  channel.onerror=()=>{if(!detached)finish()}
  channel.onclose=()=>{disconnected=true;if(!detached)finish()}
  channel.onmessage=({data})=>{
    try{
      if(detached||socket.readyState===3)return
      if(!(data instanceof ArrayBuffer)||data.byteLength<2||data.byteLength>16386)return finish()
      const [kind,id]=new Uint8Array(data,0,2)
      const bytes=new Uint8Array(data,2)
      if(kind===3 && id===0 && creator && !host){
        host=peerRoom({count,room,tickets:grants,sharedTicket:ticket,release,
          onStart(){if(!detached)route(7,0)},onEnd:finish})
        local=host.attach({local:true,send:incoming,close:finish})
        phase='waiting'
        return open()
      }
      if(!id||id>=count||(!creator&&slot&&slot!==id))return finish()
      if(kind===3){
        if((creator&&!host)||peers.has(id)||(!creator&&slot))return finish()
        slot=id
        if(count===2)return negotiate()
        phase='relay'
        return creator?attach(id):open()
      }
      if(kind===6){
        if(!creator||count===2)return finish()
        const p=peers.get(id)
        peers.delete(id)
        return p?.detach()
      }
      if(kind===5 && count===2 && slot===id)return control(bytes)
      if(kind!==4||phase!=='relay')return finish()
      if(creator)peers.get(id)?.receive(bytes)
      else incoming(bytes)
    }catch{finish()}
  }
  return {socket,grant:creator?grants[0]:ticket}
}

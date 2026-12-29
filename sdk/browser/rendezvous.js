import {GRID_SCHEMA} from './grid.js'
// A one-shot, ticket-bound introduction. The broker multiplexes transport
// envelopes, never owns a simulation, and drops out after direct admission.
import {createPeerLink} from './peer-link.js'
import {peerRoom} from './peer-room.js'
import {WireCodec,PROTOBUF} from './match-v1.js'

const utf8=new TextEncoder()
const noop=()=>{}
const uuid=/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/
export function connectRoom({url,count,room,ticket,release,creator=false,iceServers=[],onRoute=noop,allowRelay}){
  const target=new URL(url)
  if((target.protocol!=='wss:' && !(target.protocol==='ws:' && target.hostname==='127.0.0.1'))||
    target.search||target.hash||target.username||target.password||!uuid.test(room)||!uuid.test(ticket)||
    !Number.isInteger(count)||count<2||count>8||!release)throw Error('Invalid introduction')
  if(allowRelay!==undefined&&allowRelay!==true&&allowRelay!==false)throw Error('Invalid introduction')
  const cascade=allowRelay===true||allowRelay===false
  const grants=creator?Array.from({length:count},()=>crypto.randomUUID()):null
  const wire=new WireCodec()
  wire.encode({type:'schema',matchId:room,release,wireSchema:GRID_SCHEMA})
  let local,host,slot,rtc,phase='register',timer,detached=false,disconnected=false
  const peers=new Map()
  const edges=new Map()
  let roomRelay=false,began=false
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
    for(const edge of edges.values()){
      clearTimeout(edge.timer)
      edge.rtc?.close()
    }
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
  function relayOk(){return cascade?roomRelay:true}
  function edgeOf(id){return cascade?edges.get(id):null}
  function forward(id,bytes){
    const edge=edgeOf(id)
    if(cascade){
      if(edge?.route==='direct')return edge.rtc?.send(bytes)===true
      if(edge?.route==='relay'&&relayOk())return route(4,id,bytes)
      return false
    }
    return phase==='direct'?rtc.send(bytes):route(4,id,bytes)
  }
  function attach(id){
    const p=host.attach({local:false,send:bytes=>forward(id,bytes),close(){
      peers.delete(id)
      if(!detached)route(6,id)
    }})
    peers.set(id,p)
  }
  function signal(text,id=slot){
    if(!route(5,id,wire.encode({type:'signal',signal:text})))finish()
  }
  function dropSlot(id){
    const edge=edges.get(id)
    if(edge){
      clearTimeout(edge.timer)
      edge.route='closed'
      edge.rtc?.close()
      edges.delete(id)
    }
    const p=peers.get(id)
    peers.delete(id)
    p?.detach()
  }
  function settled(){
    if(!creator||!cascade||!began)return
    for(let id=1;id<count;id++){
      const edge=edges.get(id)
      if(!edge||(edge.route!=='direct'&&edge.route!=='relay'))return
    }
    clearTimeout(timer)
    let allDirect=true
    for(const edge of edges.values())if(edge.route!=='direct')allDirect=false
    phase=allDirect?'direct':'relay'
    if(allDirect)detached=true
    onRoute(phase)
    if(allDirect&&!disconnected)channel.close()
  }
  function commit(mode,id=slot){
    if(cascade){
      const edge=edges.get(id)
      if(!edge||edge.route!=='negotiating')return
      clearTimeout(edge.timer)
      if(!creator)clearTimeout(timer)
      edge.route=mode
      if(mode==='direct'&&!creator)detached=true
      if(mode==='relay'){
        const link=edge.rtc
        edge.rtc=null
        link?.close()
      }
      if(creator){
        attach(id)
        signal(mode,id)
        settled()
      }else{
        phase=mode
        open()
        onRoute(mode)
        if(mode==='direct')channel.close()
      }
      return
    }
    if(phase!=='negotiating')return
    clearTimeout(timer)
    phase=mode
    if(mode==='direct')detached=true
    if(mode==='relay')rtc?.close()
    if(creator){
      attach(slot)
      signal(mode)
    }else open()
    onRoute(mode)
    if(mode==='direct'){
      // The host discards its introduction socket after the guest sends
      // the first authenticated frame over the reliable data channel.
      if(!creator)channel.close()
    }
  }
  let localReady=false,remoteReady=false
  function fallback(id=slot){
    if(cascade){
      const edge=edges.get(id)
      if(!edge||edge.route==='closed'||edge.route==='relay')return
      if(edge.route==='direct'){
        if(count===2)return finish()
        return creator?dropSlot(id):finish()
      }
      if(edge.route!=='negotiating')return
      if(!relayOk())return finish()
      if(creator)commit('relay',id)
      else signal('fallback',id)
      return
    }
    if(phase==='direct')return finish()
    if(phase!=='negotiating')return
    if(creator)commit('relay')
    else signal('fallback')
  }
  function negotiate(id=slot){
    if(cascade){
      const edge=edges.get(id)
      if(!edge||edge.route==='negotiating')return
      edge.route='negotiating'
      edge.localReady=false
      edge.remoteReady=false
      try{
        edge.rtc=createPeerLink({initiator:creator,iceServers,relayOnly:false,
          authorize:()=>edge.route==='negotiating'||edge.route==='direct',
          signal:body=>{if(edge.route==='negotiating')signal('rtc:'+JSON.stringify(body),id)},
          onOpen(){
            edge.localReady=true
            if(!creator)signal('ready',id)
            else if(edge.remoteReady)commit('direct',id)
          },
          onFrame(bytes){
            if(edge.route!=='direct')return finish()
            if(creator){
              if(phase==='direct'&&!disconnected)channel.close()
              peers.get(id)?.receive(bytes)
            }else incoming(bytes)
          },
          onClose:()=>fallback(id)})
        edge.rtc.start().catch(()=>fallback(id))
      }catch{fallback(id)}
      return
    }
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
  function hostFallback(){
    if(!cascade||!creator)return
    for(const [id,edge] of edges){
      if(edge.route==='negotiating')fallback(id)
    }
  }
  function beginCascade(){
    if(!creator||began)return
    for(let id=1;id<count;id++)if(!edges.get(id)?.hello)return
    began=true
    roomRelay=allowRelay===true
    for(const edge of edges.values())if(!edge.relay)roomRelay=false
    const start=roomRelay?'cascade:start:auto-relay':'cascade:start:direct'
    phase='negotiating'
    timer=setTimeout(hostFallback,6500)
    for(const id of edges.keys()){
      signal(start,id)
      negotiate(id)
    }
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
  function cascadeControl(id,bytes){
    const {type,signal:text}=wire.decode(bytes)
    if(type!=='signal'||typeof text!=='string')return finish()
    if(creator){
      const edge=edges.get(id)
      if(!edge)return finish()
      if(text.startsWith('cascade:hello:')){
        if(began||edge.hello)return
        const code=text.slice(14)
        if(code!=='direct'&&code!=='auto'&&code!=='auto-relay')return finish()
        edge.hello=code
        edge.relay=code==='auto-relay'
        return beginCascade()
      }
      if(edge.route==='direct'||edge.route==='relay')return
      if(edge.route!=='negotiating')return finish()
      if(text.startsWith('rtc:')){
        edge.rtc?.receive(JSON.parse(text.slice(4))).catch(()=>fallback(id))
      }else if(text==='ready'){
        edge.remoteReady=true
        if(edge.localReady)commit('direct',id)
      }else if(text==='fallback')fallback(id)
      else finish()
      return
    }
    if(slot!==id)return finish()
    if(text.startsWith('cascade:start:')){
      if(began)return finish()
      const mode=text.slice(14)
      if(mode==='auto-relay'){
        if(allowRelay!==true)return finish()
        roomRelay=true
      }else if(mode==='direct')roomRelay=false
      else return finish()
      began=true
      clearTimeout(registration)
      timer=setTimeout(()=>fallback(slot),6500)
      negotiate(slot)
      return
    }
    const edge=edges.get(slot)
    if(!edge)return finish()
    if(edge.route==='direct'||edge.route==='relay')return
    if(edge.route!=='negotiating')return finish()
    if(text.startsWith('rtc:')){
      edge.rtc?.receive(JSON.parse(text.slice(4))).catch(()=>fallback(slot))
    }else if(text==='direct'&&edge.localReady)commit('direct',slot)
    else if(text==='relay'){
      if(!roomRelay)return finish()
      commit('relay',slot)
    }else finish()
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
          cascadeMode:cascade?()=>[...edges.values()].every(edge=>edge.route==='direct')?'wan':null:undefined,
          onStart(){if(!detached)route(7,0)},onEnd:finish})
        local=host.attach({local:true,send:incoming,close:finish})
        phase='waiting'
        return open()
      }
      if(!id||id>=count||(!creator&&slot&&slot!==id))return finish()
      if(kind===3){
        if((creator&&!host)||peers.has(id)||edges.has(id)||(!creator&&slot))return finish()
        slot=id
        if(cascade){
          if(creator){
            edges.set(id,{hello:null,relay:false,route:'waiting',rtc:null,localReady:false,remoteReady:false})
            return
          }
          edges.set(id,{hello:allowRelay===true?'auto-relay':'direct',relay:allowRelay===true,
            route:'waiting',rtc:null,localReady:false,remoteReady:false})
          signal(allowRelay===true?'cascade:hello:auto-relay':'cascade:hello:direct',id)
          return
        }
        if(count===2)return negotiate()
        phase='relay'
        return creator?attach(id):open()
      }
      if(kind===6){
        if(!creator)return finish()
        if(cascade){
          const edge=edges.get(id)
          if(edge?.route==='direct')return
          if(count===2)return finish()
          if(edge&&(edge.route==='waiting'||edge.route==='negotiating')&&began)return finish()
          return dropSlot(id)
        }
        if(count===2)return finish()
        const p=peers.get(id)
        peers.delete(id)
        return p?.detach()
      }
      if(kind===5){
        if(cascade){
          if(creator? !edges.has(id):slot!==id)return finish()
          return cascadeControl(id,bytes)
        }
        if(count===2 && slot===id)return control(bytes)
      }
      if(kind!==4)return finish()
      if(cascade){
        if(!relayOk())return finish()
        if(creator){
          if(edges.get(id)?.route!=='relay')return finish()
          return peers.get(id)?.receive(bytes)
        }
        if(phase!=='relay')return finish()
        return incoming(bytes)
      }
      if(phase!=='relay')return finish()
      if(creator)peers.get(id)?.receive(bytes)
      else incoming(bytes)
    }catch{finish()}
  }
  return {socket,grant:creator?grants[0]:ticket}
}

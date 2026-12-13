// Deterministic ordered transport. The first argument optionally selects a
// previous session module so both versions receive exactly the same packets.
import {pathToFileURL} from 'node:url'
import assert from 'node:assert/strict'
const {peerRoster}=await import(process.argv[2]?pathToFileURL(process.argv[2]):'../browser/session.js')
const percentile=(values,p)=>[...values].sort((a,b)=>a-b)[Math.floor(values.length*p)]
const round=x=>Math.round(x*100)/100
const report={}
for(const network of ['steady','jitter','burst']){
 for(const mode of ['near','far','switch']){
  let now=0,arrival=0,pose,previous
  const roster=peerRoster({clock:()=>now,create:()=>null,smoothing:17,snapDistance:4,sampleIntervalMs:r=>r[2]})
  const packets=[]
  for(let t=0;t<=30000;t+=100){
   const slow=mode==='far'||(mode==='switch'&&t>=8000&&t<20000)
   if(!slow||t%500===0)pose=[4*t/1000,0,0,0]
   const delay=network==='steady'?30:30+[0,14,55,8,22,80,3,47,5,11,32][t/100%11]+(network==='burst'&&t%3000===0?230:0)
   arrival=Math.max(arrival, t+delay)
   packets.push({arrival,t,pose,interval:slow?500:0})
  }
  const ages=[],errors=[]
  let held=0
  for(let frame=0;frame<1800;frame++){
   now=frame*1000/60
   while(packets[0]?.arrival<=now){
    const p=packets.shift()
    roster.sync([[1,p.pose,p.interval]],900000+p.t)
   }
   roster.sample(1/60,(_,p)=>{
    if(now>=2000){
     const speed=(p[0]-previous)*60
     assert.ok(speed>=-1e-7&&p[0]<=now*.004+1e-7)
     ages.push(now-p[0]/.004)
     errors.push(Math.abs(speed-4))
     if(speed<.01)held++
    }
    previous=p[0]
   })
  }
  if(!process.argv[2]){
   assert.ok(Math.max(...errors)<4.001,'catch-up exceeded twice the source speed')
   if(network!=='burst'&&mode!=='switch')assert.equal(held,0)
  }
  report[network+'-'+mode]={medianAgeMs:round(percentile(ages,.5)),p95AgeMs:round(percentile(ages,.95)),p95SpeedErrorMps:round(percentile(errors,.95)),maxSpeedErrorMps:round(Math.max(...errors)),heldPercent:round(100*held/ages.length)}
 }
}
console.log(JSON.stringify(report,null,2))

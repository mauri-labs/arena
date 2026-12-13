// Wrap only after negotiation. Preserve the existing snapshot codec unchanged.
export function actionFrame(frame, actions, focus=null, resume=null) {
  const packet=focus==null ? {frame, actions} : {frame, actions, focus}
  if(resume)packet.resume=resume
  return packet
}
export function readActionFrame(packet) {
  if (!packet || !Object.hasOwn(packet,'frame') || !packet.actions || typeof packet.actions !== 'object')
    throw Error('Missing action decision')
  return packet
}

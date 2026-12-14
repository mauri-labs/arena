type Vector = [number,number,number]
export interface Body {
  id:number
  owner:number|null
  contact:boolean
  supported:boolean
  sleeping:boolean
  position:Vector
  rotation:[number,number,number,number]
  linearVelocity:Vector
  angularVelocity:Vector
}
export interface BodyFrame {
  generation:number
  sequence:number
  tick:number
  timeMs:number
  bodies:Body[]
}
export type BodySample = Body & {tick:number,timeMs:number}
export function sampleBody(a:BodySample,b:BodySample,timeMs:number):BodySample
export function bodyStream(generation:number,limit?:number): {
  reset(generation:number):void
  accept(frame:BodyFrame,arrivalMs:number):boolean
  delayMs():number
  sample(id:number,displayMs:number):BodySample|undefined
}

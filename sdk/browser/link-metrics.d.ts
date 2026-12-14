export function measureLink(samples:readonly (number|null)[], good:number): {median:number,unstable:boolean}|null
export function monitorLink(url:string,onSamples:(samples:(number|null)[])=>void,onReset?:()=>void):()=>void

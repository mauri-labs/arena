export function predictInteraction(input: {
  free:boolean, ageMs:number, reachablePeers:number, contested:boolean, rttMs:number
}): 'preview'|'predict'
export function correctionMs(distanceMetres:number,safe:boolean):number

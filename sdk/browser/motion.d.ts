export function readMotion(data: DataView, visit: (slot:number,x:number,z:number,yaw:number)=>void, capacity?:number): boolean;
export function predictionJournal<I>(capacity:number): {
  append(input:I): boolean;
  batch(limit:number): {first:number,inputs:I[]};
  reconcile<S>(confirmed:number,state:S,step:(state:S,input:I)=>S): S | undefined;
  readonly ack:number;
  readonly pending:number;
};

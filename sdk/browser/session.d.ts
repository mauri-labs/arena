export interface SocketAttempt {
  attach(socket: WebSocket, handlers: { open(): void; message(event: MessageEvent): void; close?(event: CloseEvent): void }): void
  ready(): void
  stop(): void
  active(): boolean
  signal: AbortSignal
}
export function socketSession(options: {
  start(attempt: SocketAttempt): void | Promise<void>
  disconnected?(): void
  initialDelay?: number
  maxDelay?: number
  handshakeTimeout?: number
}): { connect(): void; stop(): void; readonly socket?: WebSocket }

type Pose = [number, number, number, number]
export function peerRoster<Id, Extra extends unknown[], Value>(options: {
  create(row: [Id, Pose, ...Extra]): Value
  update?(value: Value, row: [Id, Pose, ...Extra]): void
  remove?(value: Value): void
  smoothing: number
  snapDistance: number
  sampleIntervalMs?(row: [Id, Pose, ...Extra]): number
  clock?:()=>number
}): {
  sync(rows: [Id, Pose, ...Extra][], serverMs?:number): void
  move(id: Id, goal: Pose): void
  forEach(visit: (id: Id, value: Value, pose: Pose) => void): void
  sample(dt: number, visit: (id: Id, pose: Pose, value: Value, goal: Pose, sampledServerMs?: number) => void): void
  readonly size: number
}
export function signalChannel(options?:{retainMs?:number,clock?:()=>number}): {
  queue(code: string, target?: number, invite?: number): boolean
  packet<T>(pose: T): T | {pose: T, code: string, target: number, invite?: number}
  receive(id: number, signal: readonly [number,string,number] | null): boolean
  remove(id: number): void
  reset(): void
}

/** One decoder per ordered connection. Treat nested values as immutable. */
export function rowStream(): {
  reset(): void
  read(packet: unknown): readonly (readonly unknown[])[]
}
export function startSnapshotSender(socket: WebSocket, sample:()=>{data:string,idleKey?:string|null},
  options?:{signal?:AbortSignal,onSend?:()=>void,period?:number,heartbeat?:number,highWater?:number}):()=>void
export function nearbySelection(limit:number,margin?:number):
  (rows:[number,number][],priority?:number[])=>Set<number>

export function serverClock(clock?:()=>number): {
  metrics():{rttMs:number|undefined,jitterMs:number}
  sent():void
  observe(packet:{ack:number,receivedMs:number,serverMs:number}):void
  now():number|undefined
}
interface PairWindow {seq:number,to:number,action:string,begin:number,end:number}
export function timedPairs(callbacks:{
  start(id:number,window:PairWindow):boolean
  seek(id:number,window:PairWindow,phase:number):void
  stop(id:number,window:PairWindow):void
}):(windows:Map<number,PairWindow>,now:number|undefined,visible:(from:number,to:number)=>boolean)=>boolean

export function catalogReader<T extends Record<string, readonly (string|number|boolean|null)[]>>(
  catalog: T
): (wire:string) => Partial<{[K in keyof T]: T[K][number]}>

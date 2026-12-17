export function motionReader(capacity?: number): {
  reset(roster: number, tick: number, poses: number[][]): boolean;
  read(data: DataView, visit: (slot: number, x: number, z: number, yaw: number) => void): boolean;
};
export function predictionJournal<I>(capacity: number): {
  append(input: I): boolean;
  batch(limit: number): { first: number; inputs: I[] };
  reconcile<S>(confirmed: number, state: S, step: (state: S, input: I) => S): S | undefined;
  readonly ack: number;
  readonly pending: number;
};
export type SceneProjection = {
  owner: number | null
  properties: Record<string, unknown>
}

export function createSceneReplica<Handle>(options: {
  project(row: readonly unknown[]): SceneProjection
  create(id: number, owner: number | null, properties: Readonly<Record<string, unknown>>): Handle
  update?(handle: Handle, owner: number | null, properties: Readonly<Record<string, unknown>>): void
  remove?(handle: Handle): void
  ownership?(handle: Handle, owner: number | null, previous: number | null): void
  allowlist?: readonly string[]
  localOwner?: number
}): {
  apply(packet: unknown, epoch?: number): boolean
  reconnect(epoch: number): void
  writeLocal(id: number, properties: Record<string, unknown>): boolean
  get(id: number): Handle | undefined
  forEach(visit: (id: number, handle: Handle) => void): void
  dispose(): void
  readonly size: number
  readonly epoch: number
  /** False after reconnect or a malformed packet until a full authoritative snapshot is applied. */
  readonly baselineReady: boolean
}

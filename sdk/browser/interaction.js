// Choose optimistic predict vs conservative preview for an interaction target.
export function predictInteraction({free, ageMs, reachablePeers, contested, rttMs}) {
  if (!Number.isFinite(ageMs) || ageMs < 0 || ageMs > 150) return 'preview'
  if (!Number.isFinite(rttMs) || rttMs < 0 || rttMs > 350) return 'preview'
  if (reachablePeers !== 0 || contested !== false || free !== true) return 'preview'
  return 'predict'
}

// Soft correction window from predicted pose error; disabled when unsafe.
export function correctionMs(distanceMetres, safe) {
  if (safe !== true || !Number.isFinite(distanceMetres) || distanceMetres < 0) return 0
  if (distanceMetres <= 0.03) return 50
  if (distanceMetres <= 0.2) return 100
  if (distanceMetres <= 1) return 200
  return 300
}

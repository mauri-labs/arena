// Event-driven client guard for space visits. Absolute state uses a strictly
// increasing tick. Revisioned deltas recover once on a gap or epoch change
// and resume only from a snapshot. A new visit invalidates older callbacks.
// No timers.

const isInt = (n) => Number.isSafeInteger(n);
const isTick = (n) => isInt(n) && n >= 0;
const isEpoch = isTick;
const isRev = isTick;
const isRecord = (v) => !!v && typeof v === "object" && !Array.isArray(v);

export function createSpaceCursor() {
  let live = null;

  function begin(scope) {
    const visit = {
      scope,
      tick: null,
      rowsTick: null,
      rowsRevision: null,
      epoch: null,
      revision: null,
      pendingEpoch: null,
      minimum: 0,
      recovering: false,
      closed: false,
    };
    live = visit;

    const current = () => live === visit && !visit.closed;

    return {
      accept(spaceTick) {
        if (!current() || !isTick(spaceTick)) return false;
        if (visit.tick !== null && spaceTick <= visit.tick) return false;
        visit.tick = spaceTick;
        return true;
      },
      // Reliable roster patches have their own uint32 serial. A datagram may
      // overtake this stream. More than one patch can share a simulation tick.
      rows(spaceTick, serial) {
        if (!current() || !isTick(spaceTick) || !isRev(serial) || serial > 0xffffffff)
          return false;
        if (visit.rowsTick !== null) {
          const distance = (serial - visit.rowsRevision) >>> 0;
          if (spaceTick < visit.rowsTick || !distance || distance >= 0x80000000)
            return false;
        }
        visit.rowsTick = spaceTick;
        visit.rowsRevision = serial;
        return true;
      },
      close() {
        visit.closed = true;
        if (live === visit) live = null;
      },
      snapshot(frame) {
        if (!current() || !isRecord(frame)) return false;
        const epoch = frame.epoch;
        const revision = frame.revision;
        if (!isEpoch(epoch) || !isRev(revision)) return false;
        if (visit.epoch !== null && epoch < visit.epoch) return false;
        if (visit.pendingEpoch !== null && epoch < visit.pendingEpoch) return false;
        if (epoch === visit.pendingEpoch && revision < visit.minimum) return false;
        if (
          visit.epoch === epoch &&
          visit.revision !== null &&
          revision < visit.revision
        ) {
          return false;
        }
        if (
          !visit.recovering &&
          visit.epoch === epoch &&
          visit.revision === revision
        ) {
          return false;
        }
        visit.epoch = epoch;
        visit.revision = revision;
        visit.pendingEpoch = null;
        visit.minimum = 0;
        visit.recovering = false;
        return true;
      },
      delta(frame) {
        if (!current() || !isRecord(frame)) return "ignore";
        const epoch = frame.epoch;
        const base = frame.base;
        const revision = frame.revision;
        if (!isEpoch(epoch) || !isRev(base) || !isRev(revision) || revision <= base) {
          return "ignore";
        }
        if (visit.epoch !== null && epoch < visit.epoch) return "ignore";
        if (visit.epoch === epoch && revision <= visit.revision) return "ignore";
        if (visit.recovering || epoch !== visit.epoch || base !== visit.revision) {
          // A late snapshot cannot clear a gap if a more recent change is known.
          if (visit.pendingEpoch === null || epoch > visit.pendingEpoch) {
            visit.pendingEpoch = epoch;
            visit.minimum = revision;
          } else if (epoch === visit.pendingEpoch) {
            visit.minimum = Math.max(visit.minimum, revision);
          }
          if (visit.recovering) return "ignore";
          visit.recovering = true;
          return "recover";
        }
        visit.revision = revision;
        return "apply";
      },
    };
  }

  return { begin };
}

//! Pace fence for untrusted 60 Hz host tick claims.
use std::time::{Duration, Instant};

const HZ: u128 = 60;
const NS_PER_SEC: u128 = 1_000_000_000;
const SLACK: u64 = 12;
const FIRST_MAX: u64 = 240;
const BURST_MAX: u64 = 120;
const REPLAY_MAX: u64 = 240;

#[derive(Default)]
pub(super) struct PaceFence {
    tick: u64,
    last_at: Option<Instant>,
    anchor_tick: u64,
    anchor_at: Option<Instant>,
    replay_until: Option<u64>,
}

impl PaceFence {
    pub(super) fn accept(&mut self, tick: u64, now: Instant) -> bool {
        let Some(last_at) = self.last_at else {
            if tick > FIRST_MAX {
                return false;
            }
            self.arm(tick, now);
            return true;
        };
        if now.checked_duration_since(last_at).is_none() {
            return false;
        }
        if tick < self.tick {
            return false;
        }
        if tick == self.tick {
            self.last_at = Some(now);
            return true;
        }
        let Some(delta) = tick.checked_sub(self.tick) else {
            return false;
        };
        if let Some(end) = self.replay_until {
            if tick <= end {
                self.tick = tick;
                self.last_at = Some(now);
                if tick == end {
                    self.replay_until = None;
                    self.anchor_tick = tick;
                    self.anchor_at = Some(now);
                }
                return true;
            }
        }
        if delta > BURST_MAX {
            return false;
        }
        let Some(anchor_at) = self.anchor_at else {
            return false;
        };
        let Some(elapsed) = now.checked_duration_since(anchor_at) else {
            return false;
        };
        let budget = wall_ticks(elapsed).saturating_add(SLACK);
        let max_tick = self.anchor_tick.saturating_add(budget);
        if tick > max_tick {
            return false;
        }
        self.tick = tick;
        self.last_at = Some(now);
        true
    }

    /// Trusted server rebase after an outage. Syncs to `tick` when the jump is
    /// at most 240, opens a delayed replay window of 240 from the pre-rebase
    /// tick, and resets the pace clock.
    pub(super) fn rebase(&mut self, tick: u64, now: Instant) {
        if tick < self.tick {
            return;
        }
        let origin = if let Some(last_at) = self.last_at {
            if now.checked_duration_since(last_at).is_none() {
                return;
            }
            let Some(delta) = tick.checked_sub(self.tick) else {
                return;
            };
            if delta > REPLAY_MAX {
                return;
            }
            self.tick
        } else {
            tick
        };
        self.replay_until = Some(origin.saturating_add(REPLAY_MAX));
        self.arm(tick, now);
    }

    fn arm(&mut self, tick: u64, now: Instant) {
        self.tick = tick;
        self.last_at = Some(now);
        self.anchor_tick = tick;
        self.anchor_at = Some(now);
    }
}

fn wall_ticks(elapsed: Duration) -> u64 {
    let ticks = elapsed.as_nanos().saturating_mul(HZ) / NS_PER_SEC;
    u64::try_from(ticks).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_sample_and_duplicates() {
        let t0 = Instant::now();
        let mut fence = PaceFence::default();
        assert!(!fence.accept(FIRST_MAX + 1, t0));
        assert!(fence.accept(FIRST_MAX, t0));
        assert!(fence.accept(FIRST_MAX, t0));
        assert!(!fence.accept(FIRST_MAX - 1, t0));
        assert_eq!(fence.tick, FIRST_MAX);
    }

    #[test]
    fn denies_fast_forward() {
        let t0 = Instant::now();
        let mut fence = PaceFence::default();
        assert!(fence.accept(1, t0));
        assert!(!fence.accept(1 + SLACK + 1, t0));
        assert_eq!(fence.tick, 1);
        assert!(fence.accept(1 + SLACK, t0));
        assert!(!fence.accept(1 + SLACK + SLACK, t0));
        assert_eq!(fence.tick, 1 + SLACK);
        assert!(!fence.accept(500, t0));
        assert_eq!(fence.tick, 1 + SLACK);

        let later = t0 + Duration::from_millis(1_000);
        assert!(fence.accept(1 + 60, later));
        assert!(!fence.accept(1 + 60 + SLACK + 1, later));
        assert_eq!(fence.tick, 1 + 60);
    }

    #[test]
    fn burst_cap_holds_regardless_of_idle() {
        let t0 = Instant::now();
        let mut fence = PaceFence::default();
        assert!(fence.accept(0, t0));
        let idle = t0 + Duration::from_secs(10);
        assert!(!fence.accept(BURST_MAX + 1, idle));
        assert_eq!(fence.tick, 0);
        assert!(fence.accept(BURST_MAX, idle));
        assert!(fence.accept(BURST_MAX * 2, idle));
        assert!(!fence.accept(BURST_MAX * 3 + 1, idle));
    }

    #[test]
    fn rebase_permits_delayed_replay_and_resets_clock() {
        let t0 = Instant::now();
        let mut fence = PaceFence::default();
        assert!(fence.accept(10, t0));
        let outage = t0 + Duration::from_secs(8);
        assert!(!fence.accept(10 + REPLAY_MAX, outage));

        fence.rebase(10, outage);
        assert!(fence.accept(10 + REPLAY_MAX, outage));
        assert!(!fence.accept(10 + REPLAY_MAX + SLACK + 1, outage));
        assert_eq!(fence.tick, 10 + REPLAY_MAX);
        let live = outage + Duration::from_millis(1_000);
        assert!(fence.accept(10 + REPLAY_MAX + 60, live));

        let mut rolled = PaceFence::default();
        assert!(rolled.accept(20, t0));
        rolled.rebase(19, outage);
        assert_eq!(rolled.tick, 20);
        rolled.rebase(20 + REPLAY_MAX + 1, outage);
        assert_eq!(rolled.tick, 20);
        assert!(!rolled.accept(19, outage));
        rolled.rebase(20, t0);
        assert_eq!(rolled.tick, 20);
        assert!(rolled.accept(20, outage));
    }

    #[test]
    fn rejects_time_rollback_and_tick_overflow() {
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(50);
        let mut fence = PaceFence::default();
        assert!(fence.accept(4, t1));
        assert!(!fence.accept(5, t0));
        assert!(!fence.accept(4, t0));
        assert!(!fence.accept(3, t1));
        assert_eq!(fence.tick, 4);

        fence.tick = u64::MAX - 1;
        fence.anchor_tick = u64::MAX - 1;
        fence.last_at = Some(t1);
        fence.anchor_at = Some(t1);
        fence.replay_until = None;
        assert!(fence.accept(u64::MAX, t1 + Duration::from_secs(1)));
        assert!(!fence.accept(u64::MAX, t1));
        fence.rebase(u64::MAX, t1 + Duration::from_secs(2));
        assert_eq!(fence.tick, u64::MAX);
        assert!(!fence.accept(0, t1 + Duration::from_secs(3)));
    }
}

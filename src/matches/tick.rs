//! Pure advance/show/save decisions for the match worker loop.
use crate::artifacts::Saving;
use multiplayer_server::timing::snapshot_tick;
use std::time::Duration;

/// Bound replay history even when a game never marks a milestone.
pub(super) const ACK_BACKLOG_LIMIT: i64 = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Decision {
    pub advance: bool,
    pub show: bool,
    pub save: bool,
}

/// Inputs for one worker-loop decision. Allocation-free: only borrowed ack slices.
#[derive(Debug, Clone, Copy)]
pub(super) struct DecisionArgs<'a> {
    pub changed: bool,
    pub ticked: bool,
    pub send_view: bool,
    pub first_view: bool,
    pub flush_on_pause: bool,
    pub checkpoints: bool,
    pub live: bool,
    pub realtime: bool,
    /// Match tick after any bump applied this iteration (same value `snapshot_tick` saw).
    pub tick: i64,
    pub hz: u32,
    pub snap_hz: u32,
    pub policy: Saving,
    pub since_checkpoint: Duration,
    /// `send_view && saves.pending()` from the worker.
    pub pending_with_view: bool,
    pub pending_ack: &'a [i64],
    pub captured_ack: &'a [i64],
}

/// Decide whether this iteration should advance, show views, and/or save.
pub(super) fn decide(args: DecisionArgs<'_>) -> Decision {
    let advance = args.changed || args.ticked;
    let snapshot_due =
        args.first_view || (args.ticked && snapshot_tick(args.tick, args.hz, args.snap_hz));
    let show = args.send_view
        || (args.policy == Saving::Strict && advance)
        || (args.changed
            && (args.snap_hz < 10 || !args.realtime || (args.checkpoints && !args.live)))
        || (advance && (snapshot_due || !args.realtime || (args.snap_hz == 0 && args.changed)));
    let backlog = args
        .pending_ack
        .iter()
        .zip(args.captured_ack)
        .any(|(a, b)| a - b >= ACK_BACKLOG_LIMIT);
    let save = args.checkpoints
        && (args.first_view
            || args.flush_on_pause
            || backlog
            || args.policy.due(
                args.since_checkpoint,
                args.realtime,
                advance,
                args.changed,
                args.pending_with_view,
            ));
    Decision {
        advance,
        show,
        save,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // pending_ack / captured_ack are `&[i64]` (same element type as MatchRow.acknowledged).
    fn args<'a>(pending: &'a [i64], captured: &'a [i64]) -> DecisionArgs<'a> {
        DecisionArgs {
            changed: false,
            ticked: false,
            send_view: false,
            first_view: false,
            flush_on_pause: false,
            checkpoints: true,
            live: true,
            realtime: true,
            tick: 1,
            hz: 60,
            snap_hz: 20,
            policy: Saving::Periodic { interval_ms: 250 },
            since_checkpoint: Duration::from_millis(0),
            pending_with_view: false,
            pending_ack: pending,
            captured_ack: captured,
        }
    }

    #[test]
    fn empty_loop_is_idle() {
        let d = decide(args(&[], &[]));
        assert_eq!(
            d,
            Decision {
                advance: false,
                show: false,
                save: false
            }
        );
    }

    #[test]
    fn backlog_255_does_not_force_save() {
        let d = decide(args(&[255], &[0]));
        assert!(!d.save);
        assert!(!d.advance);
        assert!(!d.show);
    }

    #[test]
    fn backlog_256_forces_save() {
        let d = decide(args(&[256], &[0]));
        assert!(d.save);
        assert!(!d.advance);
        assert!(!d.show);
    }

    #[test]
    fn flush_on_pause_forces_save() {
        let mut a = args(&[0], &[0]);
        a.flush_on_pause = true;
        let d = decide(a);
        assert!(d.save);
        assert!(!d.advance);
        assert!(!d.show);
    }

    #[test]
    fn strict_advance_shows_and_saves() {
        // Strict: advance || refresh_pending
        let mut a = args(&[0], &[0]);
        a.policy = Saving::Strict;
        a.ticked = true;
        a.tick = 1;
        let d = decide(a);
        assert!(d.advance);
        assert!(d.show);
        assert!(d.save);
        assert_eq!(
            d.save,
            a.policy.due(a.since_checkpoint, a.realtime, true, false, false)
        );
    }

    #[test]
    fn first_view_forces_save_without_show_when_idle() {
        let mut a = args(&[0], &[0]);
        a.first_view = true;
        let d = decide(a);
        assert!(d.save);
        assert!(!d.advance);
        assert!(!d.show);
    }

    #[test]
    fn first_view_with_tick_shows_on_snapshot_cadence() {
        let mut a = args(&[0], &[0]);
        a.first_view = true;
        a.ticked = true;
        a.tick = 1;
        let d = decide(a);
        assert!(d.advance);
        assert!(d.show);
        assert!(d.save);
    }

    #[test]
    fn low_rate_changed_forces_show() {
        let mut a = args(&[0], &[0]);
        a.changed = true;
        a.snap_hz = 9;
        let d = decide(a);
        assert!(d.advance);
        assert!(d.show);
    }

    #[test]
    fn non_realtime_advance_shows() {
        let mut a = args(&[0], &[0]);
        a.realtime = false;
        a.changed = true;
        a.snap_hz = 20;
        a.live = true;
        let d = decide(a);
        assert!(d.advance);
        assert!(d.show);
    }

    #[test]
    fn non_live_checkpoint_changed_forces_show() {
        let mut a = args(&[0], &[0]);
        a.changed = true;
        a.live = false;
        a.snap_hz = 20;
        a.realtime = true;
        let d = decide(a);
        assert!(d.advance);
        assert!(d.show);
    }

    #[test]
    fn periodic_elapsed_cadence_saves_on_advance() {
        // Periodic: (advance && elapsed >= interval)
        let mut a = args(&[0], &[0]);
        a.policy = Saving::Periodic { interval_ms: 250 };
        a.since_checkpoint = Duration::from_millis(250);
        a.ticked = true;
        let d = decide(a);
        assert!(d.advance);
        assert!(d.save);
        assert_eq!(
            d.save,
            a.policy.due(a.since_checkpoint, a.realtime, true, false, false)
        );
    }

    #[test]
    fn periodic_paused_changed_saves_without_elapsed() {
        // Periodic: (!active && changed)
        let mut a = args(&[0], &[0]);
        a.policy = Saving::Periodic { interval_ms: 60_000 };
        a.since_checkpoint = Duration::from_millis(0);
        a.realtime = false;
        a.changed = true;
        let d = decide(a);
        assert!(d.advance);
        assert!(d.save);
        assert_eq!(
            d.save,
            a.policy.due(a.since_checkpoint, false, true, true, false)
        );
    }

    #[test]
    fn on_turn_saves_on_changed() {
        // OnTurn: changed || refresh_pending
        let mut a = args(&[0], &[0]);
        a.policy = Saving::OnTurn;
        a.changed = true;
        let d = decide(a);
        assert!(d.advance);
        assert!(d.save);
        assert_eq!(
            d.save,
            a.policy.due(a.since_checkpoint, a.realtime, true, true, false)
        );
    }

    #[test]
    fn on_turn_saves_on_refresh_pending() {
        let mut a = args(&[0], &[0]);
        a.policy = Saving::OnTurn;
        a.pending_with_view = true;
        let d = decide(a);
        assert!(!d.advance);
        assert!(d.save);
        assert_eq!(
            d.save,
            a.policy.due(a.since_checkpoint, a.realtime, false, false, true)
        );
    }

    #[test]
    fn strict_saves_on_refresh_pending() {
        // Strict: advance || refresh_pending
        let mut a = args(&[0], &[0]);
        a.policy = Saving::Strict;
        a.pending_with_view = true;
        let d = decide(a);
        assert!(!d.advance);
        assert!(d.save);
        assert_eq!(
            d.save,
            a.policy.due(a.since_checkpoint, a.realtime, false, false, true)
        );
    }

    #[test]
    fn pending_with_view_forwarded_without_other_triggers() {
        // Worker passes `send_view && saves.pending()` into policy.due; Periodic
        // ignores refresh_pending, so idle pending alone does not save.
        let mut a = args(&[0], &[0]);
        a.policy = Saving::Periodic { interval_ms: 60_000 };
        a.since_checkpoint = Duration::from_millis(0);
        a.pending_with_view = true;
        let d = decide(a);
        assert_eq!(
            d.save,
            a.policy.due(a.since_checkpoint, a.realtime, false, false, true)
        );
        assert!(!d.save);
    }

    #[test]
    fn checkpoints_off_never_saves() {
        let mut a = args(&[400], &[0]);
        a.checkpoints = false;
        a.first_view = true;
        a.flush_on_pause = true;
        let d = decide(a);
        assert!(!d.save);
    }

    #[test]
    fn send_view_forces_show() {
        let mut a = args(&[0], &[0]);
        a.send_view = true;
        let d = decide(a);
        assert!(d.show);
        assert!(!d.advance);
    }
}

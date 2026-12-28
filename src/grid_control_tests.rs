use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};

fn signal(name: &str) -> Value {
    json!({"type":"signal","signal":name})
}

fn connect(room: &mut Room, seat: usize) -> mpsc::Receiver<Value> {
    let (tx, rx) = mpsc::channel(WRITER);
    room.attach(room.seats[seat].ticket, tx).unwrap();
    rx
}

fn seated() -> (Room, Vec<mpsc::Receiver<Value>>) {
    let mut room = Room::new(3);
    let receivers = (0..room.count())
        .map(|seat| connect(&mut room, seat))
        .collect();
    (room, receivers)
}

fn next_signal(rx: &mut mpsc::Receiver<Value>, name: &str) -> Value {
    while let Ok(frame) = rx.try_recv() {
        if frame["signal"] == name {
            return frame;
        }
    }
    panic!("missing {name}");
}

fn negotiating() -> (Room, Vec<mpsc::Receiver<Value>>) {
    let (mut room, mut receivers) = seated();
    for seat in 0..room.count() {
        room.receive(seat, signal("peer")).unwrap();
    }
    for rx in &mut receivers {
        let star = next_signal(rx, "star:7");
        assert_eq!(star["seat"], 0);
        assert_eq!(star["seq"], 1);
    }
    assert!(room.negotiating);
    (room, receivers)
}

fn edge(generation: u64, dest: usize, rtc: &str) -> Value {
    json!({"type":"signal","signal":format!("edge:{generation}:{dest}:{rtc}")})
}

fn take_edge(rx: &mut mpsc::Receiver<Value>) -> Option<Value> {
    let mut found = None;
    while let Ok(frame) = rx.try_recv() {
        if frame["signal"]
            .as_str()
            .is_some_and(|signal| signal.starts_with("edge:"))
        {
            found = Some(frame);
        }
    }
    found
}

fn direct() -> (Room, Vec<mpsc::Receiver<Value>>) {
    let (mut room, mut receivers) = negotiating();
    for seat in 0..room.count() {
        room.receive(seat, signal("linked:1")).unwrap();
    }
    for rx in &mut receivers {
        let direct = next_signal(rx, "direct");
        assert_eq!(direct["seat"], 0);
        assert_eq!(direct["seq"], 1);
    }
    assert!(room.direct);
    (room, receivers)
}

fn row(steer: i16) -> [i16; 12] {
    [steer, 0, 0, 0, 0, 800, 0, 0, 0, 0, 20, 0]
}

fn journal(kind: &str, generation: u64, end: u64, rows: &[[i16; 12]]) -> Value {
    let packed = STANDARD.encode(
        rows.iter()
            .flatten()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>(),
    );
    json!({"type":"signal","signal":format!("{kind}:{generation}:{packed}"),"tick":end})
}

#[test]
fn direct_uses_only_paced_checkpoints_from_the_elected_owner() {
    let (mut room, mut receivers) = direct();
    assert!(!room.can_advance());
    for _ in 0..ACK_EVERY {
        room.advance().unwrap();
    }
    assert_eq!(room.tick, 0);

    let rows = vec![row(-60); ACK_EVERY as usize];
    let batch = journal("batch", 1, ACK_EVERY, &rows);
    room.control.since = Some((Instant::now() + Duration::from_secs(60), 0));
    assert!(room.receive(0, batch.clone()).is_none());
    assert!(room.history.is_empty());

    room.control.since = Some((Instant::now() - Duration::from_secs(1), 0));
    assert!(room.receive(1, batch.clone()).is_none());
    room.receive(0, journal("batch", 0, ACK_EVERY, &rows))
        .unwrap();
    assert_eq!(room.tick, 0);

    let previous_cutoff = room.cutoff();
    room.receive(0, batch.clone()).unwrap();
    assert_eq!(room.tick, ACK_EVERY);
    assert!(room.cutoff() >= previous_cutoff);
    assert_eq!(room.history.len(), rows.len());
    assert_eq!(
        room.history.front(),
        Some(&(1, rows[0].map(i32::from).to_vec()))
    );
    assert!(room.receive(0, batch).is_none());
    assert_eq!(room.tick, ACK_EVERY);
    for rx in &mut receivers {
        assert!(rx.try_recv().is_err());
    }
}

#[test]
fn owner_loss_reconciles_matching_prefixes_and_moves_authority_to_next_seat() {
    let (mut room, mut receivers) = direct();
    let owner_conn = room.seats[0].writer.as_ref().unwrap().0;
    room.detach(0, owner_conn);
    for rx in &mut receivers[1..] {
        let freeze = next_signal(rx, "freeze");
        assert_eq!(freeze["tick"], 0);
        assert_eq!(freeze["seq"], 1);
    }
    assert!(!room.can_advance());
    room.advance().unwrap();
    assert_eq!(room.tick, 0);

    let rows = [row(10), row(20), row(30)];
    room.receive(1, journal("tail", 1, 3, &rows)).unwrap();
    assert_eq!(room.tick, 0);
    room.receive(2, journal("tail", 1, 1, &rows[..1])).unwrap();

    assert_eq!(room.tick, 3);
    assert_eq!(room.history.len(), 3);
    for (idx, (tick, recorded)) in room.history.iter().enumerate() {
        assert_eq!(*tick, idx as u64 + 1);
        assert_eq!(*recorded, rows[idx].map(i32::from));
    }

    let rx = &mut receivers[2];
    assert_eq!(next_signal(rx, "relay")["tick"], 3);
    for idx in 1..3 {
        let replay = rx.try_recv().unwrap();
        assert_eq!(replay["tick"], idx + 1);
        assert_eq!(replay["view"]["axes"], json!(rows[idx]));
    }
    let star = next_signal(rx, "star:6");
    assert_eq!(star["seq"], 2);
    assert_eq!(star["seat"], 1);
    assert_eq!(star["tick"], 3);

    room.receive(1, signal("linked:2")).unwrap();
    room.receive(2, signal("linked:1")).unwrap();
    assert!(!room.direct);
    room.receive(2, signal("linked:2")).unwrap();
    assert_eq!(next_signal(rx, "direct")["seat"], 1);
    assert!(room.direct);

    room.control.since = Some((Instant::now() - Duration::from_secs(1), 3));
    let checkpoint = vec![row(50); ACK_EVERY as usize];
    let batch = journal("batch", 2, 3 + ACK_EVERY, &checkpoint);
    room.receive(1, journal("batch", 1, 3 + ACK_EVERY, &checkpoint))
        .unwrap();
    assert!(room.receive(2, batch.clone()).is_none());
    assert_eq!(room.tick, 3);
    room.receive(1, batch).unwrap();
    assert_eq!(room.tick, 3 + ACK_EVERY);
}

#[test]
fn conflicting_recovery_tails_close_the_room_without_committing() {
    let (mut room, mut receivers) = direct();
    room.receive(2, signal("lost:1")).unwrap();
    room.receive(0, journal("tail", 1, 1, &[row(10)])).unwrap();
    assert!(room.receive(1, journal("tail", 1, 1, &[row(20)])).is_none());
    assert!(room.expired());
    assert!(room.history.is_empty());
    assert_eq!(next_signal(&mut receivers[2], "desync")["seq"], 1);
    assert!(room.receive(2, journal("tail", 1, 1, &[row(10)])).is_none());
}

#[test]
fn relay_choice_keeps_the_room_on_the_server_clock() {
    let (mut room, mut receivers) = seated();
    room.receive(0, signal("peer")).unwrap();
    room.receive(1, signal("ready")).unwrap();
    room.receive(2, signal("peer")).unwrap();
    assert!(!room.negotiating);
    assert!(!room.direct);
    room.advance().unwrap();
    assert_eq!(room.tick, 1);
    assert_eq!(receivers[2].try_recv().unwrap()["type"], "signal");
    assert_eq!(receivers[2].try_recv().unwrap()["type"], "state");

    let (mut room, mut receivers) = direct();
    room.receive(1, signal("relay")).unwrap();
    for seat in 0..room.count() {
        room.receive(seat, journal("tail", 1, 0, &[])).unwrap();
    }
    assert_eq!(next_signal(&mut receivers[0], "relay")["seq"], 1);
    assert!(!room.player_clock());
    room.elect(None);
    assert!(!room.negotiating);
    room.advance().unwrap();
    assert_eq!(room.tick, 1);
}

#[test]
fn stalled_peer_is_removed_after_recovery_deadline() {
    let (mut room, mut receivers) = direct();
    room.control.since = Some((Instant::now() - Duration::from_secs(3), 0));
    let rows = vec![row(80); ACK_EVERY as usize];
    for step in 1..=4 {
        let end = step * ACK_EVERY;
        room.receive(0, journal("batch", 1, end, &rows)).unwrap();
        for seat in [0, 1] {
            room.receive(seat, json!({"type":"signal","signal":"ack","tick":end}))
                .unwrap();
        }
    }

    assert!(room.control.recovering);
    assert_eq!(next_signal(&mut receivers[0], "freeze")["tick"], 120);
    for seat in [0, 1] {
        room.receive(seat, journal("tail", 1, 120, &[])).unwrap();
    }
    assert!(room.seats[2].connected());
    assert!(!room.can_advance());

    room.timeout_control();
    assert!(!room.seats[2].connected());
    assert!(!room.player_clock());
    assert_eq!(next_signal(&mut receivers[0], "relay")["tick"], 120);
    room.advance().unwrap();
    assert_eq!(room.tick, 121);
    assert_eq!(&room.history.back().unwrap().1[8..], &ABSENT);
}

#[test]
fn returning_owner_catches_up_without_joining_the_previous_barrier() {
    for after_election in [false, true] {
        let (mut room, _rx) = direct();
        let conn = room.seats[0].writer.as_ref().unwrap().0;
        room.detach(0, conn);
        if after_election {
            for i in 1..3 {
                room.receive(i, journal("tail", 1, 1, &[row(1)])).unwrap();
            }
            for i in 1..3 {
                room.receive(i, signal("linked:2")).unwrap();
            }
            assert!(room.direct);
        }
        let mut returned = connect(&mut room, 0);
        room.receive(0, signal("ready")).unwrap();
        assert!(room.control.recovering);
        let epoch = if after_election { 2 } else { 1 };
        for i in 1..3 {
            room.receive(i, journal("tail", epoch, epoch, &[row(2)]))
                .unwrap();
        }
        assert!(!room.player_clock() && !room.negotiating);
        room.advance().unwrap();
        let mut ticks = Vec::new();
        while let Ok(msg) = returned.try_recv() {
            if msg["type"] == "state" {
                ticks.push(msg["tick"].as_u64().unwrap());
            }
        }
        assert_eq!(ticks, (1..=epoch + 1).collect::<Vec<_>>());
    }
}

#[test]
fn lease_expiry_or_owner_yield_rotates_the_writer_and_fences_old_messages() {
    for expired in [true, false] {
        let (mut room, mut receivers) = direct();
        if expired {
            room.timeout_control();
        } else {
            room.receive(0, signal("yield:1")).unwrap();
        }
        assert!(room.control.recovering);
        assert!(!room.can_advance());
        for i in 1..3 {
            assert_eq!(next_signal(&mut receivers[i], "freeze")["seq"], 1);
            room.receive(i, journal("tail", 1, 2, &[row(1), row(2)]))
                .unwrap();
        }
        if expired {
            // The previous owner's socket is still open but the app never replies.
            room.timeout_control();
            assert!(!room.seats[0].connected());
        } else {
            room.receive(0, journal("tail", 1, 2, &[row(1), row(2)]))
                .unwrap();
            assert!(room.seats[0].connected());
        }
        let elected = next_signal(&mut receivers[1], if expired { "star:6" } else { "star:7" });
        assert_eq!(elected["seat"], 1);
        assert_eq!(elected["seq"], 2);
        for i in usize::from(expired)..3 {
            room.receive(i, signal("linked:2")).unwrap();
        }
        assert!(room.direct);
        room.receive(1, signal("lost:1")).unwrap();
        assert!(room.direct);
        assert_eq!(room.tick, 2);
    }
}

#[test]
fn a_return_grant_cannot_override_a_room_wide_relay_choice() {
    for initial in [false, true] {
        let (mut room, _rx) = if initial {
            let (mut room, receivers) = seated();
            for i in 0..3 {
                room.receive(i, signal(if i == 2 { "ready" } else { "peer" }))
                    .unwrap();
            }
            (room, receivers)
        } else {
            let (mut room, receivers) = direct();
            room.receive(2, signal("relay")).unwrap();
            for i in 0..3 {
                room.receive(i, journal("tail", 1, 0, &[])).unwrap();
            }
            (room, receivers)
        };
        let conn = room.seats[2].writer.as_ref().unwrap().0;
        room.detach(2, conn);
        let _returning = connect(&mut room, 2);
        room.receive(2, signal("peer")).unwrap();
        assert!(!room.negotiating);
        assert!(room.can_advance());
    }
}

#[test]
fn relink_waits_for_replay_and_keeps_migrated_owner() {
    for warm in [false, true] {
        let (mut room, mut receivers) = direct();
        let conn = room.seats[0].writer.as_ref().unwrap().0;
        room.detach(0, conn);
        for i in 1..3 {
            room.receive(i, journal("tail", 1, 0, &[])).unwrap();
        }
        for i in 1..3 {
            room.receive(i, signal("linked:2")).unwrap();
        }
        room.control.since = Some((Instant::now() - Duration::from_secs(2), 0));
        for end in [30, 60, 90] {
            room.receive(1, journal("batch", 2, end, &[row(1); 30]))
                .unwrap();
            for i in 1..3 {
                room.receive(i, json!({"type":"signal","signal":"ack","tick":end}))
                    .unwrap();
            }
        }
        let mut returned = connect(&mut room, 0);
        for i in 1..3 {
            room.receive(i, journal("tail", 2, 90, &[])).unwrap();
        }
        if warm {
            room.receive(0, json!({"type":"signal","signal":"resume-peer","tick":30}))
                .unwrap();
        } else {
            room.receive(0, signal("peer")).unwrap();
        }
        assert!(!room.negotiating);
        room.receive(0, json!({"type":"signal","signal":"ack","tick":60}))
            .unwrap();
        for rx in [&mut returned, &mut receivers[1]] {
            let star = next_signal(rx, "star:7");
            assert_eq!(star["seat"], 1);
            assert_eq!(star["seq"], 3);
        }
    }
}

#[test]
fn mesh_edges_reach_any_active_pair_and_stamp_the_authenticated_sender() {
    let (mut room, mut receivers) = negotiating();
    room.receive(1, edge(1, 2, "rtc:offer:peer")).unwrap();
    let forwarded = take_edge(&mut receivers[2]).expect("peer dest");
    assert_eq!(forwarded["signal"], "edge:1:1:rtc:offer:peer");
    assert!(take_edge(&mut receivers[0]).is_none());
    assert!(take_edge(&mut receivers[1]).is_none());

    room.receive(0, edge(1, 2, "rtc:candidate:owner")).unwrap();
    let owner = take_edge(&mut receivers[2]).expect("owner dest");
    assert_eq!(owner["signal"], "edge:1:0:rtc:candidate:owner");
    room.receive(2, edge(1, 1, "rtc:answer:peer")).unwrap();
    let answer = take_edge(&mut receivers[1]).expect("peer reply");
    assert_eq!(answer["signal"], "edge:1:2:rtc:answer:peer");
}

#[test]
fn inactive_destination_and_spoofed_edges_are_rejected() {
    let (mut room, mut receivers) = negotiating();
    assert!(room.receive(1, edge(1, 1, "rtc:offer:self")).is_none());
    assert!(room.receive(1, edge(1, 2, "offer:missing-rtc")).is_none());
    assert!(room.receive(1, edge(0, 2, "rtc:offer:stale")).is_some());
    assert!(take_edge(&mut receivers[2]).is_none());

    room.seats[2].ready = false;
    assert!(room.receive(1, edge(1, 2, "rtc:offer:inactive")).is_none());
    room.seats[2].ready = true;
    room.seats[2].writer = None;
    assert!(room.receive(1, edge(1, 2, "rtc:offer:outsider")).is_none());
    assert!(take_edge(&mut receivers[2]).is_none());
}

#[test]
fn withdrawal_stops_mesh_signaling_for_the_rest_of_the_race() {
    let (mut room, mut receivers) = negotiating();
    room.receive(1, edge(1, 2, "rtc:offer:before")).unwrap();
    assert_eq!(
        take_edge(&mut receivers[2]).unwrap()["signal"],
        "edge:1:1:rtc:offer:before"
    );

    room.receive(2, signal("relay")).unwrap();
    assert!(!room.negotiating);
    assert_eq!(next_signal(&mut receivers[0], "relay")["seq"], 1);
    room.receive(1, edge(1, 2, "rtc:offer:after")).unwrap();
    assert!(take_edge(&mut receivers[2]).is_none());
    room.elect(None);
    assert!(!room.negotiating);
}

#[test]
fn mesh_signaling_is_bounded_per_pair_and_per_sender() {
    let (mut room, _receivers) = negotiating();
    for _ in 0..64 {
        room.receive(1, edge(1, 2, "rtc:ice:pair")).unwrap();
    }
    assert!(room.receive(1, edge(1, 2, "rtc:ice:pair")).is_none());
    room.receive(1, edge(1, 0, "rtc:ice:other")).unwrap();

    let (mut room, _receivers) = negotiating();
    for dest in [0, 2] {
        for _ in 0..64 {
            room.receive(1, edge(1, dest, "rtc:ice:cap")).unwrap();
        }
    }
    assert_eq!(room.seats[1].signals, 128);
    assert!(room.receive(1, edge(1, 0, "rtc:ice:cap")).is_none());
}

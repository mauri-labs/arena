//! Private, unrated races. Arena orders steps only in relay mode.
//! Direct mode uses a single leased player writer with batched recovery.
#[path = "grid_control.rs"]
mod control;
#[path = "grid_tail.rs"]
mod tail;
use arena_wire::{Codec, PROTOBUF};
use axum::{
    Json, Router,
    extract::{
        Path, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, HeaderValue, StatusCode},
    routing::post,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::{MissedTickBehavior, interval, timeout};
use uuid::Uuid;

const MAX_ROOMS: usize = 16;
const MIN_SEATS: usize = 3;
const MAX_SEATS: usize = 8;
const LOBBY: Duration = Duration::from_secs(600);
const ACTIVE: Duration = Duration::from_secs(1800);
const AUTH: Duration = Duration::from_secs(5);
const MAX_PACKET: usize = 12256;
const WRITER: usize = 256;
const COMMANDS: usize = 256;
const HISTORY: usize = 108000;
const AHEAD: u64 = 90;
const ACK_EVERY: u64 = 30;
const RISK_MS: u64 = 10_000;
const RISK_BURST: u8 = 16;
const PREVIEW_BURST: u8 = 32;
const PREVIEW_RESERVE: usize = 16;
const SAFE_SEQ: u64 = 9_007_199_254_740_991;
const FRAME_HZ: u64 = 180;
const ABSENT: [i32; 4] = [0, 0, 0, 640];
const IDLE: [i32; 4] = [0, 0, 0, 0];

fn schema() -> Value {
    json!({
        "Input": {
            "steer": [1, "sint32"],
            "gas": [2, "sint32"],
            "brake": [3, "uint32"],
            "hand": [4, "uint32"]
        },
        "View": { "axes": [1, "sint32[]"] },
        "Result": {}
    })
}

fn pair_owner(i: usize, j: usize, tick: u64, count: usize) -> usize {
    let (a, b) = if i < j { (i, j) } else { (j, i) };
    (a + b + (tick / 120) as usize) % count
}

fn keys(obj: &serde_json::Map<String, Value>, required: &[&str], optional: &[&str]) -> bool {
    required.iter().all(|key| obj.contains_key(*key))
        && obj
            .keys()
            .all(|key| required.contains(&key.as_str()) || optional.contains(&key.as_str()))
}

fn optional_match_id(obj: &serde_json::Map<String, Value>) -> bool {
    match obj.get("matchId") {
        None => true,
        Some(Value::String(id)) => !id.is_empty(),
        Some(_) => false,
    }
}

fn int_range(value: Option<&Value>, min: i64, max: i64) -> bool {
    value
        .and_then(Value::as_i64)
        .is_some_and(|n| (min..=max).contains(&n))
}

fn input_axes(value: Option<&Value>) -> Option<[i32; 4]> {
    let obj = value?.as_object()?;
    if !keys(obj, &["steer", "gas", "brake", "hand"], &[])
        || !int_range(obj.get("steer"), -1000, 1000)
        || !int_range(obj.get("gas"), -1000, 1000)
        || !int_range(obj.get("brake"), 0, 1000)
        || !int_range(obj.get("hand"), 0, 1000)
    {
        return None;
    }
    Some([
        obj["steer"].as_i64()? as i32,
        obj["gas"].as_i64()? as i32,
        obj["brake"].as_i64()? as i32,
        obj["hand"].as_i64()? as i32,
    ])
}

fn parse_risk(signal: &str) -> Option<(usize, u64)> {
    let rest = signal.strip_prefix("risk:")?;
    let (seat, ms) = rest.split_once(':')?;
    if seat.is_empty() || ms.is_empty() || seat.as_bytes().contains(&b':') {
        return None;
    }
    let other = seat.parse().ok()?;
    let ms = ms.parse().ok()?;
    (ms <= RISK_MS).then_some((other, ms))
}

fn driving_axes(input: [i32; 4]) -> [i32; 3] {
    [input[0], input[1], input[2]]
}

fn validate_auth(value: &Value) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    keys(obj, &["type", "ticket", "protocol"], &[])
        && obj.get("type").and_then(Value::as_str) == Some("auth")
        && obj.get("protocol").and_then(Value::as_u64) == Some(1)
        && obj
            .get("ticket")
            .and_then(Value::as_str)
            .is_some_and(|ticket| {
                let n = ticket.chars().count();
                n > 0 && n <= 128
            })
}

fn validate(value: &Value, count: usize) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    match obj.get("type").and_then(Value::as_str) {
        Some("signal") => {
            let Some(signal) = obj.get("signal").and_then(Value::as_str) else {
                return false;
            };
            if !optional_match_id(obj) {
                return false;
            }
            match signal {
                x if x.starts_with("batch:") || x.starts_with("tail:") => {
                    keys(obj, &["type", "signal", "tick"], &["matchId"])
                        && x.len() <= 8000
                        && obj["tick"].as_u64().is_some()
                }
                x if x.starts_with("linked:")
                    || x.starts_with("yield:")
                    || x.starts_with("lost:") =>
                {
                    keys(obj, &["type", "signal"], &["matchId"]) && x.len() <= 32
                }
                "peer" | "relay" => keys(obj, &["type", "signal"], &["matchId"]),
                "resume" | "resume-peer" => {
                    keys(obj, &["type", "signal", "tick"], &["matchId"])
                        && obj["tick"].as_u64().is_some()
                }
                x if x.starts_with("edge:") => {
                    keys(obj, &["type", "signal"], &["matchId"]) && x.len() <= 12100
                }
                x if x.starts_with("digest:") => {
                    keys(obj, &["type", "signal", "tick"], &["matchId"])
                        && x[7..].parse::<i32>().is_ok()
                }
                "ready" => keys(obj, &["type", "signal"], &["matchId"]),
                "ack" => {
                    keys(obj, &["type", "signal", "tick"], &["matchId"])
                        && obj.get("tick").and_then(Value::as_u64).is_some()
                }
                other if parse_risk(other).is_some_and(|(seat, _)| seat < count) => {
                    keys(obj, &["type", "signal", "tick"], &["matchId"])
                        && obj.get("tick").and_then(Value::as_u64).is_some()
                }
                _ => false,
            }
        }
        Some("input") => {
            keys(obj, &["type", "seq", "payload"], &["matchId"])
                && obj
                    .get("seq")
                    .and_then(Value::as_u64)
                    .is_some_and(|n| n >= 1)
                && input_axes(obj.get("payload")).is_some()
                && optional_match_id(obj)
        }
        Some("leave") => keys(obj, &["type"], &["matchId"]) && optional_match_id(obj),
        _ => false,
    }
}

struct Seat {
    ticket: Uuid,
    claimed: bool,
    writer: Option<(u64, mpsc::Sender<Value>)>,
    ready: bool,
    latest: [i32; 4],
    pending: Option<[i32; 4]>,
    seq: u64,
    ack: u64,
    sent: u64,
    consent: bool,
    linked: bool,
    signals: u16,
    risks: u8,
    risk_window: Instant,
    preview: Option<(u64, [i32; 3])>,
    previews: u8,
    preview_window: Instant,
    preview_tick: Option<u64>,
}

impl Seat {
    fn new(ticket: Uuid) -> Self {
        Self {
            ticket,
            claimed: false,
            writer: None,
            ready: false,
            latest: IDLE,
            pending: None,
            seq: 0,
            ack: 0,
            sent: 0,
            consent: false,
            linked: false,
            signals: 0,
            risks: 0,
            risk_window: Instant::now(),
            preview: None,
            previews: 0,
            preview_window: Instant::now(),
            preview_tick: None,
        }
    }
    fn connected(&self) -> bool {
        self.writer.is_some()
    }
}

struct Room {
    seats: Vec<Seat>,
    deadline: Instant,
    started: Option<Instant>,
    tick: u64,
    history: VecDeque<(u64, Vec<i32>)>,
    next_conn: u64,
    control: control::Control,
    negotiating: bool,
    direct: bool,
    digests: VecDeque<(u64, i32)>,
}

impl Room {
    fn new(count: usize) -> Self {
        Self {
            seats: (0..count).map(|_| Seat::new(Uuid::new_v4())).collect(),
            deadline: Instant::now() + LOBBY,
            started: None,
            tick: 0,
            history: VecDeque::new(),
            next_conn: 1,
            control: control::Control::default(),
            negotiating: false,
            direct: false,
            digests: VecDeque::new(),
        }
    }
    fn count(&self) -> usize {
        self.seats.len()
    }
    fn tickets(&self) -> Vec<Uuid> {
        self.seats.iter().map(|s| s.ticket).collect()
    }
    fn expired(&self) -> bool {
        Instant::now() >= self.deadline
    }
    fn caught_up(&self, seat: usize) -> bool {
        let s = &self.seats[seat];
        s.connected() && s.sent == self.tick && self.tick.saturating_sub(s.ack) <= AHEAD
    }
    fn axes(&self) -> Vec<i32> {
        let mut axes = Vec::with_capacity(self.count() * 4);
        for seat in &self.seats {
            let sample = if seat.connected() && seat.ready {
                seat.latest
            } else {
                ABSENT
            };
            axes.extend_from_slice(&sample);
        }
        axes
    }
    fn emit_to(&self, seat: usize, frame: Value) -> Option<()> {
        self.seats[seat].writer.as_ref()?.1.try_send(frame).ok()
    }
    fn emit_all(&self, frame: Value) -> Option<()> {
        for seat in 0..self.count() {
            if self.seats[seat].connected() {
                self.emit_to(seat, frame.clone())?;
            }
        }
        Some(())
    }
    fn state_frame(&self, tick: u64, axes: &[i32]) -> Value {
        json!({"type":"state","seq":tick,"tick":tick,"view":{"axes":axes}})
    }
    fn flush(&mut self, seat: usize) -> Option<()> {
        if !self.seats[seat].connected() || !self.seats[seat].ready {
            return Some(());
        }
        let limit = self.seats[seat].ack.saturating_add(AHEAD).min(self.tick);
        while self.seats[seat].sent < limit {
            let next = self.seats[seat].sent + 1;
            let (_, axes) = self.history.get((next - 1) as usize)?;
            self.emit_to(seat, self.state_frame(next, axes))?;
            self.seats[seat].sent = next;
        }
        Some(())
    }
    fn apply_pending(&mut self, seat: usize) {
        if self.caught_up(seat) {
            if let Some(input) = self.seats[seat].pending.take() {
                self.seats[seat].latest = input;
            }
        }
    }
    fn queue_preview(&mut self, seat: usize, seq: u64, axes: [i32; 3]) {
        if self.started.is_none() || self.player_clock() || seq == 0 || seq > SAFE_SEQ {
            return;
        }
        self.seats[seat].preview = Some((seq, axes));
        self.emit_preview(seat, true);
    }
    fn flush_previews(&mut self) {
        for seat in 0..self.count() {
            self.emit_preview(seat, false);
        }
    }
    fn emit_preview(&mut self, seat: usize, immediate: bool) {
        if self.started.is_none() || self.player_clock() {
            self.seats[seat].preview = None;
            return;
        }
        let Some((seq, axes)) = self.seats[seat].preview else {
            return;
        };
        if immediate && self.seats[seat].preview_tick == Some(self.tick) {
            return;
        }
        let now = Instant::now();
        if now.duration_since(self.seats[seat].preview_window) >= Duration::from_secs(1) {
            self.seats[seat].previews = 0;
            self.seats[seat].preview_window = now;
        }
        if self.seats[seat].previews >= PREVIEW_BURST {
            self.seats[seat].preview = None;
            return;
        }
        let tick = self.tick + 1;
        let frame = json!({
            "type":"signal",
            "signal": format!("preview:{seq}:{}:{}:{}", axes[0], axes[1], axes[2]),
            "seat": seat,
            "tick": tick
        });
        for peer in 0..self.count() {
            if peer == seat || !self.seats[peer].ready || !self.caught_up(peer) {
                continue;
            }
            let Some((_, tx)) = self.seats[peer].writer.as_ref() else {
                continue;
            };
            if tx.capacity() <= PREVIEW_RESERVE {
                continue;
            }
            let _ = tx.try_send(frame.clone());
        }
        self.seats[seat].preview = None;
        self.seats[seat].previews = self.seats[seat].previews.saturating_add(1);
        self.seats[seat].preview_tick = Some(self.tick);
    }
    fn attach(&mut self, ticket: Uuid, tx: mpsc::Sender<Value>) -> Option<(usize, u64, u64, u64)> {
        if self.expired() {
            return None;
        }
        let seat = self.seats.iter().position(|s| s.ticket == ticket)?;
        if self.seats[seat].connected() {
            return None;
        }
        if self.started.is_some() {
            self.rejoining(seat);
            self.seats[seat].consent = false;
        }
        let conn = self.next_conn;
        self.next_conn = self.next_conn.saturating_add(1);
        self.seats[seat].writer = Some((conn, tx));
        self.seats[seat].seq = 0;
        self.seats[seat].ready = false;
        self.seats[seat].sent = 0;
        self.seats[seat].ack = 0;
        self.seats[seat].latest = if self.started.is_some() { ABSENT } else { IDLE };
        self.seats[seat].signals = 0;
        self.seats[seat].preview = None;
        self.seats[seat].preview_tick = None;
        let count = self.count() as u64;
        let frontier = self.tick;
        // The creator sees every invitation, but only this socket receives
        // its private return ticket. Preserve it through subsequent reconnects.
        let grant = if self.seats[seat].claimed {
            ticket
        } else {
            Uuid::new_v4()
        };
        if self
            .emit_to(
                seat,
                json!({"type":"signal","signal":format!("seat:{grant}"),"seat":seat,"tick":count,"seq":frontier}),
            )
            .is_none()
        {
            self.seats[seat].writer = None;
            return None;
        }
        self.seats[seat].ticket = grant;
        self.seats[seat].claimed = true;
        Some((seat, conn, count, frontier))
    }
    fn detach(&mut self, seat: usize, conn: u64) {
        if self
            .seats
            .get(seat)
            .and_then(|s| s.writer.as_ref())
            .map(|w| w.0)
            != Some(conn)
        {
            return;
        }
        self.seats[seat].writer = None;
        self.seats[seat].pending = None;
        self.seats[seat].preview = None;
        self.seats[seat].ready = false;
        self.seats[seat].consent = false;
        self.loss(seat);
    }
    fn can_advance(&self) -> bool {
        if self.player_clock() {
            return false;
        }
        self.seats
            .iter()
            .any(|s| s.connected() && s.ready && self.tick < s.ack.saturating_add(AHEAD))
    }
    fn advance(&mut self) -> Option<()> {
        if self.started.is_none() || self.expired() || !self.can_advance() {
            return Some(());
        }
        if self.tick >= HISTORY as u64 {
            return None;
        }
        self.flush_previews();
        self.tick += 1;
        for seat in 0..self.count() {
            self.apply_pending(seat);
        }
        let axes = self.axes();

        self.history.push_back((self.tick, axes));
        for seat in 0..self.count() {
            if self.flush(seat).is_none() {
                if let Some((id, _)) = self.seats[seat].writer.as_ref() {
                    self.detach(seat, *id)
                }
            }
        }
        Some(())
    }
    fn receive(&mut self, seat: usize, frame: Value) -> Option<()> {
        if self.expired() || !validate(&frame, self.count()) {
            return None;
        }
        match frame["type"].as_str()? {
            "leave" => None,
            "signal" if matches!(frame["signal"].as_str()?, "resume" | "resume-peer") => {
                self.started?;
                let tick = frame["tick"].as_u64()?;
                let s = &mut self.seats[seat];
                if s.ready
                    || tick > self.tick + AHEAD
                    || (tick > self.tick && !self.control.recovering)
                {
                    return None;
                }
                s.ready = true;
                s.sent = tick;
                s.ack = tick;
                s.consent = frame["signal"] == "resume-peer";
                self.resumed(seat)
            }
            "signal" if frame["signal"] == "ready" || frame["signal"] == "peer" => {
                if self.seats[seat].ready || !self.seats[seat].connected() {
                    return None;
                }
                self.seats[seat].ready = true;
                self.seats[seat].consent = frame["signal"] == "peer";
                if self.started.is_some() {
                    return self.resumed(seat);
                }
                if self.seats.iter().all(|s| s.ready && s.connected()) {
                    let now = Instant::now();
                    self.started = Some(now);
                    self.deadline = now + ACTIVE;
                    self.start_race();
                }
                Some(())
            }
            "signal"
                if matches!(
                    frame["signal"].as_str()?.split(':').next()?,
                    "edge" | "linked" | "lost" | "yield" | "batch" | "tail" | "relay"
                ) =>
            {
                self.control_frame(seat, &frame)
            }
            "signal" if frame["signal"].as_str()?.starts_with("digest:") => {
                let tick = frame["tick"].as_u64()?;
                let hash = frame["signal"].as_str()?[7..].parse::<i32>().ok()?;
                let bound = if self.player_clock() {
                    self.tick + AHEAD
                } else {
                    self.seats[seat].sent
                };
                if tick == 0 || tick % 30 != 0 || tick > bound {
                    return None;
                }
                if let Some((_, other)) = self.digests.iter().find(|(t, _)| *t == tick) {
                    if *other != hash {
                        self.deadline = Instant::now();
                        self.emit_all(json!({"type":"signal","signal":"desync","tick":tick}))?;
                    }
                } else if self.tick.saturating_sub(tick) <= 120 {
                    self.digests.push_back((tick, hash));
                    if self.digests.len() > 8 {
                        self.digests.pop_front();
                    }
                }
                Some(())
            }
            "signal" if frame["signal"] == "ack" => {
                self.started?;
                let tick = frame["tick"].as_u64()?;
                if tick == 0
                    || tick % ACK_EVERY != 0
                    || tick <= self.seats[seat].ack
                    || tick
                        > if self.player_clock() {
                            self.tick + AHEAD
                        } else {
                            self.seats[seat].sent.min(self.tick)
                        }
                {
                    return None;
                }
                self.seats[seat].ack = tick;
                if self.player_clock() {
                    return Some(());
                }
                self.flush(seat)?;
                self.apply_pending(seat);
                self.try_relink();
                Some(())
            }
            "signal" if frame["signal"].as_str()?.starts_with("risk:") => {
                self.started?;
                let tick = frame["tick"].as_u64()?;
                if self.player_clock() {
                    return Some(());
                }
                let (other, _) = parse_risk(frame["signal"].as_str()?)?;
                if other >= self.count()
                    || tick == 0
                    || tick % 6 != 0
                    || tick > self.tick
                    || tick + AHEAD < self.tick
                {
                    return None;
                }
                let assigned = (0..self.count()).any(|i| {
                    (i + 1..self.count()).any(|j| {
                        pair_owner(i, j, tick, self.count()) == seat && (other == i || other == j)
                    })
                });
                if !assigned {
                    return None;
                }
                let now = Instant::now();
                if now.duration_since(self.seats[seat].risk_window) >= Duration::from_secs(1) {
                    self.seats[seat].risks = 0;
                    self.seats[seat].risk_window = now;
                }
                if self.seats[seat].risks >= RISK_BURST {
                    return None;
                }
                self.seats[seat].risks += 1;
                self.emit_all(json!({
                    "type":"signal",
                    "signal": frame["signal"],
                    "seat": seat,
                    "tick": tick
                }))
            }
            "input" if self.seats[seat].ready => {
                let seq = frame["seq"].as_u64()?;
                if seq != self.seats[seat].seq + 1 {
                    return None;
                }
                self.seats[seat].seq = seq;
                if self.player_clock() {
                    return Some(());
                }
                let input = input_axes(frame.get("payload"))?;
                let prior = self.seats[seat].pending.unwrap_or(self.seats[seat].latest);
                if self.caught_up(seat) {
                    self.seats[seat].latest = input;
                    self.seats[seat].pending = None;
                } else {
                    self.seats[seat].pending = Some(input);
                }
                if driving_axes(prior) != driving_axes(input) {
                    self.queue_preview(seat, seq, driving_axes(input));
                }
                Some(())
            }
            _ => None,
        }
    }
}

// Reserve one disconnect notification before admitting a socket. Even if the
// writer is cancelled during the handshake or the command queue fills, the
// actor will release this connection and reject stale frames from it.
struct Connection {
    detach: Option<mpsc::OwnedPermit<Cmd>>,
    seat: usize,
    conn: u64,
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(permit) = self.detach.take() {
            permit.send(Cmd::Detach {
                seat: self.seat,
                conn: self.conn,
            });
        }
    }
}

enum Cmd {
    Attach {
        ticket: Uuid,
        tx: mpsc::Sender<Value>,
        detach: mpsc::OwnedPermit<Cmd>,
        reply: oneshot::Sender<Option<Connection>>,
    },
    Detach {
        seat: usize,
        conn: u64,
    },
    Frame {
        seat: usize,
        conn: u64,
        frame: Value,
    },
}

async fn run_room(mut room: Room, mut rx: mpsc::Receiver<Cmd>) {
    let mut ticks = interval(Duration::from_secs_f64(1.0 / 60.0));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticks.tick().await;
    loop {
        if room.expired() {
            break;
        }
        let deadline = tokio::time::Instant::from(room.cutoff());
        tokio::select! {
            cmd = rx.recv() => {
                let Some(cmd) = cmd else { break };
                match cmd {
                    Cmd::Attach { ticket, tx, detach, reply } => {
                        let attached = room.attach(ticket, tx).map(|(seat, conn, _, _)| Connection {detach:Some(detach),seat,conn});
                        let _ = reply.send(attached);
                    }
                    Cmd::Detach { seat, conn } => room.detach(seat, conn),
                    Cmd::Frame { seat, conn, frame } => {
                        if room.seats.get(seat).and_then(|s| s.writer.as_ref()).map(|w| w.0) != Some(conn)
                            || room.receive(seat, frame).is_none()
                        {
                            room.detach(seat, conn);
                        }
                    }
                }
            }
            _ = tokio::time::sleep_until(deadline) => {if room.expired(){break;} room.timeout_control();},
            _ = ticks.tick(), if room.started.is_some() && room.can_advance() => {
                if room.advance().is_none() {
                    break;
                }
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct Hub {
    origin: HeaderValue,
    release: String,
    rooms: Arc<Mutex<HashMap<Uuid, mpsc::Sender<Cmd>>>>,
    slots: Arc<Semaphore>,
}

impl Hub {
    fn allowed(&self, headers: &HeaderMap) -> bool {
        headers.get("origin") == Some(&self.origin)
    }
    fn room(&self, id: Uuid) -> Option<mpsc::Sender<Cmd>> {
        self.rooms.lock().unwrap().get(&id).cloned()
    }
    pub(crate) fn allocate(&self, count: usize) -> Result<(Uuid, Vec<Uuid>), StatusCode> {
        if !(MIN_SEATS..=MAX_SEATS).contains(&count) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let room = Room::new(count);
        let id = Uuid::new_v4();
        let tickets = room.tickets();
        let (tx, rx) = mpsc::channel(COMMANDS);
        {
            let mut rooms = self.rooms.lock().unwrap();
            if rooms.len() >= MAX_ROOMS {
                return Err(StatusCode::TOO_MANY_REQUESTS);
            }
            rooms.insert(id, tx);
        }
        let registry = Arc::downgrade(&self.rooms);
        tokio::spawn(async move {
            run_room(room, rx).await;
            if let Some(registry) = registry.upgrade() {
                registry.lock().unwrap().remove(&id);
            }
        });
        Ok((id, tickets))
    }
    pub(crate) fn into_router(self) -> Router {
        Router::new()
            .route("/grid/{release}/{room}", post(create).get(upgrade))
            .with_state(self)
    }
}

pub(crate) fn open(origin: &str, release: &str) -> anyhow::Result<Hub> {
    let uri: axum::http::Uri = origin.parse()?;
    anyhow::ensure!(
        matches!(uri.scheme_str(), Some("https" | "http"))
            && uri.authority().is_some()
            && !origin.contains('@')
            && uri.path() == "/"
            && uri.query().is_none()
            && !origin.ends_with('/'),
        "expected exact game origin"
    );
    anyhow::ensure!(
        !release.is_empty()
            && release.len() <= 96
            && release
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
        "invalid grid release"
    );
    Ok(Hub {
        origin: origin.parse()?,
        release: release.into(),
        rooms: Default::default(),
        slots: Arc::new(Semaphore::new(MAX_ROOMS * MAX_SEATS)),
    })
}

async fn serve(hub: Hub, id: Uuid, mut socket: WebSocket) -> Option<()> {
    let Message::Binary(bytes) = timeout(AUTH, socket.recv()).await.ok()??.ok()? else {
        return None;
    };
    let mut codec = Codec::default();
    if bytes.len() > MAX_PACKET {
        return None;
    }
    let auth = codec.decode_client(&bytes).ok()?;
    if !validate_auth(&auth) {
        return None;
    }
    let ticket = Uuid::parse_str(auth["ticket"].as_str()?).ok()?;
    let actor = hub.room(id)?;
    let (tx, mut rx) = mpsc::channel(WRITER);
    let (reply_tx, reply_rx) = oneshot::channel();
    let detach = actor.clone().try_reserve_owned().ok()?;
    actor
        .try_send(Cmd::Attach {
            detach,
            ticket,
            tx,
            reply: reply_tx,
        })
        .ok()?;
    let connection = reply_rx.await.ok()??;
    let (seat, conn) = (connection.seat, connection.conn);
    let schema = json!({
        "type":"schema",
        "matchId": id.to_string(),
        "release": hub.release,
        "wireSchema": schema()
    });
    socket
        .send(Message::Binary(codec.encode(&schema).ok()?.into()))
        .await
        .ok()?;
    let match_id = id.to_string();
    let mut rate_start = Instant::now();
    let mut frames = 0u64;
    loop {
        tokio::select! {
            outbound = rx.recv() => {
                let packet = codec.encode(&outbound?).ok()?;
                socket.send(Message::Binary(packet.into())).await.ok()?;
            }
            msg = socket.recv() => {
                if rate_start.elapsed() >= Duration::from_secs(1) {
                    frames = 0;
                    rate_start = Instant::now();
                }
                frames += 1;
                if frames > FRAME_HZ {
                    return None;
                }
                match msg?.ok()? {
                    Message::Binary(data) => {
                        if data.len() > MAX_PACKET {
                            return None;
                        }
                        let mut frame = codec.decode_client(&data).ok()?;
                        if frame.get("matchId").is_some_and(|m| *m != match_id) {
                            return None;
                        }
                        if let Some(obj) = frame.as_object_mut() {
                            obj.remove("matchId");
                        }
                        actor
                            .send(Cmd::Frame { seat, conn, frame })
                            .await
                            .ok()?;
                    }
                    Message::Ping(_) | Message::Pong(_) => {}
                    _ => return None,
                }
            }
        }
    }
}

async fn create(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Path((release, count)): Path<(String, usize)>,
) -> Result<impl axum::response::IntoResponse, StatusCode> {
    if !hub.allowed(&headers) || release != hub.release {
        return Err(StatusCode::FORBIDDEN);
    }
    if !(MIN_SEATS..=MAX_SEATS).contains(&count) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let (id, tickets) = hub.allocate(count)?;
    let result = json!({"room": id, "tickets": tickets});
    let origin = hub.origin.clone();
    Ok((
        [
            (axum::http::header::ACCESS_CONTROL_ALLOW_ORIGIN, origin),
            (
                axum::http::header::CACHE_CONTROL,
                HeaderValue::from_static("no-store"),
            ),
        ],
        Json(result),
    ))
}

async fn upgrade(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Path((release, id)): Path<(String, String)>,
    ws: WebSocketUpgrade,
) -> Result<impl axum::response::IntoResponse, StatusCode> {
    if !hub.allowed(&headers)
        || release != hub.release
        || headers
            .get("sec-websocket-protocol")
            .and_then(|x| x.to_str().ok())
            != Some(PROTOBUF)
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let id = Uuid::parse_str(&id).map_err(|_| StatusCode::NOT_FOUND)?;
    hub.room(id).ok_or(StatusCode::NOT_FOUND)?;
    let permit = hub
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    Ok(ws
        .protocols([PROTOBUF])
        .max_message_size(MAX_PACKET)
        .max_frame_size(MAX_PACKET)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            serve(hub, id, socket).await;
        }))
}

#[cfg(test)]
pub fn router(origin: &str, release: &str) -> anyhow::Result<Router> {
    Ok(open(origin, release)?.into_router())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exact_u64(text: &str) -> Option<u64> {
        let n = text.parse().ok()?;
        (n.to_string() == text).then_some(n)
    }

    fn exact_i32(text: &str) -> Option<i32> {
        let n = text.parse().ok()?;
        (n.to_string() == text).then_some(n)
    }

    fn parse_preview(signal: &str) -> Option<(u64, i32, i32, i32)> {
        let rest = signal.strip_prefix("preview:")?;
        let mut parts = rest.split(':');
        let seq = exact_u64(parts.next()?)?;
        let steer = exact_i32(parts.next()?)?;
        let gas = exact_i32(parts.next()?)?;
        let brake = exact_i32(parts.next()?)?;
        if parts.next().is_some()
            || seq == 0
            || seq > SAFE_SEQ
            || !(-1000..=1000).contains(&steer)
            || !(-1000..=1000).contains(&gas)
            || !(0..=1000).contains(&brake)
        {
            return None;
        }
        Some((seq, steer, gas, brake))
    }

    fn bound_schema() {
        arena_wire::validate(&schema()).unwrap();
        let hello = json!({
            "type":"schema",
            "matchId":"m",
            "release":"r",
            "wireSchema": schema()
        });
        let mut server = Codec::default();
        let mut client = Codec::default();
        let bytes = server.encode(&hello).unwrap();
        assert_eq!(client.decode(&bytes).unwrap(), hello);
    }

    fn seated(count: usize) -> (Room, Vec<mpsc::Receiver<Value>>) {
        let mut room = Room::new(count);
        let mut rxs = Vec::new();
        for seat in 0..count {
            let (tx, rx) = mpsc::channel(WRITER);
            let ticket = room.seats[seat].ticket;
            room.attach(ticket, tx).unwrap();
            rxs.push(rx);
        }
        (room, rxs)
    }

    fn ready_all(room: &mut Room) {
        for seat in 0..room.count() {
            room.receive(seat, json!({"type":"signal","signal":"ready"}))
                .unwrap();
        }
        assert!(room.started.is_some());
    }

    fn drain(rx: &mut mpsc::Receiver<Value>) -> Vec<Value> {
        let mut out = Vec::new();
        while let Ok(frame) = rx.try_recv() {
            out.push(frame);
        }
        out
    }

    fn input(seq: u64, steer: i32) -> Value {
        json!({"type":"input","seq":seq,"payload":{"steer":steer,"gas":0,"brake":0,"hand":0}})
    }

    fn drive(seq: u64, steer: i32, gas: i32, brake: i32, hand: i32) -> Value {
        json!({"type":"input","seq":seq,"payload":{"steer":steer,"gas":gas,"brake":brake,"hand":hand}})
    }

    fn previews(frames: &[Value]) -> Vec<Value> {
        frames
            .iter()
            .filter(|frame| {
                frame["signal"]
                    .as_str()
                    .is_some_and(|signal| signal.starts_with("preview:"))
            })
            .cloned()
            .collect()
    }

    #[test]
    fn router_rejects_inexact_origin_and_release() {
        assert!(router("http://127.0.0.1:4178", "local-test").is_ok());
        assert!(router("http://127.0.0.1:4178/", "local-test").is_err());
        assert!(router("ftp://127.0.0.1:4178", "local-test").is_err());
        assert!(router("http://user@127.0.0.1:4178", "local-test").is_err());
        assert!(router("http://127.0.0.1:4178?x=1", "local-test").is_err());
        assert!(router("http://127.0.0.1:4178", "").is_err());
        assert!(router("http://127.0.0.1:4178", "bad release").is_err());
        bound_schema();
    }

    #[test]
    fn saturated_queue_keeps_the_disconnect_notification() {
        let (tx, mut rx) = mpsc::channel(2);
        let guard = Connection {
            detach: Some(tx.clone().try_reserve_owned().unwrap()),
            seat: 3,
            conn: 17,
        };
        assert!(tx.try_send(Cmd::Detach { seat: 0, conn: 1 }).is_ok());
        assert_eq!(tx.capacity(), 0);
        drop(guard);
        assert!(rx.try_recv().is_ok());
        assert!(matches!(
            rx.try_recv(),
            Ok(Cmd::Detach { seat: 3, conn: 17 })
        ));
    }

    #[test]
    fn divergence_ends_the_room_even_with_a_full_writer() {
        let (mut room, mut rxs) = seated(3);
        ready_all(&mut room);
        for _ in 0..30 {
            room.advance().unwrap();
        }
        let frame = |hash| json!({"type":"signal","signal":format!("digest:{hash}"),"tick":30});
        room.receive(0, frame(5)).unwrap();
        rxs[0].close();
        let _ = room.receive(1, frame(6));
        assert!(room.expired());
    }

    #[test]
    fn invitation_is_consumed_and_grant_is_private() {
        let mut room = Room::new(3);
        let invite = room.tickets()[1];
        let (tx, mut rx) = mpsc::channel(4);
        let (_, conn, _, _) = room.attach(invite, tx).unwrap();
        let grant = room.seats[1].ticket;
        assert_ne!(invite, grant);
        assert_eq!(rx.try_recv().unwrap()["signal"], format!("seat:{grant}"));
        room.detach(1, conn);
        let (tx, _rx) = mpsc::channel(4);
        assert!(room.attach(invite, tx.clone()).is_none());
        assert!(room.attach(grant, tx).is_some());
        assert_eq!(room.seats[1].ticket, grant);
    }

    #[test]
    fn tickets_are_random_and_count_is_bounded() {
        let a = Room::new(3);
        let b = Room::new(3);
        assert_eq!(a.tickets().len(), 3);
        assert_ne!(a.tickets(), b.tickets());
        let unique: std::collections::HashSet<_> = a.tickets().into_iter().collect();
        assert_eq!(unique.len(), 3);
        assert!(!(MIN_SEATS..=MAX_SEATS).contains(&2));
        assert!(!(MIN_SEATS..=MAX_SEATS).contains(&9));
    }

    #[test]
    fn all_ready_starts_and_publishes_flat_axes() {
        let (mut room, mut rxs) = seated(3);
        assert!(room.advance().is_some());
        assert_eq!(room.tick, 0);
        ready_all(&mut room);
        room.receive(0, input(1, 12)).unwrap();
        room.advance().unwrap();
        assert_eq!(room.tick, 1);
        let frames = drain(&mut rxs[1]);
        assert_eq!(
            frames[0]["signal"],
            format!("seat:{}", room.seats[1].ticket)
        );
        assert_eq!(frames[0]["seat"], 1);
        assert_eq!(frames[0]["tick"], 3);
        let state = frames.iter().find(|f| f["type"] == "state").unwrap();
        assert_eq!(state["tick"], 1);
        assert_eq!(state["seq"], 1);
        assert_eq!(
            state["view"]["axes"],
            json!([12, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        );
    }

    #[test]
    fn absent_seat_uses_coast_axes_and_ticket_can_return() {
        let (mut room, mut rxs) = seated(4);
        ready_all(&mut room);
        let ticket = room.seats[2].ticket;
        let conn = room.seats[2].writer.as_ref().unwrap().0;
        room.detach(2, conn);
        room.advance().unwrap();
        let axes = room.history.back().unwrap().1.clone();
        assert_eq!(&axes[8..12], &ABSENT);
        let (tx, mut rx) = mpsc::channel(WRITER);
        assert!(room.attach(ticket, tx).is_some());
        room.receive(2, json!({"type":"signal","signal":"ready"}))
            .unwrap();
        let replay = drain(&mut rx);
        assert_eq!(replay[0]["signal"], format!("seat:{ticket}"));
        assert_eq!(replay[0]["seq"], 1);
        assert!(
            replay
                .iter()
                .any(|f| f["type"] == "state" && f["tick"] == 1)
        );
        let (dup, _rx) = mpsc::channel(WRITER);
        assert!(room.attach(ticket, dup).is_none());
        let _ = drain(&mut rxs[0]);
    }

    #[test]
    fn ack_window_and_latest_input_wait_until_caught_up() {
        let (mut room, _rxs) = seated(3);
        ready_all(&mut room);
        for _ in 0..30 {
            room.advance().unwrap();
        }
        for seat in 0..3 {
            room.receive(seat, json!({"type":"signal","signal":"ack","tick":30}))
                .unwrap();
        }
        assert_eq!(room.seats[0].ack, 30);
        assert!(
            room.receive(0, json!({"type":"signal","signal":"ack","tick":31}))
                .is_none()
        );
        for _ in 0..90 {
            room.advance().unwrap();
        }
        assert_eq!(room.tick, 120);
        assert!(!room.can_advance());
        room.advance().unwrap();
        assert_eq!(room.tick, 120);

        let (mut room, _rxs) = seated(3);
        ready_all(&mut room);
        room.advance().unwrap();
        let ticket = room.seats[1].ticket;
        let conn = room.seats[1].writer.as_ref().unwrap().0;
        room.detach(1, conn);
        for _ in 0..5 {
            room.advance().unwrap();
        }
        let (tx, _rx) = mpsc::channel(WRITER);
        room.attach(ticket, tx).unwrap();
        room.receive(1, json!({"type":"signal","signal":"ready"}))
            .unwrap();
        room.seats[1].sent = room.seats[1].ack;
        room.receive(1, input(1, 9)).unwrap();
        assert_eq!(room.seats[1].pending, Some([9, 0, 0, 0]));
        assert_eq!(room.seats[1].latest, ABSENT);
        room.flush(1).unwrap();
        room.apply_pending(1);
        assert_eq!(room.seats[1].latest, [9, 0, 0, 0]);
    }

    #[test]
    fn risk_is_advisory_assigned_and_rate_bounded() {
        assert_eq!(pair_owner(1, 2, 0, 3), 0);
        assert_eq!(pair_owner(0, 1, 0, 3), 1);
        assert_eq!(pair_owner(1, 2, 120, 3), 1);
        let (mut room, mut rxs) = seated(3);
        ready_all(&mut room);
        for _ in 0..6 {
            room.advance().unwrap();
        }
        let before = room.axes();
        room.receive(0, json!({"type":"signal","signal":"risk:1:40","tick":6}))
            .unwrap();
        assert_eq!(room.axes(), before);
        let forwarded = drain(&mut rxs[2]);
        let risk = forwarded
            .iter()
            .find(|f| f["signal"] == "risk:1:40")
            .unwrap();
        assert_eq!(risk["seat"], 0);
        assert_eq!(risk["tick"], 6);
        assert!(
            room.receive(1, json!({"type":"signal","signal":"risk:2:40","tick":6}))
                .is_none()
        );
        assert!(
            room.receive(0, json!({"type":"signal","signal":"risk:1:40","tick":5}))
                .is_none()
        );
        for n in 0..RISK_BURST {
            let _ = n;
            let _ = room.receive(0, json!({"type":"signal","signal":"risk:2:10","tick":6}));
        }
        assert!(
            room.receive(0, json!({"type":"signal","signal":"risk:2:10","tick":6}))
                .is_none()
        );
        assert!(validate_auth(
            &json!({"type":"auth","ticket":"t","protocol":1})
        ));
        assert!(!validate(
            &json!({"type":"state","seq":1,"tick":1,"view":{"axes":[]}}),
            3
        ));
    }

    #[test]
    fn input_sequence_and_expiry_are_enforced() {
        let (mut room, _rxs) = seated(3);
        ready_all(&mut room);
        room.advance().unwrap();
        room.receive(0, input(1, 1)).unwrap();
        assert!(room.receive(0, input(1, 2)).is_none());
        assert!(room.receive(0, input(3, 2)).is_none());
        room.deadline = Instant::now() - Duration::from_millis(1);
        assert!(room.expired());
        assert!(room.receive(0, input(2, 2)).is_none());
        let (tx, _rx) = mpsc::channel(WRITER);
        assert!(room.attach(room.seats[0].ticket, tx).is_none());
    }

    #[test]
    fn preview_hints_are_decimal_exact_and_client_signals_stay_invalid() {
        assert_eq!(parse_preview("preview:1:12:-4:80"), Some((1, 12, -4, 80)));
        assert_eq!(parse_preview("preview:1:+12:0:0"), None);
        assert_eq!(parse_preview("preview:01:12:0:0"), None);
        assert_eq!(parse_preview("preview:1:12:0:0:0"), None);
        assert_eq!(parse_preview("preview:1:1001:0:0"), None);
        assert_eq!(parse_preview("preview:1:0:0:1001"), None);
        assert_eq!(parse_preview("preview:0:0:0:0"), None);
        assert!(!validate(
            &json!({"type":"signal","signal":"preview:1:12:0:0","tick":1}),
            3
        ));
        assert!(!validate(
            &json!({"type":"signal","signal":"preview:1:12:0:0","tick":1,"seat":0}),
            3
        ));
        let (mut room, mut rxs) = seated(3);
        ready_all(&mut room);
        for rx in &mut rxs {
            let _ = drain(rx);
        }
        assert!(room
            .receive(
                0,
                json!({"type":"signal","signal":"preview:1:12:0:0","tick":1})
            )
            .is_none());
        assert!(room.seats[0].connected());
        assert!(previews(&drain(&mut rxs[1])).is_empty());
    }

    #[test]
    fn accepted_server_clock_axes_forward_preview_before_ordered_state() {
        let (mut room, mut rxs) = seated(3);
        ready_all(&mut room);
        for rx in &mut rxs {
            let _ = drain(rx);
        }
        let before = room.axes();
        room.receive(0, drive(1, 12, -3, 40, 0)).unwrap();
        assert_eq!(room.seats[0].latest, [12, -3, 40, 0]);
        assert_eq!(room.tick, 0);
        assert_ne!(room.axes(), before);
        let origin = drain(&mut rxs[0]);
        assert!(previews(&origin).is_empty());
        let hint = previews(&drain(&mut rxs[1])).pop().unwrap();
        assert_eq!(hint["type"], "signal");
        assert_eq!(hint["signal"], "preview:1:12:-3:40");
        assert_eq!(hint["seat"], 0);
        assert_eq!(hint["tick"], 1);
        assert_eq!(
            parse_preview(hint["signal"].as_str().unwrap()),
            Some((1, 12, -3, 40))
        );
        let peer = previews(&drain(&mut rxs[2]));
        assert_eq!(peer.len(), 1);
        room.receive(0, drive(2, 12, -3, 40, 90)).unwrap();
        assert!(previews(&drain(&mut rxs[1])).is_empty());
        room.receive(0, drive(3, 18, -3, 40, 90)).unwrap();
        assert!(previews(&drain(&mut rxs[1])).is_empty());
        assert_eq!(room.seats[0].preview, Some((3, [18, -3, 40])));
        room.advance().unwrap();
        let frames = drain(&mut rxs[1]);
        assert_eq!(frames[0]["signal"], "preview:3:18:-3:40");
        assert_eq!(frames[0]["tick"], 1);
        assert_eq!(frames[1]["type"], "state");
        assert_eq!(frames[1]["tick"], 1);
        assert_eq!(
            frames[1]["view"]["axes"],
            json!([18, -3, 40, 90, 0, 0, 0, 0, 0, 0, 0, 0])
        );
        let hello = json!({
            "type":"schema",
            "matchId":"m",
            "release":"r",
            "wireSchema": schema()
        });
        let mut server = Codec::default();
        let mut client = Codec::default();
        client.decode(&server.encode(&hello).unwrap()).unwrap();
        let decoded = client.decode(&server.encode(&hint).unwrap()).unwrap();
        assert_eq!(decoded["matchId"], "m");
        assert_eq!(decoded["signal"], "preview:1:12:-3:40");
        assert_eq!(decoded["seat"], 0);
        assert_eq!(decoded["tick"], 1);
    }

    #[test]
    fn preview_skips_slow_uncatched_and_player_clock_peers_without_blocking_acks() {
        let mut room = Room::new(3);
        let mut rxs = Vec::new();
        for seat in 0..2 {
            let (tx, rx) = mpsc::channel(WRITER);
            room.attach(room.seats[seat].ticket, tx).unwrap();
            rxs.push(rx);
        }
        let (tx, mut slow) = mpsc::channel(PREVIEW_RESERVE + 5);
        room.attach(room.seats[2].ticket, tx).unwrap();
        ready_all(&mut room);
        for rx in &mut rxs {
            let _ = drain(rx);
        }
        let _ = drain(&mut slow);
        for _ in 0..5 {
            room.advance().unwrap();
        }
        assert!(room.seats[2].connected());
        assert_eq!(
            room.seats[2].writer.as_ref().unwrap().1.capacity(),
            PREVIEW_RESERVE
        );
        for rx in &mut rxs {
            let _ = drain(rx);
        }
        let before = room.axes();
        room.receive(0, input(1, 7)).unwrap();
        assert_eq!(room.axes()[0], 7);
        assert_ne!(room.axes(), before);
        assert_eq!(
            previews(&drain(&mut rxs[1]))[0]["signal"],
            "preview:1:7:0:0"
        );
        assert!(previews(&drain(&mut slow)).is_empty());
        assert!(room.seats[2].connected());
        let _ = drain(&mut slow);
        room.advance().unwrap();
        let _ = drain(&mut slow);
        for rx in &mut rxs {
            let _ = drain(rx);
        }
        room.seats[1].sent = room.tick.saturating_sub(1);
        assert!(room.seats[1].sent < room.tick);
        room.receive(0, input(2, 9)).unwrap();
        assert!(previews(&drain(&mut rxs[1])).is_empty());
        room.seats[1].sent = room.tick;
        room.advance().unwrap();
        let _ = drain(&mut slow);
        for rx in &mut rxs {
            let _ = drain(rx);
        }
        room.direct = true;
        assert!(room.player_clock());
        room.receive(0, input(3, 11)).unwrap();
        assert_eq!(room.seats[0].seq, 3);
        assert_eq!(room.seats[0].latest, [9, 0, 0, 0]);
        assert!(previews(&drain(&mut rxs[1])).is_empty());
        room.direct = false;
        for _ in 0..23 {
            room.advance().unwrap();
            let _ = drain(&mut slow);
            for rx in &mut rxs {
                let _ = drain(rx);
            }
        }
        for seat in 0..2 {
            room.receive(seat, json!({"type":"signal","signal":"ack","tick":30}))
                .unwrap();
        }
        room.receive(2, json!({"type":"signal","signal":"ack","tick":30}))
            .unwrap();
        assert_eq!(room.seats[0].ack, 30);
        assert!(room.seats[2].connected());
        room.advance().unwrap();
        let frames = drain(&mut rxs[1]);
        assert!(frames
            .iter()
            .any(|frame| frame["type"] == "state" && frame["tick"] == 31));
        assert!(room.can_advance());
        room.seats[0].previews = PREVIEW_BURST;
        room.seats[0].preview_window = Instant::now();
        room.receive(0, input(4, 15)).unwrap();
        assert!(previews(&drain(&mut rxs[1])).is_empty());
        assert_eq!(room.seats[0].latest, [15, 0, 0, 0]);
        assert!(room.seats[0].preview.is_none());
        room.seats[0].preview_window = Instant::now() - Duration::from_secs(2);
        room.advance().unwrap();
        let _ = drain(&mut slow);
        let _ = drain(&mut rxs[0]);
        assert!(previews(&drain(&mut rxs[1])).is_empty());
        assert!(room.seats[0].preview.is_none());
    }
}

#[cfg(test)]
#[path = "grid_control_tests.rs"]
mod control_tests;

//! Opt-in private, unrated lockstep rooms. The service binds a socket to a
//! single seat and fences the sequencer. It never accepts an official result.
mod wire;
mod pace;
use arena_wire::{Codec, PROTOBUF};
use axum::{
    Json, Router,
    extract::{
        Path, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, HeaderValue, StatusCode},
    routing::{get, post},
};
use multiplayer_server::authority::Authority;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{timeout, timeout_at};
use uuid::Uuid;
const MAX_ROOMS: usize = 128;
const LOBBY: Duration = Duration::from_secs(600);
const ACTIVE: Duration = Duration::from_secs(1800);
const STALL: Duration = Duration::from_secs(8);
const MAX_PACKET: usize = 1024;
const MAX_SIGNAL_PACKET: usize = 12_256;
// The backup connection has a longer deadline so only the owner expires.
const OWNER_LEASE: Duration = Duration::from_secs(4);

struct Room {
    expiry: Option<tokio::task::AbortHandle>,
    tickets: [Option<Uuid>; 2],
    writers: [Option<mpsc::Sender<Vec<u8>>>; 2],
    ready: [bool; 2],
    direct: [bool; 2],
    cost: [Option<u64>; 2],
    signals: [u8; 2],
    departed: Option<usize>,
    finished: [bool; 2],
    inputs: [VecDeque<Value>; 2],
    sequences: [u64; 2],
    authority: Authority<(), ()>,
    deadline: Instant,
    started: Option<Instant>,
    last_tick: Option<Instant>,
    last_transfer: Option<Instant>,
    last_pair: Option<Value>,
    codec: Codec,
    release: String,
    linked: [bool; 2],
    delegated: bool,
    awaiting_resume: bool,
    replay_until: Option<u64>,
    // Peer tick frontier minus internal relay publications. A checkpoint
    // costs O(1), including after a long direct epoch.
    offset: u64,
    pace: pace::PaceFence,
    handoff: Option<(u64, u64)>,
}
impl Drop for Room {
    fn drop(&mut self) {
        if let Some(timer) = self.expiry.take() {
            timer.abort();
        }
    }
}
impl Room {
    fn new(release: String) -> Self {
        Self {
            expiry: None,
            tickets: [Some(Uuid::new_v4()), Some(Uuid::new_v4())],
            writers: [None, None],
            ready: [false; 2],
            direct: [false; 2],
            cost: [None; 2],
            signals: [0; 2],
            departed: None,
            finished: [false; 2],
            inputs: std::array::from_fn(|_| {
                VecDeque::from([json!({"steer":0,"gas":0,"brake":0,"hand":0})])
            }),
            sequences: [0; 2],
            authority: Authority::new(Uuid::new_v4().as_u128() as u64, 0, (), 1),
            deadline: Instant::now() + LOBBY,
            started: None,
            last_tick: None,
            last_transfer: None,
            last_pair: None,
            codec: Codec::default(),
            release,
            linked: [false; 2],
            delegated: false,
            awaiting_resume: false,
            replay_until: None,
            offset: 0,
            pace: pace::PaceFence::default(),
            handoff: None,
        }
    }
    fn absolute(&self) -> u64 {
        self.authority.snapshot().tick + self.offset
    }
    fn elect(&self) -> u64 {
        match (self.cost[0], self.cost[1]) {
            (Some(seat0), Some(seat1))
                if seat1 < seat0
                    && seat0 - seat1 > 3
                    && (seat0 - seat1) * 100 > seat0 * 15 =>
            {
                1
            }
            _ => 0,
        }
    }
    fn reset_inputs(&mut self) {
        self.sequences = [0; 2];
        self.inputs = std::array::from_fn(|_| {
            VecDeque::from([json!({"steer":0,"gas":0,"brake":0,"hand":0})])
        });
    }
    fn emit_to(&mut self, seat: usize, frame: Value) -> Option<()> {
        let packet = self.codec.encode(&frame).ok()?;
        self.writers[seat].as_ref()?.try_send(packet).ok()?;
        Some(())
    }
    fn emit(&mut self, frame: Value) -> Option<()> {
        let packet = self.codec.encode(&frame).ok()?;
        for tx in self.writers.iter().flatten() {
            tx.try_send(packet.clone()).ok()?;
        }
        Some(())
    }
    fn assign(&mut self) -> Option<()> {
        self.last_pair = None;
        let snap = self.authority.snapshot();
        self.emit(json!({"type":"signal","signal":"host","seat":snap.owner.worker,"seq":snap.owner.generation,"tick":self.absolute()}))
    }
    fn transfer(&mut self) -> Option<()> {
        let snap = self.authority.snapshot();
        let (owner, tick) = (snap.owner, snap.tick);
        let next = 1 - owner.worker;
        let offer = self.authority.prepare(owner, next, tick, tick + 1).ok()?;
        self.authority.commit(offer, next, tick, tick, 0).ok()?;
        self.assign()
    }
    fn disconnect(&mut self, seat: usize) -> Option<()> {
        self.started?;
        let now = Instant::now();
        if self.departed.is_some()
            || self.finished[1 - seat]
            || now >= self.deadline
            || self.last_tick?.elapsed() >= STALL
        {
            return None;
        }
        self.writers[seat] = None;
        self.writers[1 - seat].as_ref()?;
        if self.delegated
            || self.awaiting_resume
            || self.replay_until.is_some_and(|end| self.absolute() < end)
        {
            self.emit_to(
                1 - seat,
                json!({"type":"signal","signal":"solo","seat":seat}),
            )?;
            return None;
        }
        self.departed = Some(seat);
        self.last_pair = None;
        self.direct = [false; 2];
        self.inputs[seat].clear();
        self.inputs[seat].push_back(json!({"steer":0,"gas":0,"brake":1000,"hand":0}));
        let snap = self.authority.snapshot();
        let lost_owner = snap.owner.worker == seat as u64;
        let tick = self.absolute();
        // FIFO after all confirmed steps. A surviving replica already has
        // everything required to retire the disconnected seat at tick + 1.
        self.emit(json!({"type":"signal","signal":"departed","seat":seat,"tick":tick}))?;
        if lost_owner {
            self.last_tick = Some(now);
            self.transfer()?;
        }
        Some(())
    }
    fn cutoff(&self, seat: usize) -> Instant {
        let lease = if self.authority.snapshot().owner.worker == seat as u64 {
            OWNER_LEASE
        } else {
            STALL
        };
        self.last_tick
            .map_or(self.deadline, |t| self.deadline.min(t + lease))
    }
    fn relay(&mut self) -> Option<()> {
        if self.direct == [true, true] {
            self.direct = [false; 2];
            if self.delegated {
                self.delegated = false;
                self.awaiting_resume = true;
                self.handoff = None;
                self.last_tick = Some(Instant::now());
                self.reset_inputs();
                self.last_pair = None;
                let generation = self.authority.snapshot().owner.generation;
                self.emit(json!({"type":"signal","signal":"relay","seq":generation,"tick":self.absolute()}))?;
            } else {
                self.emit(json!({"type":"signal","signal":"relay"}))?;
            }
        }
        Some(())
    }
    fn receive(&mut self, seat: usize, mut f: Value) -> Option<()> {
        let now = Instant::now();
        if now >= self.cutoff(seat) || !wire::validate(&f) {
            return None;
        }
        match f["type"].as_str()? {
            "signal" if f["signal"] == "ready" || f["signal"] == "ready-direct" => {
                if self.ready[seat] {
                    return None;
                }
                self.cost[seat] = f.get("tick").and_then(Value::as_u64);
                self.direct[seat] = f["signal"] == "ready-direct";
                self.ready[seat] = true;
                if self.ready == [true, true] {
                    self.started = Some(now);
                    self.deadline = now + ACTIVE;
                    self.last_tick = Some(now);
                    let group = self.authority.snapshot().owner.group;
                    self.authority = Authority::new(group, self.elect(), (), 1);
                    self.assign()?;
                    if self.direct == [true, true] {
                        self.emit(json!({"type":"signal","signal":"direct"}))?;
                    }
                }
            }
            "signal" if f["signal"] == "relay" => {
                if self.started.is_none() {
                    self.direct[seat] = false;
                } else {
                    self.relay()?;
                }
            }
            "signal" if f["signal"] == "linked" => {
                if self.started.is_none() {
                    return None;
                }
                // Late linked after a route close or an already delegated pair.
                if self.delegated || self.direct != [true, true] {
                    return Some(());
                }
                if self.linked[seat] {
                    return None;
                }
                self.linked[seat] = true;
                if self.linked == [true, true] {
                    self.delegated = true;
                    let snap = self.authority.snapshot();
                    self.emit(json!({"type":"signal","signal":"peer","seq":snap.owner.generation,"tick":self.absolute()}))?;
                }
            }
            "signal" if f["signal"] == "checkpoint" => {
                if !self.delegated {
                    return if self.started.is_some() {
                        Some(())
                    } else {
                        None
                    };
                }
                let start = self.started?;
                let snap = self.authority.snapshot();
                let generation = f["seq"].as_u64()?;
                if generation < snap.owner.generation {
                    return Some(());
                }
                let tick = f["tick"].as_u64()?;
                let guest = 1 - snap.owner.worker as usize;
                if seat != guest
                    || generation != snap.owner.generation
                    || tick <= self.absolute()
                    || tick > 12 + (now.duration_since(start).as_millis() * 60 / 1000) as u64
                {
                    return None;
                }
                if self.handoff.is_some_and(|(_, end)| tick > end) {
                    return None;
                }
                if !self.pace.accept(tick, now) {return None}
                self.offset = tick - snap.tick;
                self.last_tick = Some(now);
                // Wake the owner at the new lease boundary, without a per-tick echo.
                self.emit_to(1 - seat, f)?;
            }
            "signal" if f["signal"] == "resume" => {
                let snap = self.authority.snapshot();
                let tick = f["tick"].as_u64()?;
                if !self.awaiting_resume
                    || self.delegated
                    || self.replay_until.is_some()
                    || snap.owner.worker != seat as u64
                    || f["seq"].as_u64()? != snap.owner.generation
                    || tick < self.absolute()
                    || tick > self.absolute() + 240
                    || tick
                        > 12 + (now.duration_since(self.started?).as_millis() * 60 / 1000) as u64
                {
                    return None;
                }
                self.awaiting_resume = false;
                self.pace.rebase(self.absolute(),now);
                self.replay_until = Some(tick);
            }
            "signal" if f["signal"] == "pass" => {
                if !self.delegated {
                    return self.started.map(|_| ());
                }
                let start = self.started?;
                let snap = self.authority.snapshot();
                let generation = f["seq"].as_u64()?;
                if generation < snap.owner.generation {
                    return Some(());
                }
                let tick = f["tick"].as_u64()?;
                if snap.owner.worker != seat as u64
                    || generation != snap.owner.generation
                    || self.handoff.is_some()
                    || self
                        .last_transfer
                        .is_some_and(|t| now.duration_since(t) < Duration::from_secs(1))
                    || tick < self.absolute()
                    || tick > 12 + (now.duration_since(start).as_millis() * 60 / 1000) as u64
                {
                    return None;
                }
                self.handoff = Some((generation, tick));
                self.emit(json!({"type":"signal","signal":"pass","seq":generation,"tick":tick}))?;
            }
            "signal" if f["signal"] == "take" => {
                if !self.delegated {
                    return self.started.map(|_| ());
                }
                let snap = self.authority.snapshot();
                let generation = f["seq"].as_u64()?;
                if generation < snap.owner.generation {
                    return Some(());
                }
                let tick = f["tick"].as_u64()?;
                let guest = 1 - snap.owner.worker as usize;
                if seat != guest
                    || generation != snap.owner.generation
                    || self.handoff != Some((generation, tick))
                {
                    return None;
                }
                self.offset = tick.checked_sub(snap.tick)?;
                self.last_tick = Some(now);
                self.last_transfer = Some(now);
                self.handoff = None;
                self.transfer()?;
            }
            "signal" if f["signal"].as_str()?.starts_with("rtc:") => {
                // A late candidate may cross a route revocation in flight.
                if self.direct != [true, true] || self.started.is_none() {
                    return Some(());
                }
                let raw = f["signal"].as_str()?;
                if self.signals[seat] >= 64
                    || (raw.starts_with("rtc:offer:") && seat != 0)
                    || (raw.starts_with("rtc:answer:") && seat != 1)
                {
                    return self.relay();
                }
                self.signals[seat] += 1;
                let bytes = self.codec.encode(&f).ok()?;
                let tx = self.writers[1 - seat].as_ref()?;
                if tx.capacity() < 24 || tx.try_send(bytes).is_err() {
                    return self.relay();
                }
            }
            "signal" if f["signal"] == "finished" => {
                self.started?;
                if self.departed.is_some() || self.finished[seat] || self.finished[1 - seat] {
                    // Both simulations consumed their final step, or a duplicate
                    // finish was sent. Drop both writers without persisting results.
                    return None;
                }
                self.finished[seat] = true;
                self.deadline = self.deadline.min(now + STALL);
            }
            "input" if self.started.is_some() && !self.finished[seat] => {
                if self.delegated {
                    return Some(());
                }
                if f["seq"].as_u64()? != self.sequences[seat] + 1 {
                    return None;
                }
                self.sequences[seat] += 1;
                let history = &mut self.inputs[seat];
                if history.len() >= 64 {
                    history.pop_front();
                }
                history.push_back(f["payload"].clone());
                f["seat"] = json!(seat);
                self.emit(f)?;
            }
            "state" => {
                if self.delegated {
                    return Some(());
                }
                if self.awaiting_resume {
                    return None;
                }
                let start = self.started?;
                let snap = self.authority.snapshot();
                let owner = snap.owner;
                let generation = f["seq"].as_u64()?;
                // Frames already in flight at cutover cannot enter the new stream.
                if generation < owner.generation {
                    return Some(());
                }
                let tick = f["tick"].as_u64()?;
                if owner.worker != seat as u64
                    || generation != owner.generation
                    || tick != self.absolute() + 1
                    || tick > 12 + (now.duration_since(start).as_millis() * 60 / 1000) as u64
                {
                    return None;
                }
                for (driver, key) in ["a", "b"].into_iter().enumerate() {
                    if self.departed == Some(driver) {
                        f["view"][key] = self.inputs[driver].back()?.clone();
                    } else if !self.replay_until.is_some_and(|end| tick <= end)
                        && !self.inputs[driver].contains(&f["view"][key])
                    {
                        // After the bounded replay window, the payload must be
                        // one of the driver's last 64 inputs. Prior RTC signals
                        // never authorize substituting a missing sample.
                        return None;
                    }
                }
                if !self.pace.accept(tick,now) {return None}
                self.authority.publish(owner, snap.tick + 1, 0, ()).ok()?;
                self.last_tick = Some(now);
                // Reliable FIFO. Reference the last confirmed pair only within
                // its generation, never a client's speculative peer sample.
                if self.last_pair.as_ref() == Some(&f["view"]) {
                    self.emit(
                        json!({"type":"signal","signal":"same","tick":tick,"seq":generation}),
                    )?;
                } else {
                    self.last_pair = Some(f["view"].clone());
                    self.emit(f)?;
                }
            }
            "signal" if f["signal"] == "yield" => {
                self.started?;
                if self.departed.is_some() || self.delegated || self.awaiting_resume {
                    return Some(());
                }
                if self.authority.snapshot().owner.worker != seat as u64
                    || self
                        .last_transfer
                        .is_some_and(|t| now.duration_since(t) < Duration::from_secs(1))
                {
                    return None;
                }
                self.last_transfer = Some(now);
                self.transfer()?;
            }
            _ => return None,
        }
        Some(())
    }
}
#[derive(Clone)]
pub(crate) struct Hub {
    origin: HeaderValue,
    release: String,
    rooms: Arc<Mutex<HashMap<Uuid, Room>>>,
    slots: Arc<Semaphore>,
}
impl Hub {
    fn allowed(&self, h: &HeaderMap) -> bool {
        h.get("origin") == Some(&self.origin)
    }
    fn disconnect(&self, id: Uuid, seat: usize) {
        let mut rooms = self.rooms.lock().unwrap();
        if let Some(room) = rooms.get_mut(&id) {
            if room.disconnect(seat).is_none() {
                rooms.remove(&id);
            }
        }
    }
    fn attach(
        &self,
        id: Uuid,
        key: Uuid,
        tx: mpsc::Sender<Vec<u8>>,
        codec: &mut Codec,
    ) -> Option<usize> {
        let mut rooms = self.rooms.lock().unwrap();
        let room = rooms.get_mut(&id)?;
        if Instant::now() >= room.deadline {
            return None;
        }
        let seat = room.tickets.iter().position(|t| *t == Some(key))?;
        let schema = json!({"type":"schema","matchId":id.to_string(),"release":room.release,"wireSchema":wire::schema()});
        tx.try_send(codec.encode(&schema).ok()?).ok()?;
        room.codec.encode(&schema).ok()?;
        tx.try_send(
            codec
                .encode(&json!({"type":"signal","signal":"seat","seat":seat}))
                .ok()?,
        )
        .ok()?;
        room.tickets[seat] = None;
        room.writers[seat] = Some(tx);
        Some(seat)
    }
    fn dispatch(&self, id: Uuid, seat: usize, f: Value) -> Option<()> {
        let mut rooms = self.rooms.lock().unwrap();
        let room = rooms.get_mut(&id)?;
        // An expired owner may have queued a late frame before its timeout
        // fired. Drop its connection and let the guard run normal migration.
        if Instant::now() >= room.cutoff(seat) {
            return None;
        }
        if room.receive(seat, f).is_none() {
            rooms.remove(&id);
            return None;
        }
        Some(())
    }
    pub(crate) fn allocate(&self) -> Result<(Uuid, [Uuid; 2]), StatusCode> {
        let mut room = Room::new(self.release.clone());
        let id = Uuid::new_v4();
        let tickets = [
            room.tickets[0].ok_or(StatusCode::INTERNAL_SERVER_ERROR)?,
            room.tickets[1].ok_or(StatusCode::INTERNAL_SERVER_ERROR)?,
        ];
        let expires = room.deadline;
        {
            let registry = Arc::downgrade(&self.rooms);
            let mut rooms = self.rooms.lock().unwrap();
            if rooms.len() >= MAX_ROOMS {
                return Err(StatusCode::TOO_MANY_REQUESTS);
            }
            room.expiry = Some(
                tokio::spawn(async move {
                    tokio::time::sleep_until(expires.into()).await;
                    let Some(registry) = registry.upgrade() else {
                        return;
                    };
                    let mut rooms = registry.lock().unwrap();
                    if rooms.get(&id).is_some_and(|r| r.started.is_none()) {
                        rooms.remove(&id);
                    }
                })
                .abort_handle(),
            );
            rooms.insert(id, room);
        }
        Ok((id, tickets))
    }
}

// A timer is armed for an existing lobby, active lifetime or the current
// host's last frame. Only incoming events change these deadlines.
async fn serve(hub: Hub, id: Uuid, mut socket: WebSocket) -> Option<()> {
    let Message::Binary(bytes) = timeout(Duration::from_secs(5), socket.recv())
        .await
        .ok()??
        .ok()?
    else {
        return None;
    };
    let mut codec = Codec::default();
    if bytes.len() > MAX_PACKET {
        return None;
    }
    let auth = codec.decode_client(&bytes).ok()?;
    if auth["type"] != "auth" || !wire::validate(&auth) {
        return None;
    }
    let key = Uuid::parse_str(auth["ticket"].as_str()?).ok()?;
    let (tx, mut rx) = mpsc::channel(96);
    let seat = hub.attach(id, key, tx, &mut codec)?;
    struct Guard(Hub, Uuid, usize);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.disconnect(self.1, self.2)
        }
    }
    let _guard = Guard(hub.clone(), id, seat);
    let match_id = id.to_string();
    let mut rate_start = Instant::now();
    let mut frames = 0;
    loop {
        let deadline = {
            let rooms = hub.rooms.lock().unwrap();
            let r = rooms.get(&id)?;
            r.cutoff(seat)
        };
        let event = timeout_at(deadline.into(), async {
            tokio::select! {
                outbound = rx.recv() => {
                    socket.send(Message::Binary(outbound?.into())).await.ok()?;
                }
                msg = socket.recv() => {
                    if rate_start.elapsed() >= Duration::from_secs(1) {
                        frames = 0;
                        rate_start = Instant::now();
                    }
                    frames += 1;
                    if frames > 180 {
                        return None;
                    }
                    match msg?.ok()? {
                        Message::Binary(data) => {
                            let mut frame = codec.decode(&data).ok()?;
                            if data.len() > MAX_PACKET && frame["type"] != "signal" {return None;}
                            if frame.get("matchId").is_some_and(|m| *m != match_id) {
                                return None;
                            }
                            frame.as_object_mut()?.remove("matchId");
                            hub.dispatch(id, seat, frame)?;
                        }
                        Message::Ping(_) | Message::Pong(_) => {}
                        _ => return None,
                    }
                }
            }
            Some(())
        })
        .await;
        event.ok()??;
    }
}

async fn create(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Path(release): Path<String>,
) -> Result<impl axum::response::IntoResponse, StatusCode> {
    if !hub.allowed(&headers) || release != hub.release {
        return Err(StatusCode::FORBIDDEN);
    }
    let (id, tickets) = hub.allocate()?;
    let result = json!({"room":id,"ticket":tickets[0],"invite":tickets[1]});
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
    let permit = hub
        .slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    Ok(ws
        .protocols([PROTOBUF])
        .max_message_size(MAX_SIGNAL_PACKET)
        .max_frame_size(MAX_SIGNAL_PACKET)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            serve(hub, id, socket).await;
        }))
}
pub fn router(origin: &str, release: &str) -> anyhow::Result<Router> {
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
        "invalid duel release"
    );
    let hub = Hub {
        origin: origin.parse()?,
        release: release.into(),
        rooms: Default::default(),
        slots: Arc::new(Semaphore::new(MAX_ROOMS * 3)),
    };
    let grid = crate::grid::open(origin, release)?;
    Ok(Router::new()
        .route("/distributed/{release}", post(create))
        .route("/distributed/{release}/{id}", get(upgrade))
        .with_state(hub.clone())
        .merge(grid.clone().into_router())
        .merge(crate::unrated::router(
            origin,
            release,
            hub,
            grid,
        )?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running() -> Room {
        let mut room = Room::new("test".into());
        room.codec.encode(&json!({"type":"schema","wireSchema":wire::schema(),"matchId":"test","release":"test"})).unwrap();
        for seat in 0..2 {
            room.receive(seat, json!({"type":"signal","signal":"ready"}))
                .unwrap();
        }
        room
    }
    fn frame() -> Value {
        let idle = json!({"steer":0,"gas":0,"brake":0,"hand":0});
        json!({"type":"state","seq":1,"tick":1,"view":{"a":idle,"b":idle}})
    }

    #[test]
    fn admission_and_tick_fences() {
        let mut room = Room::new("test".into());
        room.receive(0, json!({"type":"signal","signal":"ready"}))
            .unwrap();
        assert!(
            room.receive(
                0,
                json!({"type":"input","seq":1,"payload":frame()["view"]["a"]})
            )
            .is_none()
        );
        assert!(running().receive(1, frame()).is_none());
        let mut forged = frame();
        forged["view"]["b"]["steer"] = json!(1);
        assert!(running().receive(0, forged).is_none());
        let mut room = running();
        room.receive(0, frame()).unwrap();
        assert!(room.receive(0, frame()).is_none());
        let mut room = running();
        room.last_tick = Some(Instant::now() - STALL);
        assert!(room.receive(0, frame()).is_none());
    }

    #[test]
    fn finish_waits_for_both_with_bounded_grace() {
        let mut room = running();
        let done = json!({"type":"signal","signal":"finished"});
        room.receive(1, done.clone()).unwrap();
        assert!(room.deadline <= Instant::now() + STALL);
        assert!(room.receive(0, done).is_none());
    }

    fn bound(room: &mut Room) {
        room.codec
            .encode(&json!({"type":"schema","wireSchema":wire::schema(),"matchId":"test","release":"test"}))
            .unwrap();
    }

    fn ready(seat_cost: [Option<u64>; 2], signal: &str) -> Room {
        let mut room = Room::new("test".into());
        bound(&mut room);
        for seat in 0..2 {
            let mut frame = json!({"type":"signal","signal":signal});
            if let Some(cost) = seat_cost[seat] {
                frame["tick"] = json!(cost);
            }
            room.receive(seat, frame).unwrap();
        }
        assert_eq!(room.cost, seat_cost);
        room
    }

    #[test]
    fn initial_owner_uses_per_seat_ready_cost() {
        for signal in ["ready", "ready-direct"] {
            let room = ready([Some(100), Some(80)], signal);
            let snap = room.authority.snapshot();
            assert_eq!(snap.owner.worker, 1);
            assert_eq!(snap.owner.generation, 1);
            assert_eq!(snap.tick, 0);
            assert_eq!(room.cost, [Some(100), Some(80)]);
            assert_eq!(room.direct, [signal == "ready-direct"; 2]);

            let room = ready([Some(100), Some(85)], signal);
            assert_eq!(room.authority.snapshot().owner.worker, 0);

            let room = ready([Some(20), Some(17)], signal);
            assert_eq!(room.authority.snapshot().owner.worker, 0);

            let room = ready([Some(40), Some(40)], signal);
            assert_eq!(room.authority.snapshot().owner.worker, 0);

            let room = ready([Some(80), None], signal);
            assert_eq!(room.authority.snapshot().owner.worker, 0);
            let room = ready([None, Some(10)], signal);
            assert_eq!(room.authority.snapshot().owner.worker, 0);
            let room = ready([None, None], signal);
            assert_eq!(room.authority.snapshot().owner.worker, 0);

            let room = ready([Some(80), Some(100)], signal);
            assert_eq!(room.authority.snapshot().owner.worker, 0);
        }

        let mut mixed = Room::new("test".into());
        bound(&mut mixed);
        mixed
            .receive(
                0,
                json!({"type":"signal","signal":"ready-direct","tick":100}),
            )
            .unwrap();
        mixed
            .receive(1, json!({"type":"signal","signal":"ready","tick":80}))
            .unwrap();
        assert_eq!(mixed.authority.snapshot().owner.worker, 1);
        assert_eq!(mixed.cost, [Some(100), Some(80)]);
        assert_eq!(mixed.direct, [true, false]);
        assert!(mixed.started.is_some());

        for signal in ["ready", "ready-direct"] {
            let mut room = Room::new("test".into());
            bound(&mut room);
            room.receive(1, json!({"type":"signal","signal":signal,"tick":80}))
                .unwrap();
            assert_eq!(room.cost, [None, Some(80)]);
            assert_eq!(room.ready, [false, true]);
            assert!(room.started.is_none());
            room.receive(0, json!({"type":"signal","signal":signal,"tick":100}))
                .unwrap();
            assert_eq!(room.cost, [Some(100), Some(80)]);
            let snap = room.authority.snapshot();
            assert_eq!(snap.owner.worker, 1);
            assert_eq!(snap.owner.generation, 1);
            assert_eq!(snap.tick, 0);
        }
    }

    #[test]
    fn invalid_ready_cost_is_rejected() {
        for signal in ["ready", "ready-direct"] {
            for tick in [json!(0), json!(10_001), json!(1.5), json!(-1), json!("8")] {
                let mut room = Room::new("test".into());
                bound(&mut room);
                assert!(
                    room.receive(0, json!({"type":"signal","signal":signal,"tick":tick}))
                        .is_none()
                );
                assert!(!room.ready[0]);
                assert_eq!(room.cost[0], None);
            }
        }
        let mut room = Room::new("test".into());
        bound(&mut room);
        assert!(
            room.receive(0, json!({"type":"signal","signal":"yield","tick":8}))
                .is_none()
        );
    }

    #[test]
    fn elected_seat1_can_hand_off() {
        let mut room = ready([Some(100), Some(80)], "ready");
        assert_eq!(room.authority.snapshot().owner.worker, 1);
        assert!(room.receive(0, frame()).is_none());
        let idle = json!({"steer":0,"gas":0,"brake":0,"hand":0});
        room.receive(
            1,
            json!({"type":"state","seq":1,"tick":1,"view":{"a":idle,"b":idle}}),
        )
        .unwrap();
        room.receive(1, json!({"type":"signal","signal":"yield"}))
            .unwrap();
        let snap = room.authority.snapshot();
        assert_eq!(snap.owner.worker, 0);
        assert_eq!(snap.owner.generation, 2);
        assert_eq!(snap.tick, 1);
    }

    fn seated() -> (Room, [mpsc::Receiver<Vec<u8>>; 2]) {
        let mut room = Room::new("test".into());
        bound(&mut room);
        let (tx0, rx0) = mpsc::channel(96);
        let (tx1, rx1) = mpsc::channel(96);
        room.writers = [Some(tx0), Some(tx1)];
        (room, [rx0, rx1])
    }

    #[test]
    fn spoofed_relay_state_is_rejected_after_rtc_signals() {
        let (mut room, _rx) = seated();
        for seat in 0..2 {
            room.receive(seat, json!({"type":"signal","signal":"ready-direct"}))
                .unwrap();
        }
        room.receive(0, json!({"type":"signal","signal":"rtc:offer:v=0"}))
            .unwrap();
        room.receive(1, json!({"type":"signal","signal":"rtc:answer:v=0"}))
            .unwrap();
        assert!(room.signals[1] > 0);
        room.receive(0, json!({"type":"signal","signal":"relay"}))
            .unwrap();
        room.receive(0, frame()).unwrap();
        let mut forged = frame();
        forged["tick"] = json!(2);
        forged["view"]["b"]["steer"] = json!(1);
        assert!(room.receive(0, forged).is_none());
    }

    #[test]
    fn normal_relay_state_is_accepted_after_resume() {
        let (mut room, _rx) = seated();
        for seat in 0..2 {
            room.receive(seat, json!({"type":"signal","signal":"ready-direct"}))
                .unwrap();
        }
        for seat in 0..2 {
            room.receive(seat, json!({"type":"signal","signal":"linked"}))
                .unwrap();
        }
        assert!(room.delegated);
        room.receive(
            1,
            json!({"type":"signal","signal":"checkpoint","seq":1,"tick":3}),
        )
        .unwrap();
        room.receive(0, json!({"type":"signal","signal":"relay"}))
            .unwrap();
        assert!(room.awaiting_resume);
        room.receive(
            0,
            json!({"type":"signal","signal":"resume","seq":1,"tick":3}),
        )
        .unwrap();
        assert!(!room.awaiting_resume);
        room.receive(
            0,
            json!({"type":"state","seq":1,"tick":4,"view":{"a":frame()["view"]["a"].clone(),"b":frame()["view"]["b"].clone()}}),
        )
        .unwrap();
        assert_eq!(room.absolute(), 4);
    }
}

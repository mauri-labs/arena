//! Operator room SSE checks for the isolated regional example.
//! Temporary store and in-process bus. Production credentials stay unset.

#[path = "../examples/regional/api.rs"]
mod api;

use api::{router, AppState};
use mauri_match_service::regional::{
    ArenaTier, CommunityConsent, ConsentId, EventBus, FileScopedStore, HostId, HostRecord,
    IssuerId, LatencyGroupId, OwnerLease, RegionalConfig, RegionalError, ResourceQuotas,
    ResourceUsage, RoomId, RoomSnapshot, RunId, ScopeId, ScopedEnvelope, Subject, SubjectChannel,
    Subscription, now_unix_ms,
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;

const OPERATOR: &str = "local-operator";
const OPERATOR_HEADER: &str = "X-Operator-Key";

struct FanoutBus {
    issuer: IssuerId,
    scope: ScopeId,
    inner: Mutex<FanoutInner>,
}

struct FanoutInner {
    subscribers: HashMap<String, Vec<mpsc::Sender<Result<Vec<u8>, RegionalError>>>>,
    drop_publishes: bool,
    duplicate: bool,
    last_payload: Option<(String, Vec<u8>)>,
    closed: bool,
}

struct FanoutSubscription {
    rx: mpsc::Receiver<Result<Vec<u8>, RegionalError>>,
}

impl FanoutBus {
    fn new(issuer: IssuerId, scope: ScopeId) -> Self {
        Self {
            issuer,
            scope,
            inner: Mutex::new(FanoutInner {
                subscribers: HashMap::new(),
                drop_publishes: false,
                duplicate: false,
                last_payload: None,
                closed: false,
            }),
        }
    }

    fn set_drop_publishes(&self, drop: bool) {
        self.inner.lock().unwrap().drop_publishes = drop;
    }

    fn set_duplicate(&self, duplicate: bool) {
        self.inner.lock().unwrap().duplicate = duplicate;
    }

    fn republish_last(&self) {
        let inner = self.inner.lock().unwrap();
        if let Some((subject, payload)) = inner.last_payload.clone() {
            drop(inner);
            self.deliver(&subject, payload);
        }
    }

    fn disconnect(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.closed = true;
        inner.subscribers.clear();
    }

    fn events_subject(&self, room: RoomId) -> String {
        Subject::build(&self.scope, room, SubjectChannel::Events)
            .unwrap()
            .render()
    }

    fn subscriber_count(&self, room: RoomId) -> usize {
        let subject = self.events_subject(room);
        let inner = self.inner.lock().unwrap();
        inner
            .subscribers
            .get(&subject)
            .map(|list| list.iter().filter(|tx| !tx.is_closed()).count())
            .unwrap_or(0)
    }

    fn deliver(&self, subject: &str, payload: Vec<u8>) {
        let mut inner = self.inner.lock().unwrap();
        if inner.closed {
            return;
        }
        if let Some(list) = inner.subscribers.get_mut(subject) {
            list.retain(|tx| tx.try_send(Ok(payload.clone())).is_ok());
        }
    }
}

#[async_trait::async_trait]
impl Subscription for FanoutSubscription {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, RegionalError> {
        match self.rx.recv().await {
            Some(Ok(payload)) => Ok(Some(payload)),
            Some(Err(err)) => Err(err),
            None => Err(RegionalError::BusUnavailable),
        }
    }
}

#[async_trait::async_trait]
impl EventBus for FanoutBus {
    async fn subscribe(
        &self,
        subject: &Subject,
    ) -> Result<Box<dyn Subscription>, RegionalError> {
        subject.bind_room(subject.room, &self.scope)?;
        let mut inner = self.inner.lock().map_err(|_| RegionalError::StoreConflict)?;
        if inner.closed {
            return Err(RegionalError::BusUnavailable);
        }
        let (tx, rx) = mpsc::channel(16);
        inner
            .subscribers
            .entry(subject.render())
            .or_default()
            .push(tx);
        Ok(Box::new(FanoutSubscription { rx }))
    }

    async fn publish(
        &self,
        lease: &OwnerLease,
        envelope: &ScopedEnvelope,
        subject: &Subject,
        payload: &[u8],
    ) -> Result<(), RegionalError> {
        let now = now_unix_ms();
        lease.validate(now)?;
        envelope.validate(now)?;
        if envelope.issuer != self.issuer {
            return Err(RegionalError::WrongIssuer);
        }
        if envelope.scope != self.scope {
            return Err(RegionalError::WrongScope);
        }
        subject.bind_room(lease.room, &self.scope)?;
        if payload.is_empty() || payload.len() > 65_536 {
            return Err(RegionalError::MalformedEnvelope);
        }
        let rendered = subject.render();
        let duplicate = {
            let mut inner = self.inner.lock().map_err(|_| RegionalError::StoreConflict)?;
            if inner.closed {
                return Err(RegionalError::BusUnavailable);
            }
            inner.last_payload = Some((rendered.clone(), payload.to_vec()));
            if inner.drop_publishes {
                return Ok(());
            }
            inner.duplicate
        };
        self.deliver(&rendered, payload.to_vec());
        if duplicate {
            self.deliver(&rendered, payload.to_vec());
        }
        Ok(())
    }
}

struct Harness {
    dir: tempfile::TempDir,
    addr: SocketAddr,
    client: reqwest::Client,
    bus: Arc<FanoutBus>,
    issuer: IssuerId,
    scope: ScopeId,
    server: tokio::task::JoinHandle<()>,
}

fn quotas() -> ResourceQuotas {
    ResourceQuotas {
        cpu_millis: 1000,
        memory_bytes: 2048,
        bandwidth_bps: 3000,
        rooms: 8,
    }
}

fn host(id: HostId, endpoint: &str) -> HostRecord {
    HostRecord {
        id,
        tier: ArenaTier::Dedicated,
        latency_group: LatencyGroupId::parse("lat-a").unwrap(),
        endpoint: endpoint.into(),
        quotas: quotas(),
        usage: ResourceUsage::default(),
        eligible: true,
        consent: None,
        group_rtt_ms: 1,
    }
}

fn community_host(id: HostId, endpoint: &str, scope: &ScopeId) -> HostRecord {
    let mut record = host(id, endpoint);
    record.tier = ArenaTier::Community;
    record.consent = Some(
        CommunityConsent::issue(
            ConsentId::parse(format!("c-{}", id.as_uuid().as_u128() % 10_000)).unwrap(),
            id,
            scope.clone(),
            1,
        )
        .unwrap(),
    );
    record
}

fn envelope(issuer: &IssuerId, scope: &ScopeId) -> ScopedEnvelope {
    ScopedEnvelope {
        issuer: issuer.clone(),
        scope: scope.clone(),
        run: RunId::parse("run-a").unwrap(),
        revision: 1,
        generation: 1,
        expiry_unix_ms: now_unix_ms().saturating_add(60_000),
    }
}

async fn boot(
    dir: &tempfile::TempDir,
    bus: Arc<FanoutBus>,
    issuer: IssuerId,
    scope: ScopeId,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let config = RegionalConfig::new(
        dir.path().join("data"),
        "nats://127.0.0.1:4222".into(),
        OPERATOR.into(),
        "local-issuer".into(),
        issuer,
        scope,
    )
    .unwrap();
    let store = Arc::new(FileScopedStore::open(&config.data_dir).unwrap());
    let state = AppState::boot(config, store, bus).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });
    (addr, server)
}

async fn spawn() -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let issuer = IssuerId::parse("issuer-a").unwrap();
    let scope = ScopeId::parse("scope-a").unwrap();
    let bus = Arc::new(FanoutBus::new(issuer.clone(), scope.clone()));
    let (addr, server) = boot(&dir, bus.clone(), issuer.clone(), scope.clone()).await;
    Harness {
        dir,
        addr,
        client: reqwest::Client::new(),
        bus,
        issuer,
        scope,
        server,
    }
}

impl Harness {
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    async fn post(&self, path: &str, body: &Value) -> reqwest::Response {
        self.client
            .post(self.url(path))
            .header(OPERATOR_HEADER, OPERATOR)
            .json(body)
            .send()
            .await
            .unwrap()
    }

    async fn register_pair(&self, a: HostId, b: HostId) {
        assert_eq!(
            self.post("/hosts", &serde_json::to_value(host(a, "127.0.0.1:9")).unwrap())
                .await
                .status(),
            reqwest::StatusCode::OK
        );
        assert_eq!(
            self.post("/hosts", &serde_json::to_value(host(b, "127.0.0.1:10")).unwrap())
                .await
                .status(),
            reqwest::StatusCode::OK
        );
    }

    async fn place(&self, room: RoomId, tier: &str) -> Value {
        let placed = self
            .post(
                "/placements",
                &json!({
                    "room": room,
                    "tier": tier,
                    "latency_group": "lat-a",
                    "quotas": ResourceQuotas {
                        cpu_millis: 200,
                        memory_bytes: 512,
                        bandwidth_bps: 500,
                        rooms: 1,
                    },
                    "envelope": envelope(&self.issuer, &self.scope),
                }),
            )
            .await;
        assert_eq!(placed.status(), reqwest::StatusCode::OK);
        placed.json().await.unwrap()
    }
}

struct SseReader {
    stream: std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Send>>,
    buf: String,
}

impl SseReader {
    async fn connect(harness: &Harness, room: RoomId) -> Self {
        let response = harness
            .client
            .get(harness.url(&format!("/rooms/{room}/events")))
            .header(OPERATOR_HEADER, OPERATOR)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert!(
            response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("text/event-stream")
        );
        Self {
            stream: Box::pin(response.bytes_stream()),
            buf: String::new(),
        }
    }

    async fn next_event(&mut self) -> Option<(String, String)> {
        use futures_util::StreamExt;
        loop {
            if let Some(split) = self.buf.find("\n\n") {
                let frame = self.buf[..split].to_string();
                self.buf = self.buf[split + 2..].to_string();
                let mut event = "message".to_string();
                let mut data = String::new();
                for line in frame.lines() {
                    if let Some(value) = line.strip_prefix("event:") {
                        event = value.trim().to_string();
                    } else if let Some(value) = line.strip_prefix("data:") {
                        if !data.is_empty() {
                            data.push('\n');
                        }
                        data.push_str(value.trim());
                    }
                }
                if !data.is_empty() {
                    return Some((event, data));
                }
                continue;
            }
            match self.stream.next().await {
                Some(Ok(chunk)) => self.buf.push_str(&String::from_utf8_lossy(&chunk)),
                Some(Err(_)) | None => return None,
            }
        }
    }
}

async fn next_named(reader: &mut SseReader, timeout: Duration) -> (String, String) {
    tokio::time::timeout(timeout, reader.next_event())
        .await
        .expect("sse deadline")
        .expect("sse event")
}

async fn next_until_stale(reader: &mut SseReader, timeout: Duration) -> (String, String) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "sse deadline");
        let (event, data) = next_named(reader, remaining).await;
        if event == "stale" {
            return (event, data);
        }
        assert_eq!(event, "update", "lost final event may reconcile once before lease expiry");
        let recovered = parse_snapshot(&data);
        assert_eq!(recovered.journal_cursor, 9);
    }
}

fn parse_snapshot(data: &str) -> RoomSnapshot {
    serde_json::from_str(data).unwrap()
}

#[tokio::test]
async fn operator_required_and_subscribe_before_snapshot() {
    let harness = spawn().await;
    let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440001").unwrap();
    let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440002").unwrap();
    harness.register_pair(host_a, host_b).await;
    let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440000").unwrap();
    harness.place(room, "dedicated").await;
    let denied = harness
        .client
        .get(harness.url(&format!("/rooms/{room}/events")))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), reqwest::StatusCode::FORBIDDEN);
    let mut reader = SseReader::connect(&harness, room).await;
    let (event, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    assert_eq!(event, "snapshot");
    let snapshot = parse_snapshot(&data);
    assert_eq!(snapshot.room, room);
    assert_eq!(snapshot.envelope.scope, harness.scope);
    assert_eq!(snapshot.envelope.revision, 1);
    assert!(!data.contains("endpoint"));
    assert_eq!(
        harness.bus.subscriber_count(room),
        1,
        "SSE must keep a live room-bound subscription after the snapshot"
    );

    let other = RoomId::parse("550e8400-e29b-41d4-a716-4466554400aa").unwrap();
    harness.place(other, "dedicated").await;
    let other_placed = harness
        .client
        .get(harness.url(&format!("/rooms/{other}/snapshot")))
        .header(OPERATOR_HEADER, OPERATOR)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let foreign = harness
        .post(
            &format!("/rooms/{other}/checkpoint"),
            &json!({
                "room": other,
                "envelope": other_placed["envelope"],
                "cursor": 7,
                "digest_hex": "ab".repeat(32),
            }),
        )
        .await;
    assert_eq!(foreign.status(), reqwest::StatusCode::OK);

    let checked = harness
        .post(
            &format!("/rooms/{room}/checkpoint"),
            &json!({
                "room": room,
                "envelope": snapshot.envelope,
                "cursor": 1,
                "digest_hex": "cd".repeat(32),
            }),
        )
        .await;
    assert_eq!(checked.status(), reqwest::StatusCode::OK);
    let (event, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    assert_eq!(event, "update");
    let updated = parse_snapshot(&data);
    assert_eq!(updated.room, room);
    assert_eq!(updated.journal_cursor, 1);
    assert!(updated.envelope.revision > snapshot.envelope.revision);
    assert_eq!(harness.bus.subscriber_count(room), 1);
    assert_eq!(harness.bus.subscriber_count(other), 0);
}

#[tokio::test]
async fn monotonic_updates_ignore_duplicates() {
    let harness = spawn().await;
    let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440011").unwrap();
    let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440012").unwrap();
    harness.register_pair(host_a, host_b).await;
    let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440010").unwrap();
    let placed = harness.place(room, "dedicated").await;
    let mut reader = SseReader::connect(&harness, room).await;
    let (_, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    let first = parse_snapshot(&data);
    harness.bus.set_duplicate(true);
    let checked = harness
        .post(
            &format!("/rooms/{room}/checkpoint"),
            &json!({
                "room": room,
                "envelope": placed["snapshot"]["envelope"],
                "cursor": 3,
                "digest_hex": "ab".repeat(32),
            }),
        )
        .await;
    assert_eq!(checked.status(), reqwest::StatusCode::OK);
    let (event, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    assert_eq!(event, "update");
    let updated = parse_snapshot(&data);
    assert_eq!(updated.envelope.generation, first.envelope.generation);
    assert!(updated.envelope.revision > first.envelope.revision);
    assert_eq!(updated.journal_cursor, 3);
    harness.bus.republish_last();
    let checked_again = harness
        .post(
            &format!("/rooms/{room}/checkpoint"),
            &json!({
                "room": room,
                "envelope": updated.envelope,
                "cursor": 4,
                "digest_hex": "cd".repeat(32),
            }),
        )
        .await;
    assert_eq!(checked_again.status(), reqwest::StatusCode::OK);
    let (event, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    assert_eq!(event, "update");
    let latest = parse_snapshot(&data);
    assert_eq!(latest.journal_cursor, 4);
    assert!(latest.envelope.revision > updated.envelope.revision);
}

#[tokio::test]
async fn gap_resnapshots_once() {
    let harness = spawn().await;
    let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440021").unwrap();
    let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440022").unwrap();
    harness.register_pair(host_a, host_b).await;
    let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440020").unwrap();
    let placed = harness.place(room, "dedicated").await;
    let mut reader = SseReader::connect(&harness, room).await;
    let _ = next_named(&mut reader, Duration::from_secs(2)).await;
    harness.bus.set_drop_publishes(true);
    let first = harness
        .post(
            &format!("/rooms/{room}/checkpoint"),
            &json!({
                "room": room,
                "envelope": placed["snapshot"]["envelope"],
                "cursor": 1,
                "digest_hex": "ab".repeat(32),
            }),
        )
        .await;
    assert_eq!(first.status(), reqwest::StatusCode::OK);
    harness.bus.set_drop_publishes(false);
    let snapshot = harness
        .client
        .get(harness.url(&format!("/rooms/{room}/snapshot")))
        .header(OPERATOR_HEADER, OPERATOR)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let second = harness
        .post(
            &format!("/rooms/{room}/checkpoint"),
            &json!({
                "room": room,
                "envelope": snapshot["envelope"],
                "cursor": 2,
                "digest_hex": "cd".repeat(32),
            }),
        )
        .await;
    assert_eq!(second.status(), reqwest::StatusCode::OK);
    let (event, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    assert_eq!(event, "update");
    let recovered = parse_snapshot(&data);
    assert_eq!(recovered.journal_cursor, 2);
    assert!(recovered.envelope.revision >= 3);
}

#[tokio::test]
async fn lost_final_event_fails_closed_on_lease_deadline() {
    let harness = spawn().await;
    let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440031").unwrap();
    let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440032").unwrap();
    harness.register_pair(host_a, host_b).await;
    let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440030").unwrap();
    let placed = harness.place(room, "dedicated").await;
    let mut reader = SseReader::connect(&harness, room).await;
    let (_, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    let snapshot = parse_snapshot(&data);
    assert_eq!(snapshot.phase, mauri_match_service::regional::RoomPhase::Active);
    harness.bus.set_drop_publishes(true);
    let checked = harness
        .post(
            &format!("/rooms/{room}/checkpoint"),
            &json!({
                "room": room,
                "envelope": placed["snapshot"]["envelope"],
                "cursor": 9,
                "digest_hex": "ab".repeat(32),
            }),
        )
        .await;
    assert_eq!(checked.status(), reqwest::StatusCode::OK);
    let (event, data) = next_until_stale(&mut reader, Duration::from_secs(8)).await;
    assert_eq!(event, "stale");
    let value: Value = serde_json::from_str(&data).unwrap();
    assert_eq!(value["error"], "lease_expired");
    let expired = harness
        .client
        .get(harness.url(&format!("/rooms/{room}/events")))
        .header(OPERATOR_HEADER, OPERATOR)
        .send()
        .await
        .unwrap();
    assert_eq!(expired.status(), reqwest::StatusCode::CONFLICT);
    let payload: Value = expired.json().await.unwrap();
    assert_eq!(payload["error"], "lease_expired");
}

#[tokio::test]
async fn disconnect_and_revoke_fail_closed() {
    let harness = spawn().await;
    let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440041").unwrap();
    let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440042").unwrap();
    harness.register_pair(host_a, host_b).await;
    let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440040").unwrap();
    harness.place(room, "dedicated").await;
    let mut reader = SseReader::connect(&harness, room).await;
    let _ = next_named(&mut reader, Duration::from_secs(2)).await;
    harness.bus.disconnect();
    let (event, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    assert_eq!(event, "stale");
    let value: Value = serde_json::from_str(&data).unwrap();
    assert_eq!(value["error"], "bus_unavailable");

    let dir = tempfile::tempdir().unwrap();
    let issuer = IssuerId::parse("issuer-a").unwrap();
    let scope = ScopeId::parse("scope-a").unwrap();
    let bus = Arc::new(FanoutBus::new(issuer.clone(), scope.clone()));
    let (addr, _server) = boot(&dir, bus, issuer.clone(), scope.clone()).await;
    let client = reqwest::Client::new();
    let url = |path: &str| format!("http://{addr}{path}");
    for (id, endpoint) in [
        (host_a, "127.0.0.1:41"),
        (host_b, "127.0.0.1:42"),
    ] {
        let created = client
            .post(url("/hosts"))
            .header(OPERATOR_HEADER, OPERATOR)
            .json(&community_host(id, endpoint, &scope))
            .send()
            .await
            .unwrap();
        assert_eq!(created.status(), reqwest::StatusCode::OK);
    }
    let community_room = RoomId::parse("550e8400-e29b-41d4-a716-446655440043").unwrap();
    let placed = client
        .post(url("/placements"))
        .header(OPERATOR_HEADER, OPERATOR)
        .json(&json!({
            "room": community_room,
            "tier": "community",
            "latency_group": "lat-a",
            "quotas": quotas(),
            "envelope": envelope(&issuer, &scope),
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(placed.status(), reqwest::StatusCode::OK);
    let placed_json: Value = placed.json().await.unwrap();
    let owner = placed_json["snapshot"]["owner"].as_str().unwrap().to_string();
    let response = client
        .get(url(&format!("/rooms/{community_room}/events")))
        .header(OPERATOR_HEADER, OPERATOR)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let mut community = SseReader {
        stream: Box::pin(response.bytes_stream()),
        buf: String::new(),
    };
    let _ = next_named(&mut community, Duration::from_secs(2)).await;
    let revoked = client
        .post(url(&format!("/hosts/{owner}/consent/revoke")))
        .header(OPERATOR_HEADER, OPERATOR)
        .json(&json!({ "at_unix_ms": now_unix_ms() }))
        .send()
        .await
        .unwrap();
    assert_eq!(revoked.status(), reqwest::StatusCode::OK);
    let (event, data) = next_named(&mut community, Duration::from_secs(2)).await;
    assert_eq!(event, "stale");
    let value: Value = serde_json::from_str(&data).unwrap();
    assert!(
        value["error"] == "consent_revoked"
            || value["error"] == "lease_expired"
            || value["error"] == "generation_fence"
            || value["error"] == "not_owner"
    );
}

#[tokio::test]
async fn restart_recovers_durable_snapshot() {
    let mut harness = spawn().await;
    let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440051").unwrap();
    let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440052").unwrap();
    harness.register_pair(host_a, host_b).await;
    let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440050").unwrap();
    harness.place(room, "dedicated").await;
    let mut reader = SseReader::connect(&harness, room).await;
    let (_, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    let before = parse_snapshot(&data);
    harness.server.abort();
    let bus = Arc::new(FanoutBus::new(harness.issuer.clone(), harness.scope.clone()));
    let (addr, server) = boot(
        &harness.dir,
        bus.clone(),
        harness.issuer.clone(),
        harness.scope.clone(),
    )
    .await;
    harness.addr = addr;
    harness.server = server;
    harness.bus = bus;
    let mut reader = SseReader::connect(&harness, room).await;
    let (event, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    assert_eq!(event, "snapshot");
    let after = parse_snapshot(&data);
    assert_eq!(after.room, before.room);
    assert_eq!(after.owner, before.owner);
    assert_eq!(after.envelope.generation, before.envelope.generation);
    assert_eq!(after.envelope.revision, before.envelope.revision);
    assert_eq!(harness.bus.subscriber_count(room), 1);
}

#[tokio::test]
async fn authority_change_delivers_new_generation() {
    let harness = spawn().await;
    let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440061").unwrap();
    let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440062").unwrap();
    harness.register_pair(host_a, host_b).await;
    let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440060").unwrap();
    let placed = harness.place(room, "dedicated").await;
    let mut reader = SseReader::connect(&harness, room).await;
    let _ = next_named(&mut reader, Duration::from_secs(2)).await;
    let checked = harness
        .post(
            &format!("/rooms/{room}/checkpoint"),
            &json!({
                "room": room,
                "envelope": placed["snapshot"]["envelope"],
                "cursor": 4,
                "digest_hex": "ab".repeat(32),
            }),
        )
        .await;
    assert_eq!(checked.status(), reqwest::StatusCode::OK);
    let (_, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    let after_checkpoint = parse_snapshot(&data);
    let checked_json: Value = checked.json().await.unwrap();
    let moved = harness
        .post(
            &format!("/rooms/{room}/transfer"),
            &json!({
                "room": room,
                "from_generation": 1,
                "to_generation": 2,
                "standby": placed["snapshot"]["standby"],
                "checkpoint": checked_json["checkpoint"],
            }),
        )
        .await;
    assert_eq!(moved.status(), reqwest::StatusCode::OK);
    let (event, data) = next_named(&mut reader, Duration::from_secs(2)).await;
    assert_eq!(event, "update");
    let transferred = parse_snapshot(&data);
    assert_eq!(transferred.envelope.generation, 2);
    assert_eq!(transferred.owner, after_checkpoint.standby);
}

#[tokio::test]
async fn sse_subscriptions_are_bounded_to_one_room() {
    let harness = spawn().await;
    let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440071").unwrap();
    let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440072").unwrap();
    harness.register_pair(host_a, host_b).await;
    let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440070").unwrap();
    harness.place(room, "dedicated").await;
    let mut readers = Vec::new();
    for _ in 0..32 {
        let mut reader = SseReader::connect(&harness, room).await;
        let (event, _) = next_named(&mut reader, Duration::from_secs(2)).await;
        assert_eq!(event, "snapshot");
        readers.push(reader);
    }
    assert_eq!(harness.bus.subscriber_count(room), 32);
    let denied = harness
        .client
        .get(harness.url(&format!("/rooms/{room}/events")))
        .header(OPERATOR_HEADER, OPERATOR)
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    let payload: Value = denied.json().await.unwrap();
    assert_eq!(payload["error"], "quota_exceeded");
    drop(readers);
}

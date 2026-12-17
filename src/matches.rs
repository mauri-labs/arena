//! A match UUID pins one published ruleset. PostgreSQL owns its lifecycle and the
//! outbox. Only the worker holding the unexpired fencing token may commit results.
use crate::artifacts::Saving;
use crate::artifacts::Registry;
use multiplayer_server::{endpoint_loop::EndpointLoop, latest, runtime::SimulationPool};
mod execution;
use multiplayer_server::persistence as checkpoints;
#[cfg(test)]
use multiplayer_server::timing::snapshot_tick;
mod control;
mod housekeeping;
mod rtc;
mod lobby;
mod tick;
mod transport_config;
use multiplayer_server::match_stream::{self, Channel};
use multiplayer_server::metrics;
mod persistence;
use anyhow::{Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, Path, State, WebSocketUpgrade,
        ws::{CloseFrame, Message},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use checkpoints::{Checkpoint, Checkpoints, Snapshot};
use hmac::{Hmac, Mac};
use housekeeping::{Housekeeping, Lease};
use metrics::Metrics;
use persistence::MatchWrites;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use sqlx::{FromRow, PgPool};
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex, Semaphore, mpsc};
use uuid::Uuid;

const SCHEMA: &str = include_str!("../sql/matches.sql");
const LEASE_SECS: i32 = 12;
const MAX_WORKERS: usize = 256;
const GRACE: Duration = Duration::from_secs(60);
const MAX_SAFE_SEQ: i64 = 9_007_199_254_740_991;

#[derive(Clone)]
pub struct Service(Arc<Inner>);
struct Inner {
    control: tokio::runtime::Handle,
    simulations: SimulationPool<crate::runtime::Instance>,
    network_cpus: Vec<usize>,
    transport: Option<transport_config::Config>,
    pool: PgPool,
    registry: Registry,
    ticket_key: String,
    admin_key: String,
    club_url: String,
    ranked_sink: Option<(String, String)>,
    metrics: Arc<Metrics>,
    http: reqwest::Client,
    workers: Mutex<HashMap<Uuid, (Uuid, mpsc::Sender<Command>)>>,
    leave_slots: Arc<Semaphore>,
}
#[derive(FromRow)]
struct MatchRow {
    id: Uuid,
    game_id: String,
    release_id: String,
    client_entry: String,
    game_protocol: i32,
    checkpoint_schema: Option<i32>,
    recovery: String,
    seats: i32,
    requested_map: Option<String>,
    map_id: Option<String>,
    config: Value,
    seed: i64,
    ranked: bool,
    phase: String,
    tick: i64,
    clock_us: i64,
    acknowledged: Vec<i64>,
    checkpoint: Option<Vec<u8>>,
    terminal: Option<Value>,
    final_views: Option<Value>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    game_id: String,
    seats: u32,
    map_id: Option<String>,
    #[serde(default)]
    ranked: bool,
    #[serde(default = "empty_object")]
    config: Value,
}
fn empty_object() -> Value {
    json!({})
}
impl MatchRow {
    fn describe(&self) -> Value {
        json!({"matchId":self.id,"gameId":self.game_id,"release":self.release_id,
        "gameProtocol":self.game_protocol,"checkpointSchema":self.checkpoint_schema,"mapId":self.map_id,
        "clientPath":format!("/releases/{}/{}",self.release_id,self.client_entry),"recovery":self.recovery,"ranked":self.ranked})
    }
    fn matches(&self, c: &Create) -> bool {
        self.ranked == c.ranked
            && self.game_id == c.game_id
            && self.seats == c.seats as i32
            && self.requested_map == c.map_id
            && self.config == c.config
    }
}
#[derive(Debug)]
struct Api(StatusCode, &'static str);
impl IntoResponse for Api {
    fn into_response(self) -> Response {
        control::error_response(self)
    }
}
fn db_error(e: sqlx::Error) -> Api {
    tracing::error!(error=%e,"match database error");
    Api(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable")
}
fn write_unavailable(e: impl std::fmt::Display) -> Api {
    tracing::warn!(error=%e,"database write unavailable");
    Api(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable")
}
fn admin(s: &Service, h: &HeaderMap) -> Result<(), Api> {
    let provided = h
        .get("X-Admin-Token")
        .map(|v| v.as_bytes())
        .unwrap_or_default();
    if bool::from(s.0.admin_key.as_bytes().ct_eq(provided)) {
        Ok(())
    } else {
        Err(Api(StatusCode::FORBIDDEN, "forbidden"))
    }
}
pub fn router(s: Service) -> Router {
    Router::new()
        .route("/internal/matches/{id}", post(create_route))
        .route("/internal/matches/{id}/leave", post(leave_route))
        .route("/internal/stats", get(stats_route))
        .route(
            "/lobby",
            post(lobby::handle).layer(
                tower_http::cors::CorsLayer::new()
                    .allow_origin(tower_http::cors::Any)
                    .allow_methods([axum::http::Method::POST])
                    .allow_headers([axum::http::header::CONTENT_TYPE]),
            ),
        )
        .route("/ws/{id}", get(upgrade))
        .layer(DefaultBodyLimit::max(16 * 1024))
        .with_state(s)
}
impl Service {
    pub async fn new(
        pool: PgPool,
        registry: Registry,
        ticket_secret: String,
        club_url: String,
        admin_token: String,
    ) -> Result<Self> {
        ensure!(
            ticket_secret.len() >= 24 && admin_token.len() >= 24 && admin_token != ticket_secret,
            "supply distinct ticket and admin credentials of at least 24 bytes"
        );
        let schema_pool = pool.clone();
        let installed = registry
            .writes()
            .try_submit(async move { sqlx::raw_sql(SCHEMA).execute(&schema_pool).await })?;
        installed.await??;
        let ranked_sink = match (
            std::env::var("DG_MATCH_RESULT_URL")
                .ok()
                .filter(|s| !s.is_empty()),
            std::env::var("DG_MATCH_RESULT_TOKEN")
                .ok()
                .filter(|s| !s.is_empty()),
        ) {
            (None, None) => None,
            (Some(url), Some(token)) => {
                let base = reqwest::Url::parse(&url)?;
                ensure!(
                    matches!(base.scheme(), "http" | "https")
                        && base.has_host()
                        && base.username().is_empty()
                        && base.password().is_none()
                        && base.query().is_none()
                        && base.fragment().is_none(),
                    "invalid result service URL"
                );
                ensure!(
                    token.len() >= 32 && token != ticket_secret && token != admin_token,
                    "separate Go result credential required"
                );
                Some((url.trim_end_matches('/').to_string(), token))
            }
            _ => anyhow::bail!("supply both DG_MATCH_RESULT_URL and DG_MATCH_RESULT_TOKEN"),
        };
        let transport = transport_config::read()?;
        let layout = execution::Layout::read(transport.as_ref().map_or(0, |cfg| cfg.shards))?;
        let simulations = SimulationPool::new(layout.simulations, MAX_WORKERS, &layout.simulation_cpus)?;
        tracing::info!(threads=layout.simulations, cpus=?layout.simulation_cpus, "simulation lanes ready");
        let s = Self(Arc::new(Inner {
            control: tokio::runtime::Handle::current(),
            simulations,
            network_cpus: layout.network_cpus,
            transport,
            ranked_sink,
            // A stalled poll must leave connections available for ownership and commits.
            leave_slots: Arc::new(Semaphore::new(
                (pool.options().get_max_connections() as usize / 4).max(1),
            )),
            metrics: Default::default(),
            pool,
            registry,
            ticket_key: ticket_secret,
            admin_key: admin_token,
            club_url: club_url.trim_end_matches('/').into(),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(4))
                .build()?,
            workers: Mutex::new(HashMap::new()),
        }));
        tokio::spawn(maintenance(Arc::downgrade(&s.0)));
        tokio::spawn(delivery(Arc::downgrade(&s.0), false));
        if s.0.ranked_sink.is_some() {
            tokio::spawn(delivery(Arc::downgrade(&s.0), true));
        }
        Ok(s)
    }
    async fn schema(&self, id: Uuid) -> Option<(Value, bool)> {
        let row = self.row(id).await.ok()??;
        let release = self.0.registry.release(&row.release_id).await.ok()?;
        Some((release.manifest.wire_schema?, release.manifest.input_delivery.as_deref() == Some("latest")))
    }

    /// Match game id and optional `wireSchema` for WebSocket negotiation.
    /// Outer `None` means missing match or release.
    async fn release_wire(&self, id: Uuid) -> Option<(String, Option<Value>)> {
        let row = self.row(id).await.ok()??;
        let release = self.0.registry.release(&row.release_id).await.ok()?;
        Some((row.game_id, release.manifest.wire_schema))
    }

    pub async fn listen_direct(&self) -> Result<Vec<EndpointLoop>> {
        let mut hosts = Vec::new();
        let Some(config) = &self.0.transport else { return Ok(hosts) };
        let shards = config.shards;
        for index in 0..shards {
            let cpu = self.0.network_cpus.get(index).copied();
            let bind = config.bind_at(index);
            let (cert, key) = (config.cert.clone(), config.key.clone());
            let origin = config.origin.clone();
            let rcvbuf = config.rcvbuf;
            let lookup = self.clone();
            let session = self.clone();
            let host = EndpointLoop::start(format!("arena-quic-{index}"), cpu, move || async move {
                match_stream::listen(
                    &bind.to_string(), &cert, &key, rcvbuf,
                    move |path, browser| {
                        if browser != origin { return None; }
                        let raw = path.strip_prefix("/wt/")?;
                        let id = Uuid::parse_str(raw).ok()?;
                        (id.to_string() == raw && execution::endpoint(id, shards) == index).then_some(id)
                    },
                    move |id| {
                        let service = lookup.clone();
                        async move { service.schema(id).await }
                    },
                    move |id, channel, schema| connection(session.clone(), id, channel, schema),
                ).await
            }).await?;
            tracing::info!(%bind,index,?cpu,rcvbuf,"match QUIC endpoint ready");
            hosts.push(host);
        }
        Ok(hosts)
    }

    async fn row(&self, id: Uuid) -> Result<Option<MatchRow>, sqlx::Error> {
        sqlx::query_as("SELECT * FROM dg_match.match_sessions WHERE id=$1")
            .bind(id)
            .fetch_optional(&self.0.pool)
            .await
    }
    async fn worker(&self, id: Uuid) -> Result<mpsc::Sender<Command>> {
        let mut active = self.0.workers.lock().await;
        if let Some((_, tx)) = active.get(&id)
            && !tx.is_closed()
        {
            return Ok(tx.clone());
        }
        ensure!(active.len() < MAX_WORKERS, "host at capacity");
        let owner = Uuid::new_v4();
        let (tx, rx) = mpsc::channel(256);
        active.insert(id, (owner, tx.clone()));
        let service = self.clone();
        self.0.control.spawn(async move {
            if let Err(e) = run_worker(&service, id, owner, rx).await {
                tracing::warn!(%id,error=%e,"match worker stopped");
            }
            let mut workers = service.0.workers.lock().await;
            if workers.get(&id).is_some_and(|(g, _)| *g == owner) {
                workers.remove(&id);
            }
        });
        Ok(tx)
    }
}
async fn create_route(
    State(s): State<Service>,
    Path(id): Path<Uuid>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    let result = async {
        admin(&s, &h)?;
        control::require_msgpack(&h)?;
        let c: Create = control::decode(&body)?;
        create(&s, id, c).await
    }
    .await;
    match result {
        Ok(v) => control::ok(&v),
        Err(e) => e.into_response(),
    }
}

/// Typed create used by the HTTP wrapper and lobby admission.
async fn create(s: &Service, id: Uuid, c: Create) -> Result<Value, Api> {
    if !(1..=32).contains(&c.seats) || !c.config.is_object() {
        return Err(Api(StatusCode::BAD_REQUEST, "invalid_config"));
    }
    if let Some(row) = s.row(id).await.map_err(db_error)? {
        return describe(row, &c);
    }
    let rel =
        s.0.registry
            .active(&c.game_id)
            .await
            .map_err(|_| Api(StatusCode::NOT_FOUND, "no_active_game"))?;
    let m = &rel.manifest;
    if !(m.min_seats..=m.max_seats).contains(&c.seats) {
        return Err(Api(StatusCode::BAD_REQUEST, "invalid_seat_count"));
    }
    let map = c.map_id.as_ref().or(m.default_map.as_ref());
    if map.is_some_and(|k| !m.maps.contains_key(k)) {
        return Err(Api(StatusCode::BAD_REQUEST, "unknown_map"));
    }
    if c.ranked && m.recovery == "abort" {
        return Err(Api(StatusCode::BAD_REQUEST, "ranked_requires_checkpoint"));
    }
    if c.ranked {
        let Some((url, key)) = &s.0.ranked_sink else {
            return Err(Api(StatusCode::UNPROCESSABLE_ENTITY, "ranking_unavailable"));
        };
        let response = s
            .0
            .http
            .get(format!("{url}/internal/matches/{id}/roster"))
            .bearer_auth(key)
            .header(axum::http::header::ACCEPT, control::MSGPACK)
            .send()
            .await
            .map_err(|_| Api(StatusCode::SERVICE_UNAVAILABLE, "ranking_unavailable"))?;
        if response.status().is_server_error() {
            return Err(Api(StatusCode::SERVICE_UNAVAILABLE, "ranking_unavailable"));
        }
        if !response.status().is_success() {
            return Err(Api(
                StatusCode::UNPROCESSABLE_ENTITY,
                "missing_trusted_roster",
            ));
        }
        let headers = response.headers().clone();
        let bytes = response
            .bytes()
            .await
            .map_err(|_| Api(StatusCode::SERVICE_UNAVAILABLE, "invalid_roster_response"))?;
        let roster: Value = control::decode_response(&headers, &bytes)?;
        if roster["gameId"] != c.game_id
            || roster["release"] != rel.id
            || roster["seats"] != c.seats
        {
            return Err(Api(StatusCode::CONFLICT, "roster_conflict"));
        }
    }
    let writes = s.0.registry.writes();
    let map = map.cloned();
    let service = s.clone();
    let receipt = writes
        .try_submit(insert_match(service, id, c, rel, map))
        .map_err(write_unavailable)?;
    receipt.await.map_err(write_unavailable)?
}

async fn insert_match(
    s: Service,
    id: Uuid,
    c: Create,
    release: crate::artifacts::Release,
    map: Option<String>,
) -> Result<Value, Api> {
    let m = &release.manifest;
    let seed = (Uuid::new_v4().as_u128() as u32) as i64;
    sqlx::query(
        "INSERT INTO dg_match.match_sessions
         (id,game_id,release_id,game_protocol,checkpoint_schema,recovery,seats,requested_map,
          map_id,config,seed,acknowledged,client_entry,ranked)
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT(id) DO NOTHING",
    )
    .bind(id)
    .bind(&c.game_id)
    .bind(&release.id)
    .bind(m.game_protocol as i32)
    .bind(m.checkpoint_schema.map(|v| v as i32))
    .bind(&m.recovery)
    .bind(c.seats as i32)
    .bind(&c.map_id)
    .bind(map)
    .bind(&c.config)
    .bind(seed)
    .bind(vec![0i64; c.seats as usize])
    .bind(&m.entry)
    .bind(c.ranked)
    .execute(&s.0.pool)
    .await
    .map_err(db_error)?;
    describe(
        s.row(id)
            .await
            .map_err(db_error)?
            .ok_or(Api(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"))?,
        &c,
    )
}

fn describe(r: MatchRow, c: &Create) -> Result<Value, Api> {
    if r.matches(c) {
        Ok(r.describe())
    } else {
        Err(Api(StatusCode::CONFLICT, "match_id_conflict"))
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Leave {
    role: u32,
}
async fn leave_route(
    State(s): State<Service>,
    Path(id): Path<Uuid>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    let result = async {
        admin(&s, &h)?;
        control::require_msgpack(&h)?;
        let q: Leave = control::decode(&body)?;
        leave(&s, id, q).await
    }
    .await;
    match result {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => e.into_response(),
    }
}

async fn leave(s: &Service, id: Uuid, q: Leave) -> Result<(), Api> {
    let r = s
        .row(id)
        .await
        .map_err(db_error)?
        .ok_or(Api(StatusCode::NOT_FOUND, "unknown_match"))?;
    if q.role >= r.seats as u32 {
        return Err(Api(StatusCode::BAD_REQUEST, "invalid_role"));
    }
    if r.terminal.is_none() {
        let writes = s.0.registry.writes();
        let service = s.clone();
        let recorded = writes
            .try_submit(async move {
                // Serialize with a concurrent finish so a late leave cannot recreate a
                // row after the terminal transaction has cleared this match's leaves.
                sqlx::query(
                    "INSERT INTO dg_match.match_leaves(match_id,seat)
                SELECT id,$2 FROM dg_match.match_sessions
                WHERE id=$1 AND phase IN ('reserved','running') FOR SHARE
                ON CONFLICT DO NOTHING",
                )
                .bind(id)
                .bind(q.role as i32)
                .execute(&service.0.pool)
                .await
                .map_err(db_error)?;
                let _ = service.worker(id).await;
                Ok::<(), Api>(())
            })
            .map_err(write_unavailable)?;
        recorded.await.map_err(write_unavailable)??;
    }
    Ok(())
}
async fn stats_route(State(s): State<Service>, h: HeaderMap) -> Response {
    match stats(&s, &h).await {
        Ok(v) => control::ok(&v),
        Err(e) => e.into_response(),
    }
}
async fn stats(s: &Service, h: &HeaderMap) -> Result<Value, Api> {
    admin(s, h)?;
    let (pending,running,finished):(i64,i64,i64)=sqlx::query_as("SELECT COUNT(*) FILTER(WHERE phase='reserved'),COUNT(*) FILTER(WHERE phase='running'),COUNT(*) FILTER(WHERE phase IN('finished','aborted')) FROM dg_match.match_sessions")
        .fetch_one(&s.0.pool).await.map_err(db_error)?;
    let unsent: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM dg_match.match_result_outbox WHERE delivered_at IS NULL",
    )
    .fetch_one(&s.0.pool)
    .await
    .map_err(db_error)?;
    let pending_ranked: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM dg_match.platform_result_outbox WHERE delivered_at IS NULL",
    )
    .fetch_one(&s.0.pool)
    .await
    .map_err(db_error)?;
    let mut v = json!({"reservedMatches":pending,"activeMatches":running,"finishedMatches":finished,"pendingResults":unsent,"pendingRankedResults":pending_ranked});
    s.0.metrics.append(&mut v).await;
    Ok(v)
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Ticket {
    aud: String,
    #[serde(deserialize_with = "string_uuid", serialize_with = "write_uuid")]
    match_id: Uuid,
    role: u32,
    exp: u64,
    game_id: String,
    release: String,
}
fn write_uuid<S: serde::Serializer>(id: &Uuid, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(id)
}
fn string_uuid<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Uuid, D::Error> {
    Uuid::parse_str(&String::deserialize(d)?).map_err(serde::de::Error::custom)
}
fn issue(key: &str, ticket: &Ticket) -> Option<String> {
    let bytes = rmp_serde::to_vec_named(ticket).ok()?;
    let payload = URL_SAFE_NO_PAD.encode(bytes);
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).ok()?;
    mac.update(payload.as_bytes());
    Some(format!(
        "{}.{}",
        payload,
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    ))
}
fn verify(key: &str, token: &str, id: Uuid) -> Option<Ticket> {
    if token.len() > 2048 {
        return None;
    }
    let (payload, signature) = token.split_once('.')?;
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).ok()?;
    mac.update(payload.as_bytes());
    mac.verify_slice(&URL_SAFE_NO_PAD.decode(signature).ok()?)
        .ok()?;
    let raw = URL_SAFE_NO_PAD.decode(payload).ok()?;
    let t: Ticket = control::decode(&raw).ok()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    (t.aud == "match" && t.match_id == id && t.exp > now).then_some(t)
}
#[test]
fn ticket_msgpack_roundtrip_rejects_json_trailing_and_binary_uuid() {
    let id = Uuid::nil();
    let key = "k".repeat(32);
    let claims = Ticket {
        aud: "match".into(),
        match_id: id,
        role: 0,
        exp: u64::MAX,
        game_id: "g".into(),
        release: "r".into(),
    };
    let token = issue(&key, &claims).unwrap();
    assert_eq!(verify(&key, &token, id).unwrap().game_id, "g");

    let json_payload = URL_SAFE_NO_PAD.encode(serde_json::to_string(&claims).unwrap());
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
    mac.update(json_payload.as_bytes());
    let legacy = format!(
        "{}.{}",
        json_payload,
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    );
    assert!(verify(&key, &legacy, id).is_none());

    let mut packed = rmp_serde::to_vec_named(&claims).unwrap();
    packed.push(0xc0);
    let trailing_payload = URL_SAFE_NO_PAD.encode(&packed);
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
    mac.update(trailing_payload.as_bytes());
    let trailing = format!(
        "{}.{}",
        trailing_payload,
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    );
    assert!(verify(&key, &trailing, id).is_none());

    // Binary UUID (fix 16) must not satisfy the string-uuid verifier.
    let binary_uuid = [
        0x86u8, 0xa3, b'a', b'u', b'd', 0xa5, b'm', b'a', b't', b'c', b'h', 0xa7, b'm', b'a',
        b't', b'c', b'h', b'I', b'd', 0xc4, 0x10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0xa4, b'r', b'o', b'l', b'e', 0x00, 0xa3, b'e', b'x', b'p', 0xcf, 0xff, 0xff, 0xff, 0xff,
        0xff, 0xff, 0xff, 0xff, 0xa6, b'g', b'a', b'm', b'e', b'I', b'd', 0xa1, b'g', 0xa7, b'r',
        b'e', b'l', b'e', b'a', b's', b'e', 0xa1, b'r',
    ];
    let bin_payload = URL_SAFE_NO_PAD.encode(binary_uuid);
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
    mac.update(bin_payload.as_bytes());
    let binary = format!(
        "{}.{}",
        bin_payload,
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    );
    assert!(verify(&key, &binary, id).is_none());
}

enum Command {
    React {
        seat: usize,
        connection: Uuid,
        event: Value,
        team_only: bool,
    },
    Watch {
        tx: mpsc::Sender<Frame>,
    },
    Attach {
        seat: usize,
        peer: Peer,
    },
    Detach {
        seat: usize,
        connection: Uuid,
    },
    Input {
        seat: usize,
        connection: Uuid,
        seq: Option<i64>,
        payload: Value,
    },
    Leave {
        seat: usize,
        connection: Uuid,
    },
}
struct Peer {
    connection: Uuid,
    latest: Option<latest::Subscriber<Value>>,
    sampled: u32,
    tx: mpsc::Sender<Frame>,
}
enum Frame {
    State {
        tick: i64,
        ack: i64,
        processed: i64,
        latest_ack: u32,
        view: Value,
        lease: Option<Lease>,
    },
    Json(Value),
    Close(u16, &'static str),
}
async fn close(ws: &mut Channel, code: u16, reason: &'static str) {
    let _ = tokio::time::timeout(Duration::from_secs(3), ws
        .send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        }))))
        .await;
}
fn binary(ws: &Channel) -> bool {
    ws.binary()
}
fn packet(codec: &mut arena_wire::Codec, ws: &Channel, frame: Message) -> Option<Value> {
    match (binary(ws), frame) {
        (true, Message::Binary(b)) => codec.decode_client(&b).ok(),
        (false, Message::Text(s)) => serde_json::from_str(&s).ok(),
        _ => None,
    }
}
async fn send(codec: &mut arena_wire::Codec, ws: &mut Channel, v: Value) -> bool {
    let frame = if binary(ws) {
        let bytes = match codec.encode(&v) {
            Ok(b) => b,
            Err(error) => {
                tracing::warn!(%error,"game wire encoding failed");
                close(ws, 4406, "retry JSON").await;
                return false;
            }
        };
        Message::Binary(bytes.into())
    } else {
        Message::Text(v.to_string().into())
    };
    matches!(
        tokio::time::timeout(Duration::from_secs(3), ws.send(frame)).await,
        Ok(Ok(()))
    )
}
async fn upgrade(State(s): State<Service>, Path(id): Path<Uuid>, ws: WebSocketUpgrade) -> Response {
    let offered = |name: &str| ws.requested_protocols().any(|p| p == name);
    let json = offered(arena_wire::JSON);
    let protobuf = offered(arena_wire::PROTOBUF);
    // Always resolve release before upgrade, including JSON-only client offers.
    let Some((game_id, schema)) = s.release_wire(id).await else {
        return (StatusCode::BAD_REQUEST, "missing transport subprotocol").into_response();
    };
    let json_allowed = control::game_listed("DG_LOBBY_JSON_GAMES", &game_id);
    let Some(formats) = negotiate_websocket(protobuf, json, Some(schema), json_allowed) else {
        return (StatusCode::BAD_REQUEST, "missing transport subprotocol").into_response();
    };
    let schema = formats.schema;
    ws.protocols(formats.protocols.iter().copied())
        .max_message_size(16 * 1024)
        .max_frame_size(16 * 1024)
        .on_upgrade(move |ws| {
            let binary = ws.protocol().is_some_and(|p| p == arena_wire::PROTOBUF);
            connection(s, id, Channel::websocket(ws, binary), schema)
        })
}

struct NegotiatedWire {
    protocols: &'static [&'static str],
    schema: Option<Value>,
}

/// `wireSchema` ⇒ protobuf-only (never JSON). Without it, JSON only when the game is
/// listed in `DG_LOBBY_JSON_GAMES`. Missing release rejects.
fn release_protocols(has_wire_schema: bool, json_allowed: bool) -> (bool, bool) {
    (has_wire_schema, !has_wire_schema && json_allowed)
}

fn negotiate_websocket(
    offered_protobuf: bool,
    offered_json: bool,
    release: Option<Option<Value>>,
    json_allowed: bool,
) -> Option<NegotiatedWire> {
    let schema = release?;
    let (allow_protobuf, allow_json) = release_protocols(schema.is_some(), json_allowed);
    let protocols = websocket_formats(offered_protobuf, offered_json, allow_protobuf, allow_json)?;
    Some(NegotiatedWire {
        protocols,
        // Keep schema only when protobuf is allowed; JSON connections skip it.
        schema: schema.filter(|_| allow_protobuf),
    })
}

fn websocket_formats(
    offered_protobuf: bool,
    offered_json: bool,
    allow_protobuf: bool,
    allow_json: bool,
) -> Option<&'static [&'static str]> {
    match (
        allow_protobuf && offered_protobuf,
        allow_json && offered_json,
    ) {
        (true, true) => Some(&[arena_wire::PROTOBUF, arena_wire::JSON]),
        (true, false) => Some(&[arena_wire::PROTOBUF]),
        (false, true) => Some(&[arena_wire::JSON]),
        (false, false) => None,
    }
}
fn auth_protocol(protocol: Option<u64>) -> bool {
    protocol == Some(1)
}
fn latest_input(mut message: Value) -> Option<(u32, Value)> {
    if message["type"] != "input" || !message["payload"].is_object() { return None; }
    let seq = u32::try_from(message["seq"].as_u64()?).ok()?;
    (seq != 0).then(|| (seq, message["payload"].take()))
}

#[test]
fn latest_channel_never_carries_control_or_invalid_sequences() {
    for kind in ["auth", "leave", "reaction", "signal"] {
        assert!(latest_input(json!({"type":kind,"seq":1,"payload":{}})).is_none());
    }
    for seq in [0_i64, -1, 4294967296] {
        assert!(latest_input(json!({"type":"input","seq":seq,"payload":{}})).is_none());
    }
    assert_eq!(latest_input(json!({"type":"input","seq":7,"payload":{"y4":44}})), Some((7, json!({"y4":44}))));
}

async fn connection(s: Service, id: Uuid, mut ws: Channel, schema: Option<Value>) {
    let mut codec = arena_wire::Codec::default();
    let auth = match tokio::time::timeout(Duration::from_secs(5), ws.recv()).await {
        Ok(Some(Ok(frame))) => packet(&mut codec, &ws, frame),
        _ => None,
    };
    let Some((claims, p)) = auth.as_ref().and_then(|a| {
        (a["type"] == "auth").then_some(())?;
        Some((
            verify(&s.0.ticket_key, a["ticket"].as_str()?, id)?,
            a.get("protocol").and_then(Value::as_u64),
        ))
    }) else {
        close(&mut ws, 4401, "invalid ticket").await;
        return;
    };
    if !auth_protocol(p) {
        close(&mut ws, 4400, "unknown transport protocol").await;
        return;
    }
    let row = match s.row(id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            close(&mut ws, 4404, "unknown match").await;
            return;
        }
        Err(_) => {
            close(&mut ws, 1013, "storage unavailable").await;
            return;
        }
    };
    if row.game_id != claims.game_id
        || row.release_id != claims.release
        || (claims.role != u32::MAX && claims.role >= row.seats as u32)
    {
        close(&mut ws, 4403, "ticket scope mismatch").await;
        return;
    }
    if binary(&ws)
        && !send(
            &mut codec,
            &mut ws,
            json!({"type":"schema","matchId":id,"release":row.release_id,"wireSchema":schema}),
        )
        .await
    {
        return;
    }
    let _connection = s.0.metrics.socket();
    if claims.role == u32::MAX {
        if row.terminal.is_some() {
            if let Some(view) = row
                .final_views
                .as_ref()
                .and_then(|v| v.get(0))
                .and_then(|v| v.get("spectatorView"))
            {
                send(
                    &mut codec,
                    &mut ws,
                    state_message(id, row.tick, 0, view.clone()),
                )
                .await;
            }
            send(
                &mut codec,
                &mut ws,
                json!({"type":"finished","matchId":id,"status":row.phase}),
            )
            .await;
            return;
        }
        let Ok(worker) = s.worker(id).await else {
            return;
        };
        let (tx, mut rx) = mpsc::channel(12);
        if worker.try_send(Command::Watch { tx }).is_err() {
            return;
        }
        loop {
            tokio::select! {
                incoming=ws.recv()=>match incoming{Some(Ok(Message::Ping(_)|Message::Pong(_)))=>{},_=>break},
                frame=rx.recv()=>{
                    let packet=match frame{
                        Some(Frame::State{tick,view,lease,..}) if lease.as_ref().is_none_or(Lease::is_valid)=>state_message(id,tick,0,view),
                        Some(Frame::Json(packet))=>packet,
                        Some(Frame::Close(code,reason))=>{close(&mut ws,code,reason).await;break},
                        _=>break,
                    };
                    if !send(&mut codec,&mut ws,packet).await{break}
                }
            }
        }
        return;
    }
    let seat = claims.role as usize;
    if let Some(terminal) = row.terminal.as_ref() {
        let view = row.final_views.as_ref().and_then(|v| v.get(seat));
        if let Some(v) = view {
            send(
                &mut codec,
                &mut ws,
                state_message(id, row.tick, row.acknowledged[seat], v.clone()),
            )
            .await;
        }
        send(&mut codec, &mut ws, terminal.clone()).await;
        close(&mut ws, 1000, "match ended").await;
        return;
    }
    let Ok(worker) = s.worker(id).await else {
        close(&mut ws, 1013, "server busy").await;
        return;
    };
    let connection = Uuid::new_v4();
    let (tx, mut outbound) = mpsc::channel(12);
    let (mut publisher, samples) = if ws.latest() {
        let (tx, rx) = latest::slot();
        (Some(tx), Some(rx))
    } else { (None, None) };
    if worker
        .send(Command::Attach {
            seat,
            peer: Peer { connection, tx, latest: samples, sampled: 0 },
        })
        .await
        .is_err()
    {
        close(&mut ws, 1013, "owner unavailable").await;
        return;
    }
    let mut last_reaction = None::<Instant>;
    let mut last_packet = Instant::now();
    let mut allowance = 100.0f32;
    let mut heartbeat = tokio::time::interval(Duration::from_secs(12));
    let mut rate_at = Instant::now();
    loop {
        tokio::select! {
            frame=outbound.recv()=>match frame{
                Some(Frame::State{tick,ack,processed,latest_ack,view,lease})=>{
                    // Only a view produced after the guest step may acknowledge this sample.
                    // Repeat on subsequent snapshots so a lost acknowledgement heals.
                    if latest_ack != 0 && lease.as_ref().is_some_and(Lease::is_valid) {
                        ws.ack_latest(latest_ack);
                    }
                    let mut message = state_message(id,tick,ack,view);
                    message["processedAck"] = json!(processed);
                    if row.recovery == "abort" && lease.is_some() { message.as_object_mut().unwrap().remove("ack"); }
                    let delivered = if let Some(lease) = lease {
                        // An expired live frame can precede a durable final frame in this queue.
                        tokio::select! {
                            biased;
                            _ = lease.until_lost() => true,
                            sent = send(&mut codec,&mut ws,message) => sent,
                        }
                    } else { send(&mut codec,&mut ws,message).await };
                    if !delivered { break }
                },
                Some(Frame::Json(v))=>if !send(&mut codec,&mut ws,v).await{break},
                Some(Frame::Close(code,reason))=>{close(&mut ws,code,reason).await;break},
                None=>{close(&mut ws,1013,"reconnect to match owner").await;break},
            },
            _=heartbeat.tick()=>{
                if last_packet.elapsed()>Duration::from_secs(45){break;}
                if !matches!(tokio::time::timeout(Duration::from_secs(3),ws.send(Message::Ping(vec![].into()))).await,Ok(Ok(()))){break;}
            },
            msg=ws.recv_game()=>{
                let Some(Ok((frame,datagram)))=msg else{break};
                last_packet=Instant::now();
                if matches!(frame,Message::Close(_)){break;} if matches!(frame,Message::Ping(_)|Message::Pong(_)){continue}
                allowance=(allowance+rate_at.elapsed().as_secs_f32()*100.).min(100.);rate_at=Instant::now();
                if allowance<1.{close(&mut ws,4429,"rate limited").await;break};allowance-=1.;
                let Some(m)=packet(&mut codec,&ws,frame) else {close(&mut ws,4400,"invalid message").await;break};
                if datagram {
                    let Some(tx) = &mut publisher else { break };
                    let Some((seq, payload)) = latest_input(m) else {
                        close(&mut ws,4400,"invalid position sample").await;
                        break;
                    };
                    tx.publish(seq, payload);
                    continue;
                }
                if ws.latest() && m["type"] == "input" {
                    close(&mut ws,4400,"unexpected reliable input").await;
                    break;
                }
                let cmd=match m["type"].as_str(){
                    Some("input") if m.get("payload").is_some() && m["seq"].as_i64().is_some_and(|n|(1..=MAX_SAFE_SEQ).contains(&n)) =>
                        Command::Input{seat,connection,seq:m["seq"].as_i64(),payload:m["payload"].clone()},
                    Some(kind @ ("reaction"|"signal")) if
                        (kind=="reaction" && matches!(m["emoji"].as_str(),Some("👍"|"👏"|"❤️"|"😂"|"😮"|"🤝"))) ||
                        (kind=="signal" && matches!(m["signal"].as_str(),Some("ready"|"help"|"here"|"thanks"|"wait"))) =>{
                        if last_reaction.is_some_and(|t|t.elapsed()<Duration::from_millis(750)){continue}
                        last_reaction=Some(Instant::now());
                        let team_only=m["teamOnly"]==true;
                        let mut event=json!({"type":kind,"matchId":id,"seat":seat,"teamOnly":team_only});
                        let field=if kind=="reaction"{"emoji"}else{"signal"};
                        event[field]=m[field].clone();
                        Command::React{seat,connection,event,team_only}
                    },
                    Some("leave")=>Command::Leave{seat,connection},
                    _=>{if !send(&mut codec,&mut ws,json!({"type":"error","code":"invalid_input"})).await{break;}continue}
                };
                if worker.try_send(cmd).is_err(){close(&mut ws,1013,"input queue full").await;break;}
            }
        }
    }
    let _ = worker.send(Command::Detach { seat, connection }).await;
}
#[test]
fn seat_frames_omit_the_separate_spectator_projection() {
    let view = json!({"hand":[4],"spectatorView":{"score":[0,1]}});
    let frame = state_message(Uuid::nil(), 3, 1, view);
    assert_eq!(frame["view"], json!({"hand":[4]}));
    assert_eq!(frame["type"], "state");
    assert_eq!(frame["ack"], 1);
    assert_eq!(frame["processedAck"], 1);
}

#[test]
fn spectator_view_is_taken_leaving_private_seat_fields() {
    let mut view = json!({"hand":[4],"spectatorView":{"score":[0,1]}});
    let public = take_spectator_view(&mut view).expect("public projection");
    assert_eq!(public, json!({"score":[0,1]}));
    assert_eq!(view, json!({"hand":[4]}));
    assert!(take_spectator_view(&mut view).is_none());
}

#[test]
fn final_seat_views_unzip_without_pre_clone() {
    let final_seats = vec![
        (0usize, json!({"seat":0,"spectatorView":{"ok":true}})),
        (1usize, json!({"seat":1,"hole":[7]})),
    ];
    let (seats, views): (Vec<usize>, Vec<Value>) = final_seats.into_iter().unzip();
    assert_eq!(seats, [0, 1]);
    assert_eq!(views[0]["spectatorView"]["ok"], true);
    assert_eq!(views[1]["hole"], json!([7]));
    let rebuilt: Vec<_> = seats.into_iter().zip(views).collect();
    assert_eq!(rebuilt[0].0, 0);
    assert_eq!(rebuilt[1].1["hole"], json!([7]));
}

#[test]
fn auth_protocol_requires_exact_one() {
    assert!(auth_protocol(Some(1)));
    assert!(!auth_protocol(None));
    assert!(!auth_protocol(Some(0)));
    assert!(!auth_protocol(Some(2)));
}

#[test]
fn release_wire_schema_is_protobuf_only_json_needs_allowlist() {
    assert_eq!(release_protocols(true, true), (true, false));
    assert_eq!(release_protocols(true, false), (true, false));
    assert_eq!(release_protocols(false, true), (false, true));
    assert_eq!(release_protocols(false, false), (false, false));
}

#[test]
fn websocket_offer_matrix_and_missing_release() {
    let schema = Some(json!({"Input":{},"View":{}}));
    // wireSchema release: protobuf-only, even if client also offers JSON and game is allowlisted.
    let both = negotiate_websocket(true, true, Some(schema.clone()), true).unwrap();
    assert_eq!(both.protocols, &[arena_wire::PROTOBUF][..]);
    assert!(both.schema.is_some());
    assert_eq!(
        negotiate_websocket(true, false, Some(schema.clone()), true)
            .unwrap()
            .protocols,
        &[arena_wire::PROTOBUF][..]
    );
    assert!(negotiate_websocket(false, true, Some(schema), true).is_none());

    // No wireSchema: JSON only when allowlisted.
    let json_release = negotiate_websocket(true, true, Some(None), true).unwrap();
    assert_eq!(json_release.protocols, &[arena_wire::JSON][..]);
    assert!(json_release.schema.is_none());
    assert_eq!(
        negotiate_websocket(false, true, Some(None), true)
            .unwrap()
            .protocols,
        &[arena_wire::JSON][..]
    );
    assert!(negotiate_websocket(true, false, Some(None), true).is_none());
    assert!(negotiate_websocket(true, true, Some(None), false).is_none());
    assert!(negotiate_websocket(false, true, Some(None), false).is_none());

    // Missing match/release rejects every offer, including JSON-only.
    assert!(negotiate_websocket(true, true, None, true).is_none());
    assert!(negotiate_websocket(false, true, None, true).is_none());
    assert!(negotiate_websocket(true, false, None, true).is_none());
    assert!(negotiate_websocket(false, false, None, true).is_none());
}

fn state_message(id: Uuid, tick: i64, ack: i64, mut view: Value) -> Value {
    // The worker routes this projection separately. In Pong it duplicates
    // the entire board on every snapshot for the first player.
    if let Some(fields) = view.as_object_mut() {
        fields.remove("spectatorView");
    }
    json!({"type":"state","matchId":id,"tick":tick,"ack":ack,"processedAck":ack,"view":view})
}
async fn maintenance(weak: Weak<Inner>) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let Some(inner) = weak.upgrade() else { break };
        let s = Service(inner);
        let ids:Result<Vec<Uuid>,_>=sqlx::query_scalar("SELECT id FROM dg_match.match_sessions m WHERE (phase='running' AND lease_until<=now()) OR (phase='reserved' AND EXISTS(SELECT 1 FROM dg_match.match_leaves WHERE match_id=m.id)) ORDER BY created_at LIMIT 256")
            .fetch_all(&s.0.pool).await;
        if let Ok(ids) = ids {
            for id in ids {
                let _ = s.worker(id).await;
            }
        }
    }
}
async fn delivery(weak: Weak<Inner>, ranked: bool) {
    // Table names and endpoint suffixes are constants chosen here, never user input.
    let table = if ranked {
        "dg_match.platform_result_outbox"
    } else {
        "dg_match.match_result_outbox"
    };
    let claim = format!(
        "WITH candidate AS (SELECT match_id FROM {table} WHERE delivered_at IS NULL AND next_try<=now() ORDER BY next_try LIMIT 1 FOR UPDATE SKIP LOCKED) UPDATE {table} o SET attempts=attempts+1,next_try=now()+make_interval(secs=>GREATEST(6,LEAST(60,2^LEAST(attempts+1,6)))::double precision) FROM candidate c WHERE o.match_id=c.match_id RETURNING o.match_id,o.payload"
    );
    let ack =
        format!("UPDATE {table} SET delivered_at=now() WHERE match_id=$1 AND delivered_at IS NULL");
    loop {
        let Some(inner) = weak.upgrade() else { break };
        let pending: Result<Option<(Uuid, Value)>, _> =
            sqlx::query_as(&claim).fetch_optional(&inner.pool).await;
        if let Ok(Some((id, payload))) = pending {
            let (base, key, path) = if ranked {
                let Some((url, key)) = &inner.ranked_sink else {
                    return;
                };
                (url, key, "result")
            } else {
                (&inner.club_url, &inner.ticket_key, "finish")
            };
            let Ok(body) = control::encode(&payload) else {
                drop(inner);
                tokio::time::sleep(Duration::from_millis(300)).await;
                continue;
            };
            let response = inner
                .http
                .post(format!("{base}/internal/matches/{id}/{path}"))
                .bearer_auth(key)
                .header(axum::http::header::CONTENT_TYPE, control::MSGPACK)
                .header(axum::http::header::ACCEPT, control::MSGPACK)
                .body(body)
                .send()
                .await;
            if response.is_ok_and(|r| r.status().is_success()) {
                let _ = sqlx::query(&ack).bind(id).execute(&inner.pool).await;
            }
        } else {
            drop(inner);
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}
// Every actor gets a fresh fence, even if this process already ran this match.
// A paused worker cannot overwrite its successor's checkpoint or send its result.
async fn acquire(s: &Service, id: Uuid, owner: Uuid) -> Result<Option<(MatchRow, Instant)>> {
    let mut tx = s.0.pool.begin().await?;
    let row:Option<MatchRow>=sqlx::query_as("SELECT * FROM dg_match.match_sessions WHERE id=$1 AND (phase='reserved' OR (phase='running' AND lease_until<=clock_timestamp())) FOR UPDATE")
        .bind(id).fetch_optional(&mut *tx).await?;
    let sent = Instant::now();
    if row.is_some() {
        sqlx::query("UPDATE dg_match.match_sessions SET phase='running',owner=$2,lease_until=clock_timestamp()+make_interval(secs=>$3) WHERE id=$1")
            .bind(id).bind(owner).bind(LEASE_SECS as f64).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(row.map(|r| (r, sent)))
}

type Peers = Vec<Option<Peer>>;

/// Pull the public projection out of a seat view so fanout can move it (clone only
/// when several watchers need a copy). Private fields stay on the seat value.
fn take_spectator_view(view: &mut Value) -> Option<Value> {
    view.as_object_mut()?.remove("spectatorView")
}

fn fanout_state(
    targets: &[mpsc::Sender<Frame>],
    tick: i64,
    ack: i64,
    processed: i64,
    latest_ack: u32,
    view: Value,
    lease: Option<&Lease>,
) {
    let Some((last, rest)) = targets.split_last() else {
        return;
    };
    for tx in rest {
        let _ = tx.try_send(Frame::State {
            tick,
            ack,
            processed,
            latest_ack,
            view: view.clone(),
            lease: lease.cloned(),
        });
    }
    let _ = last.try_send(Frame::State {
        tick,
        ack,
        processed,
        latest_ack,
        view,
        lease: lease.cloned(),
    });
}

fn fanout_json<'a>(targets: impl Iterator<Item = &'a mpsc::Sender<Frame>>, event: Value) {
    let mut targets = targets.peekable();
    while let Some(tx) = targets.next() {
        if targets.peek().is_none() {
            let _ = tx.try_send(Frame::Json(event));
            break;
        }
        if let Ok(slot) = tx.try_reserve() {
            slot.send(Frame::Json(event.clone()));
        }
    }
}

fn distribute(
    watchers: &[mpsc::Sender<Frame>],
    peers: &Peers,
    tick: i64,
    ack: &[i64],
    processed: &[i64],
    views: impl IntoIterator<Item = (usize, Value)>,
    lease: Option<&Lease>,
) {
    for (seat, mut view) in views {
        // Watchers only need the public projection; take it once instead of
        // cloning out of the seat-0 view for every observer.
        if seat == 0
            && !watchers.is_empty()
            && let Some(public) = take_spectator_view(&mut view)
        {
            fanout_state(watchers, tick, 0, 0, 0, public, lease);
        }
        if let Some(peer) = &peers[seat] {
            let _ = peer.tx.try_send(Frame::State {
                tick,
                ack: ack[seat],
                processed: processed[seat],
                latest_ack: peer.sampled,
                view,
                lease: lease.cloned(),
            });
        }
    }
}
#[test]
fn snapshot_cadence_has_no_drift() {
    for (hz, rate) in [(60, 20), (60, 17), (30, 60), (1, 1), (60, 0)] {
        let count = (1..=i64::from(hz) * 60)
            .filter(|&tick| snapshot_tick(tick, hz, rate))
            .count();
        assert_eq!(count, hz.min(rate) as usize * 60);
    }
}

async fn run_worker(
    s: &Service,
    id: Uuid,
    owner: Uuid,
    mut rx: mpsc::Receiver<Command>,
) -> Result<()> {
    let service = s.clone();
    let acquisition =
        s.0.registry
            .writes()
            .try_submit(async move { acquire(&service, id, owner).await })?;
    let Some((mut r, acquired_at)) = acquisition.await?? else {
        return Ok(());
    };
    let n = r.seats as usize;
    let mut housekeeping = Housekeeping::start(
        s.0.pool.clone(),
        id,
        owner,
        n,
        acquired_at,
        s.0.leave_slots.clone(),
    );
    let lease = housekeeping.lease();
    let writes = MatchWrites::new(s.0.pool.clone(), id, owner, lease.clone());
    housekeeping.ensure_owned()?;
    let recovering = r.phase == "running";
    if recovering
        && (r.recovery == "abort"
            || (r.checkpoint.is_none() && (r.tick > 0 || r.acknowledged.iter().any(|a| *a > 0))))
    {
        writes
            .finish(&r, "aborted", "host_restart", None, &[])
            .await??;
        return Ok(());
    }
    // Slow artifact IO is retriable and may include cold compilation. Keep the
    // lease alive while loading; a failed download cannot invalidate a saved game.
    let prepare = async {
        let release = s.0.registry.release(&r.release_id).await?;
        let compiled = s.0.registry.compiled(&release).await?;
        let map = s.0.registry.map(&release, r.map_id.as_deref()).await?;
        Ok::<_, anyhow::Error>((
            compiled,
            map,
            release.manifest.tick_hz,
            release.manifest.snapshot_hz,
            release.manifest.saving,
        ))
    };
    let loaded = tokio::select! {
        biased;
        _ = housekeeping.until_lost() => anyhow::bail!("match ownership lost while loading"),
        loaded = prepare => loaded,
    };
    let (compiled, map, hz, snap_hz, saving) = match loaded {
        Ok(ok) => ok,
        Err(e) => {
            let pool = s.0.pool.clone();
            let phase = r.phase.clone();
            let release = s.0.registry.writes().try_submit(async move {
                sqlx::query("UPDATE dg_match.match_sessions SET phase=$3,owner=NULL,lease_until=CASE WHEN $3='running' THEN clock_timestamp()+interval '1 second' END WHERE id=$1 AND owner=$2 AND lease_until>clock_timestamp()")
                    .bind(id).bind(owner).bind(phase).execute(&pool).await
            })?;
            release.await??;
            return Err(e.context("load immutable match release"));
        }
    };
    let config = json!({"matchId":id,"gameId":r.game_id,"release":r.release_id,"mapId":r.map_id,"seed":r.seed,"players":r.seats,"config":r.config});
    let checkpoint = r.checkpoint.take();
    let init = s.0.simulations.open(id.as_u64_pair().1, move || {
        let mut instance = compiled.instantiate()?;
        instance.set_map(map);
        instance.init(&config)?;
        if let Some(bytes) = checkpoint {
            instance.restore(&bytes)?;
        }
        Ok::<_, anyhow::Error>(instance)
    });
    let initialized = tokio::select! {
        biased;
        _ = housekeeping.until_lost() => anyhow::bail!("match ownership lost during initialization"),
        initialized = init => initialized,
    };
    housekeeping.ensure_owned()?;
    let mut simulation = match initialized {
        Ok(i) => i,
        Err(e) => {
            writes
                .finish(&r, "aborted", "runtime_error", None, &[])
                .await??;
            return Err(e);
        }
    };
    let mut peers: Peers = (0..n).map(|_| None).collect();
    let mut voice = if r.ranked {
        rtc::Reporter::start(&s.0.control, id, lease.clone())
    } else {
        None
    };
    let mut watchers: Vec<mpsc::Sender<Frame>> = Vec::new();
    let mut absent = vec![Instant::now(); n];
    let mut started = false;
    let checkpoints = r.recovery == "checkpoint";
    // Reused across ticks: avoid fresh Vec allocs on the hot path. Outgoing
    // batches for step() are drained via append so these keep their capacity.
    let mut events = Vec::new();
    let mut wanted = Vec::with_capacity(n);
    let mut commands = Vec::with_capacity(64);
    if recovering {
        for seat in 0..n {
            events.push(json!({"type":"presence","seat":seat,"online":false}));
        }
    }
    let bot = r.config["botSeat"]
        .as_u64()
        .map(|i| i as usize)
        .filter(|i| *i < n);
    if let Some(seat) = bot {
        events.push(json!({"type":"presence","seat":seat,"online":true}));
    }
    let mut send_view = true;
    let mut pending_ack = r.acknowledged.clone();
    let mut tick_timer = tokio::time::interval(Duration::from_secs_f64(1. / (hz.max(1) as f64)));
    tick_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut realtime = hz > 0;
    let mut wake: Option<tokio::time::Instant> = None;
    let mut grace_timer = tokio::time::interval(Duration::from_millis(400));
    grace_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_checkpoint = Instant::now();
    let policy = if !checkpoints {
        Saving::None
    } else if r.ranked {
        Saving::Strict
    } else {
        saving.unwrap_or(if hz >= 10 && snap_hz >= 10 {
            Saving::Periodic { interval_ms: 250 }
        } else {
            Saving::OnTurn
        })
    };
    let live = policy.streams();
    let mut captured = r.acknowledged.clone();
    let mut durable = r.acknowledged.clone();
    let mut flush_on_pause = false;
    let mut saves = Checkpoints::default();
    let mut timed = Instant::now();
    let clock_anchor = timed;
    let initial_clock_us = r.clock_us;
    let mut first_view = true;
    let mut abandon_sent = false;
    let mut leaves_sent = 0u32;
    let (outcome, final_seats) = loop {
        let mut ticked = false;
        let mut check_grace = false;
        commands.clear();
        if events.is_empty() && !send_view && !flush_on_pause {
            tokio::select! {
                cmd=rx.recv()=>if let Some(cmd)=cmd{commands.push(cmd)}else{return Ok(())},
                _=async {if let Some(at)=wake {tokio::time::sleep_until(at).await}else{std::future::pending::<()>().await}}=>{
                    wake=None;
                    events.push(json!({"type":"timer"}));
                    send_view=true;
                },
                scheduled=tick_timer.tick(),if realtime=>{ticked=true;s.0.metrics.delay(tokio::time::Instant::now().saturating_duration_since(scheduled),Duration::from_secs_f64(1./hz as f64));},
                _=grace_timer.tick()=>check_grace=true,
                change=housekeeping.changed()=>change?,
                committed=saves.committed(&writes)=>{
                    let saved = committed?;
                    housekeeping.ensure_owned()?;
                    if live {
                        durable = saved.acknowledged;
                        if !realtime || snap_hz < 10 { send_view = true; }
                    } else {
                        distribute(&watchers,&peers, saved.tick, &saved.acknowledged, &saved.acknowledged, saved.views, Some(&lease));
                    }
                }
            }
        }
        housekeeping.ensure_owned()?;
        while commands.len() < 64 {
            match rx.try_recv() {
                Ok(c) => commands.push(c),
                Err(_) => break,
            }
        }
        for cmd in commands.drain(..) {
            match cmd {
                Command::Watch { tx } => {
                    watchers.retain(|w| !w.is_closed());
                    if watchers.len() < 32 {
                        watchers.push(tx);
                        send_view = true;
                    } else {
                        let _ = tx.try_send(Frame::Close(1013, "spectator capacity"));
                    }
                }
                Command::React {
                    seat,
                    connection,
                    event,
                    team_only,
                } if peers[seat]
                    .as_ref()
                    .is_some_and(|p| p.connection == connection) =>
                {
                    let team = |i: usize| r.config["teams"][i].as_u64();
                    let targets = peers
                        .iter()
                        .enumerate()
                        .filter_map(|(i, p)| {
                            let peer = p.as_ref()?;
                            (!team_only || (team(seat).is_some() && team(seat) == team(i)))
                                .then_some(&peer.tx)
                        });
                    fanout_json(targets.chain(watchers.iter().take(if team_only { 0 } else { watchers.len() })), event);
                }
                Command::Attach { seat, peer } => {
                    if let Some(old) = peers[seat].replace(peer) {
                        let _ = old.tx.try_send(Frame::Close(4409, "seat replaced"));
                    } else {
                        events.push(json!({"type":"presence","seat":seat,"online":true}));
                    }
                    started |= peers
                        .iter()
                        .enumerate()
                        .all(|(i, p)| Some(i) == bot || p.is_some());
                    if let Some(reporter) = &mut voice {
                        reporter.update(&peers);
                    }
                    send_view = true;
                }
                Command::Detach { seat, connection }
                    if peers[seat]
                        .as_ref()
                        .is_some_and(|p| p.connection == connection) =>
                {
                    peers[seat] = None;
                    if let Some(reporter) = &mut voice {
                        reporter.update(&peers);
                    }
                    absent[seat] = Instant::now();
                    events.push(json!({"type":"presence","seat":seat,"online":false}));
                }
                Command::Input {
                    seat,
                    connection,
                    seq,
                    payload,
                } if peers[seat]
                    .as_ref()
                    .is_some_and(|p| p.connection == connection) =>
                {
                    let expected = pending_ack[seat] + 1;
                    let seq = seq.unwrap_or(expected);
                    if seq == expected {
                        pending_ack[seat] = seq;
                        events
                            .push(json!({"type":"input","seat":seat,"seq":seq,"payload":payload}));
                    } else if seq > expected {
                        let _ = peers[seat].as_ref().unwrap().tx.try_send(Frame::Json(
                            json!({"type":"error","code":"sequence_gap","expectedSeq":expected}),
                        ));
                    }
                    if !realtime {
                        send_view = true;
                    }
                }
                Command::Leave { seat, connection }
                    if peers[seat]
                        .as_ref()
                        .is_some_and(|p| p.connection == connection) =>
                {
                    let bit = 1u32 << seat;
                    if leaves_sent & bit == 0 {
                        leaves_sent |= bit;
                        events.push(json!({"type":"leave","seat":seat}));
                    }
                }
                _ => {}
            }
        }
        let unseen = housekeeping.leaves() & !leaves_sent;
        if unseen != 0 {
            leaves_sent |= unseen;
            for seat in 0..n {
                if unseen & (1u32 << seat) != 0 {
                    events.push(json!({"type":"leave","seat":seat}));
                }
            }
        }
        if check_grace {
            if let Some(reporter) = &mut voice {
                reporter.update(&peers);
            }
            let grace = if started {
                Duration::from_secs(25)
            } else {
                GRACE
            };
            if !abandon_sent
                && peers
                    .iter()
                    .enumerate()
                    .any(|(i, p)| Some(i) != bot && p.is_none() && absent[i].elapsed() > grace)
            {
                abandon_sent = true;
                events.push(json!({"type":"abandon"}));
            }
        }
        // Datagram positions belong to this connection only. Sample at most once per
        // tick, without touching the replay/checkpoint sequence for reliable commands.
        if ticked {
            for (seat, peer) in peers.iter_mut().enumerate() {
                if let Some(peer) = peer
                    && let Some((seq, payload)) = peer.latest.as_mut().and_then(latest::Subscriber::take)
                {
                    peer.sampled = seq;
                    events.push(json!({"type":"input","seat":seat,"sampleSeq":seq,"payload":payload}));
                }
            }
        }
        // For a realtime game, inputs and presence can be applied immediately
        // with zero elapsed time. Fixed simulation time advances only on timer ticks.
        let changed = !events.is_empty();
        let dt = if ticked && hz > 0 {
            (((r.tick + 1) * 1_000_000 / hz as i64) - (r.tick * 1_000_000 / hz as i64)) as u32
        } else if !realtime && changed {
            timed.elapsed().as_micros().min(u32::MAX as u128) as u32
        } else {
            0
        };
        if ticked || (!realtime && changed) {
            r.tick += 1;
            timed = Instant::now();
        }
        let tick::Decision {
            advance,
            show,
            save,
        } = tick::decide(tick::DecisionArgs {
            changed,
            ticked,
            send_view,
            first_view,
            flush_on_pause,
            checkpoints,
            live,
            realtime,
            tick: r.tick,
            hz,
            snap_hz,
            policy,
            since_checkpoint: last_checkpoint.elapsed(),
            pending_with_view: send_view && saves.pending(),
            pending_ack: &pending_ack,
            captured_ack: &captured,
        });
        if advance {
            // Fixed dt drives physics; absolute match time (timers/deadlines)
            // follows monotonic elapsed time even when the scheduler skips ticks.
            r.clock_us = initial_clock_us
                .saturating_add(clock_anchor.elapsed().as_micros().min(i64::MAX as u128) as i64);
        }
        flush_on_pause = false;
        if !advance && !show && !save {
            continue;
        }
        wanted.clear();
        if show {
            wanted.extend(peers.iter().enumerate().filter_map(|(i, p)| {
                (p.is_some() || (i == 0 && !watchers.is_empty())).then_some(i)
            }));
        }
        let step = simulation.step(
            s.0.metrics.clone(),
            { let owner=lease.clone(); move || owner.is_valid() },
            r.clock_us,
            dt,
            std::mem::take(&mut events),
            advance,
            wanted,
            n,
            save,
            checkpoints,
        )
        .await;
        housekeeping.ensure_owned()?;
        let step = match step {
            Ok(step) => step,
            Err(e) => break (Err(e), Vec::new()),
        };
        events = step.event_buffer;
        wanted = step.seat_buffer;
        if let Some(schedule) = step.schedule {
            let active = schedule.realtime && hz > 0;
            if active && !realtime {
                tick_timer.reset();
            }
            if live && realtime && !active && step.checkpoint.is_none() {
                flush_on_pause = true;
                send_view = true;
            }
            if realtime && !active && !show {
                send_view = true;
            }
            realtime = active;
            // Bound overdue or malicious timer requests to at most 100 wakes per second.
            wake = schedule.wake_at_ms.map(|ms| {
                let elapsed =
                    clock_anchor.elapsed().as_millis() as u64 + initial_clock_us as u64 / 1000;
                tokio::time::Instant::now()
                    + Duration::from_millis(ms.saturating_sub(elapsed).clamp(10, 86_400_000))
            });
        }
        r.acknowledged.clone_from(&pending_ack);
        if let Some(result) = step.outcome {
            break (Ok(Some(result)), step.views);
        }
        if abandon_sent {
            break (Ok(None), Vec::new());
        }
        let mut views = step.views;
        if live && show {
            distribute(
                &watchers,
                &peers,
                r.tick,
                &durable,
                &r.acknowledged,
                std::mem::take(&mut views),
                Some(&lease),
            );
        }
        if let Some(bytes) = step.checkpoint {
            captured.clone_from(&r.acknowledged);
            saves.submit(
                &writes,
                Checkpoint {
                    snapshot: Snapshot {
                        tick: r.tick,
                        clock: r.clock_us,
                        acknowledged: r.acknowledged.clone(),
                        views,
                    },
                    bytes,
                },
            );
            last_checkpoint = Instant::now();
        } else if !live && show && !saves.pending() {
            distribute(
                &watchers,
                &peers,
                r.tick,
                &r.acknowledged,
                &r.acknowledged,
                views,
                Some(&lease),
            );
        }
        if show {
            first_view = false;
            send_view = false;
        }
    };

    // Simulation has ended. Finish only after all earlier checkpoint writes, then
    // use the commit receipt to publish the durable result to connected seats.
    saves.drain(&writes).await?;
    let (status, reason, result) = match &outcome {
        Ok(Some(result)) => {
            let reason = result
                .get("reason")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty() && s.len() <= 128)
                .unwrap_or("completed");
            ("finished", reason, Some(result))
        }
        Ok(None) => ("aborted", "abandoned", None),
        Err(_) => ("aborted", "runtime_error", None),
    };
    drop(voice);
    // finish() clones views into the durable commit synchronously; redistribute
    // the same values afterward instead of cloning a second full seat set here.
    let (seats, views): (Vec<usize>, Vec<Value>) = final_seats.into_iter().unzip();
    let committed = writes.finish(&r, status, reason, result, &views);
    let message = committed.await??;
    distribute(
        &watchers,
        &peers,
        r.tick,
        &r.acknowledged,
        &r.acknowledged,
        seats.into_iter().zip(views),
        None,
    );
    for tx in &watchers {
        let _ = tx.try_send(Frame::Json(
            json!({"type":"finished","matchId":id,"status":status}),
        ));
    }
    let seated: Vec<_> = peers.iter().flatten().collect();
    if let Some((last, rest)) = seated.split_last() {
        for peer in rest {
            let _ = peer.tx.try_send(Frame::Json(message.clone()));
            if result.is_some() {
                let _ = peer.tx.try_send(Frame::Close(1000, "match ended"));
            }
        }
        let _ = last.tx.try_send(Frame::Json(message));
        if result.is_some() {
            let _ = last.tx.try_send(Frame::Close(1000, "match ended"));
        }
    }
    outcome
        .map(|_| ())
        .map_err(|e| e.context("rules component failed"))
}

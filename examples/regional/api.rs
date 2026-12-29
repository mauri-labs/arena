//! Authenticated loopback operator controls for the isolated regional master.
//! Mutations persist scoped state, then publish. Public directory JSON is
//! optional, presigned, and stripped of operator fields and secrets.

#[path = "stream.rs"]
mod stream;

#[path = "../community_supervisor.rs"]
mod community_supervisor;

#[path = "community_bridge.rs"]
mod community_bridge;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use community_bridge::{CommunityRuntime, WorkerBody};
use mauri_match_service::regional::{
    authority::LeaseCoordinator, ArenaTier, AuthorityCoordinator, BackupTransfer, CommunityConsent,
    EventBus, FileScopedStore, HostId, HostRecord, HostRegistry, JournalCheckpoint, LatencyAllocator,
    OwnerLease, PlacementRequest, RegionalConfig, RegionalError, ResourceQuotas, RoomId, RoomPhase,
    RoomSnapshot, ScopeId, ScopedEnvelope, ScopedStore, Subject, SubjectChannel,
    commit_then_publish, now_unix_ms, open_room, trust::GrantVerifier,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs,
    io::Read,
    net::{IpAddr, SocketAddr},
    path::{Path as FsPath, PathBuf},
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex, Semaphore};
use tokio::task::AbortHandle;

const ENV_PUBLIC_MANIFEST: &str = "MAURI_REGIONAL_PUBLIC_MANIFEST";
const ENV_PUBLIC_SIGNATURE: &str = "MAURI_REGIONAL_PUBLIC_SIGNATURE";
const ENV_LEASE_MS: &str = "MAURI_REGIONAL_LEASE_MS";
const OPERATOR_HEADER: &str = "X-Operator-Key";
const SIGNATURE_HEADER: HeaderName = HeaderName::from_static("x-mauri-regional-signature");
const MAX_BODY: usize = 16 * 1024;
const MAX_INFLIGHT: usize = 32;
const MAX_STREAMS: usize = 32;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_PUBLIC_ENDPOINTS: usize = 32;
const MAX_PUBLIC_ENDPOINT: usize = 256;
const MAX_PUBLIC_SIGNATURE: usize = 256;
const RELEASE_HEX_LEN: usize = 64;

pub struct AppState {
    config: RegionalConfig,
    store: Arc<FileScopedStore>,
    bus: SharedBus,
    registry: HostRegistry,
    leases: LeaseCoordinator,
    verifier: GrantVerifier,
    mutations: Mutex<()>,
    inflight: Arc<Semaphore>,
    streams: Arc<Semaphore>,
    timers: Mutex<HashMap<RoomId, AbortHandle>>,
    public: Mutex<Option<PublicDirectory>>,
    community: CommunityRuntime,
}

#[derive(Clone)]
struct SharedBus(Arc<dyn EventBus>);

#[async_trait::async_trait]
impl EventBus for SharedBus {
    async fn subscribe(
        &self,
        subject: &Subject,
    ) -> Result<Box<dyn mauri_match_service::regional::Subscription>, RegionalError> {
        self.0.subscribe(subject).await
    }

    async fn publish(
        &self,
        lease: &OwnerLease,
        envelope: &ScopedEnvelope,
        subject: &Subject,
        payload: &[u8],
    ) -> Result<(), RegionalError> {
        self.0.publish(lease, envelope, subject, payload).await
    }
}

#[derive(Clone)]
struct PublicDirectory {
    body: Vec<u8>,
    signature: String,
}

#[derive(Debug)]
struct ApiError(StatusCode, &'static str);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

impl From<RegionalError> for ApiError {
    fn from(err: RegionalError) -> Self {
        let status = match err {
            RegionalError::UnknownGrant
            | RegionalError::MalformedId
            | RegionalError::WrongRoom => StatusCode::NOT_FOUND,
            RegionalError::ConfigMissing | RegionalError::ConfigInvalid => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            RegionalError::BusUnavailable | RegionalError::StoreConflict => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            RegionalError::RoomLimit
            | RegionalError::QuotaExceeded
            | RegionalError::DuplicateHost
            | RegionalError::DuplicateResult => StatusCode::CONFLICT,
            RegionalError::ExpiredGrant
            | RegionalError::RevokedGrant
            | RegionalError::LeaseExpired
            | RegionalError::ConsentRevoked
            | RegionalError::GenerationFence
            | RegionalError::NotOwner
            | RegionalError::StaleEnvelope => StatusCode::CONFLICT,
            _ => StatusCode::BAD_REQUEST,
        };
        Self(status, err.code())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeBody {
    #[serde(default)]
    at_unix_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsentBody {
    consent: CommunityConsent,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicManifest {
    scope: String,
    game: String,
    release: String,
    revision: u64,
    expiry: u64,
    endpoints: Vec<String>,
}

impl AppState {
    pub async fn boot(
        config: RegionalConfig,
        store: Arc<FileScopedStore>,
        bus: Arc<dyn EventBus>,
    ) -> Result<Arc<Self>, RegionalError> {
        let bus = SharedBus(bus);
        let verifier = GrantVerifier::new(config.issuer_key.as_bytes())?;
        let _trust = mauri_match_service::regional::trust::ResultTrustValidator::new(
            config.issuer.clone(),
            config.scope.clone(),
        );
        let state = Arc::new(Self {
            leases: lease_coordinator(store.clone())?,
            registry: HostRegistry::new(),
            mutations: Mutex::new(()),
            inflight: Arc::new(Semaphore::new(MAX_INFLIGHT)),
            streams: Arc::new(Semaphore::new(MAX_STREAMS)),
            timers: Mutex::new(HashMap::new()),
            public: Mutex::new(load_public_directory(&config.scope)?),
            community: CommunityRuntime::from_env()?,
            verifier,
            config,
            store,
            bus,
        });
        state.hydrate().await?;
        Ok(state)
    }

    async fn hydrate(self: &Arc<Self>) -> Result<(), RegionalError> {
        let hosts_dir = self.store.root().join("hosts");
        if hosts_dir.is_dir() {
            for entry in fs::read_dir(&hosts_dir).map_err(|_| RegionalError::StoreConflict)? {
                let entry = entry.map_err(|_| RegionalError::StoreConflict)?;
                let path = entry.path();
                if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                    continue;
                }
                let bytes = fs::read(&path).map_err(|_| RegionalError::StoreConflict)?;
                let mut host: HostRecord =
                    serde_json::from_slice(&bytes).map_err(|_| RegionalError::StoreConflict)?;
                if let Some(consent) = host.consent.as_ref() {
                    if let Some(stored) = self.store.load_consent_record(consent.id.as_str())? {
                        host.consent = Some(stored);
                    }
                }
                if host.validate().is_ok() {
                    let _ = self.registry.register(host);
                }
            }
        }
        let rooms_dir = self.store.root().join("rooms").join(self.config.scope.as_str());
        if rooms_dir.is_dir() {
            for entry in fs::read_dir(&rooms_dir).map_err(|_| RegionalError::StoreConflict)? {
                let entry = entry.map_err(|_| RegionalError::StoreConflict)?;
                let path = entry.path();
                if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                    continue;
                }
                let bytes = fs::read(&path).map_err(|_| RegionalError::StoreConflict)?;
                let snapshot: RoomSnapshot =
                    serde_json::from_slice(&bytes).map_err(|_| RegionalError::StoreConflict)?;
                if snapshot.envelope.scope != self.config.scope {
                    continue;
                }
                if self.registry.operator_record(snapshot.owner).is_ok()
                    && self.registry.operator_record(snapshot.standby).is_ok()
                {
                    let _ = self
                        .registry
                        .bind_room(snapshot.room, snapshot.owner, snapshot.standby);
                }
                if let Some(lease) = self.store.load_lease_record(snapshot.room)? {
                    if lease.validate(now_unix_ms()).is_ok() {
                        self.schedule_lease(lease).await;
                    }
                }
            }
        }
        Ok(())
    }

    async fn schedule_lease(self: &Arc<Self>, lease: OwnerLease) {
        let now = now_unix_ms();
        if lease.expires_unix_ms <= now {
            return;
        }
        let delay = Duration::from_millis(lease.expires_unix_ms.saturating_sub(now));
        let state = Arc::clone(self);
        let room = lease.room;
        let generation = lease.generation;
        let owner = lease.owner;
        let handle = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = state.freeze_expired(room, owner, generation).await;
        });
        let mut timers = self.timers.lock().await;
        if let Some(previous) = timers.insert(room, handle.abort_handle()) {
            previous.abort();
        }
    }

    async fn freeze_expired(
        &self,
        room: RoomId,
        owner: HostId,
        generation: u64,
    ) -> Result<(), RegionalError> {
        let _guard = self.mutations.lock().await;
        let Some(lease) = self.store.load_lease_record(room)? else {
            return Ok(());
        };
        if lease.owner != owner || lease.generation != generation {
            return Ok(());
        }
        if lease.validate(now_unix_ms()).is_ok() {
            return Ok(());
        }
        self.community
            .drop_room(room, RegionalError::LeaseExpired)
            .await;
        let Some(mut snapshot) = self.store.load_room(&self.config.scope, room).await? else {
            return Ok(());
        };
        if snapshot.phase == RoomPhase::Closed || snapshot.phase == RoomPhase::Frozen {
            return Ok(());
        }
        snapshot.phase = RoomPhase::Frozen;
        snapshot.envelope.revision = snapshot.envelope.revision.saturating_add(1);
        if snapshot.envelope.revision == 0 {
            return Err(RegionalError::StoreConflict);
        }
        self.store
            .commit_room(&snapshot.envelope, &snapshot)
            .await?;
        Ok(())
    }

    fn require_scope(&self, scope: &ScopeId) -> Result<(), RegionalError> {
        if scope != &self.config.scope {
            return Err(RegionalError::WrongScope);
        }
        Ok(())
    }

    fn require_issuer_scope(&self, envelope: &ScopedEnvelope) -> Result<(), RegionalError> {
        if envelope.issuer != self.config.issuer {
            return Err(RegionalError::WrongIssuer);
        }
        self.require_scope(&envelope.scope)
    }

    async fn persist_registry_host(&self, host: HostId) -> Result<HostRecord, RegionalError> {
        let record = self.registry.operator_record(host)?;
        if record.validate().is_ok() {
            self.store.commit_host(&record).await?;
        } else if let Some(consent) = &record.consent {
            self.store.commit_consent_record(consent)?;
        }
        Ok(record)
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/bootstrap", get(bootstrap))
        .route("/hosts", post(register_host))
        .route("/hosts/{host}/consent", post(grant_consent))
        .route("/hosts/{host}/consent/revoke", post(revoke_consent))
        .route("/placements", post(place_room))
        .route("/rooms/{room}/snapshot", get(scoped_snapshot))
        .route("/rooms/{room}/events", get(stream::room_events))
        .route("/rooms/{room}/checkpoint", post(commit_checkpoint))
        .route("/rooms/{room}/transfer", post(transfer_standby))
        .route("/rooms/{room}/worker", post(operate_worker))
        .route("/state", get(durable_state))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            bound_request,
        ))
        .with_state(state)
}

async fn bound_request(
    State(state): State<Arc<AppState>>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    let permit = match state.inflight.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            return ApiError(StatusCode::TOO_MANY_REQUESTS, "quota_exceeded").into_response();
        }
    };
    let response = match tokio::time::timeout(REQUEST_TIMEOUT, next.run(request)).await {
        Ok(response) => response,
        Err(_) => ApiError(StatusCode::GATEWAY_TIMEOUT, "lease_expired").into_response(),
    };
    drop(permit);
    response
}

fn operator_ok(state: &AppState, headers: &HeaderMap) -> Result<(), ApiError> {
    let provided = headers
        .get(OPERATOR_HEADER)
        .map(|value| value.as_bytes())
        .unwrap_or_default();
    let expected = state.config.operator_key.as_bytes();
    if provided.len() == expected.len() && bool::from(provided.ct_eq(expected)) {
        Ok(())
    } else {
        Err(ApiError(StatusCode::FORBIDDEN, "forbidden"))
    }
}

fn parse_json<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, ApiError> {
    if bytes.is_empty() || bytes.len() > MAX_BODY {
        return Err(ApiError(StatusCode::PAYLOAD_TOO_LARGE, "malformed_envelope"));
    }
    serde_json::from_slice(bytes).map_err(|_| ApiError(StatusCode::BAD_REQUEST, "malformed_envelope"))
}

async fn bootstrap(State(state): State<Arc<AppState>>) -> Result<Response, ApiError> {
    let public = state
        .public
        .lock()
        .await
        .clone()
        .ok_or(ApiError(StatusCode::NOT_FOUND, "config_missing"))?;
    validate_public_manifest(&public.body, &state.config.scope, now_unix_ms())?;
    validate_signature_hex(&public.signature)?;
    let mut response = Response::new(public.body.clone().into());
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response.headers_mut().insert(
        SIGNATURE_HEADER,
        HeaderValue::from_str(&public.signature)
            .map_err(|_| ApiError(StatusCode::SERVICE_UNAVAILABLE, "config_invalid"))?,
    );
    Ok(response)
}

async fn register_host(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    operator_ok(&state, &headers)?;
    let host: HostRecord = parse_json(&body)?;
    if let Some(consent) = &host.consent {
        state.require_scope(&consent.scope)?;
    }
    let _guard = state.mutations.lock().await;
    state.registry.register(host.clone())?;
    state.store.commit_host(&host).await?;
    Ok(Json(json!({
        "host": host.public_view(),
    })))
}

async fn grant_consent(
    State(state): State<Arc<AppState>>,
    Path(host): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    operator_ok(&state, &headers)?;
    let host = HostId::parse(&host)?;
    let payload: ConsentBody = parse_json(&body)?;
    if payload.consent.host != host {
        return Err(RegionalError::ConsentRequired.into());
    }
    state.require_scope(&payload.consent.scope)?;
    let _guard = state.mutations.lock().await;
    state.registry.grant_consent(payload.consent)?;
    let record = state.persist_registry_host(host).await?;
    Ok(Json(json!({ "host": record.public_view() })))
}

async fn revoke_consent(
    State(state): State<Arc<AppState>>,
    Path(host): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    operator_ok(&state, &headers)?;
    let host = HostId::parse(&host)?;
    let payload: RevokeBody = if body.is_empty() {
        RevokeBody { at_unix_ms: None }
    } else {
        parse_json(&body)?
    };
    let now = now_unix_ms();
    let at = payload.at_unix_ms.unwrap_or(now);
    let _guard = state.mutations.lock().await;
    state.stop_workers_for_host(host, RegionalError::ConsentRevoked).await?;
    let affected = state.registry.revoke_consent(host, at)?;
    let record = state.registry.operator_record(host)?;
    if let Some(consent) = &record.consent {
        state.store.commit_consent_record(consent)?;
    }
    for room in &affected {
        state.fence_after_revoke(*room, now).await?;
    }
    Ok(Json(json!({
        "host": record.public_view(),
        "rooms": affected,
    })))
}

impl AppState {
    async fn fence_after_revoke(&self, room: RoomId, now: u64) -> Result<(), RegionalError> {
        let Some(snapshot) = self.store.load_room(&self.config.scope, room).await? else {
            return Ok(());
        };
        let owner_ok = self
            .registry
            .operator_record(snapshot.owner)
            .ok()
            .and_then(|host| host.validate().ok())
            .is_some();
        if owner_ok {
            return Ok(());
        }
        let Some(checkpoint) = self.store.load_checkpoint_record(room)? else {
            self.freeze_room_now(snapshot).await?;
            return Ok(());
        };
        let Some(lease) = self.store.load_lease_record(room)? else {
            self.freeze_room_now(snapshot).await?;
            return Ok(());
        };
        if lease.validate(now).is_err() {
            self.freeze_room_now(snapshot).await?;
            return Ok(());
        }
        let backup = BackupTransfer {
            room,
            from_generation: lease.generation,
            to_generation: lease.generation.saturating_add(1),
            standby: snapshot.standby,
            checkpoint,
        };
        match self.apply_transfer(snapshot, lease, backup, now).await {
            Ok(next) => {
                self.restart_community_after_revoke(room, &next).await?;
            }
            Err(_) => {
                if let Some(current) = self.store.load_room(&self.config.scope, room).await? {
                    self.freeze_room_now(current).await?;
                }
            }
        }
        Ok(())
    }

    async fn restart_community_after_revoke(
        &self,
        room: RoomId,
        _lease: &OwnerLease,
    ) -> Result<(), RegionalError> {
        if !self.community.enabled() {
            return Ok(());
        }
        let Some(snapshot) = self.store.load_room(&self.config.scope, room).await? else {
            return Ok(());
        };
        if snapshot.tier != ArenaTier::Community {
            return Ok(());
        }
        // Revoke stops workers before transfer, so checkpoint bytes are gone.
        let _ = self
            .fail_closed_community(room, RegionalError::MissingCheckpoint)
            .await;
        Ok(())
    }

    async fn rooms_bound_to_host(&self, host: HostId) -> Result<Vec<RoomId>, RegionalError> {
        let mut rooms = Vec::new();
        for room in self.community.room_ids().await {
            let Some(snapshot) = self.store.load_room(&self.config.scope, room).await? else {
                rooms.push(room);
                continue;
            };
            if snapshot.owner == host {
                rooms.push(room);
            }
        }
        rooms.sort_by_key(|room| room.as_uuid());
        rooms.dedup();
        Ok(rooms)
    }

    async fn stop_workers_for_host(
        &self,
        host: HostId,
        reason: RegionalError,
    ) -> Result<(), RegionalError> {
        let rooms = self.rooms_bound_to_host(host).await?;
        self.community.stop_rooms(&rooms, reason).await;
        Ok(())
    }

    async fn start_community_worker(
        &self,
        snapshot: &RoomSnapshot,
        lease: &OwnerLease,
        request_quotas: &ResourceQuotas,
    ) -> Result<(), RegionalError> {
        if !self.community.enabled() || snapshot.tier != ArenaTier::Community {
            return Ok(());
        }
        self.persist_registry_host(snapshot.owner).await?;
        self.persist_registry_host(snapshot.standby).await?;
        self.community
            .start_room(self.store.as_ref(), snapshot, lease, request_quotas)
            .await
    }

    async fn fail_closed_community(
        &self,
        room: RoomId,
        err: RegionalError,
    ) -> Result<(), RegionalError> {
        self.community.drop_room(room, err.clone()).await;
        if let Some(current) = self.store.load_room(&self.config.scope, room).await? {
            if current.phase != RoomPhase::Frozen && current.phase != RoomPhase::Closed {
                let _ = self.freeze_room_now(current).await;
            }
        }
        Err(err)
    }

    async fn freeze_room_now(&self, mut snapshot: RoomSnapshot) -> Result<(), RegionalError> {
        self.community
            .drop_room(snapshot.room, RegionalError::LeaseExpired)
            .await;
        snapshot.phase = RoomPhase::Frozen;
        snapshot.envelope.revision = snapshot.envelope.revision.saturating_add(1);
        if snapshot.envelope.revision == 0 {
            return Err(RegionalError::StoreConflict);
        }
        if let Some(lease) = self.store.load_lease_record(snapshot.room)? {
            if lease.validate(now_unix_ms()).is_ok()
                && lease.owner == snapshot.owner
                && lease.generation == snapshot.envelope.generation
            {
                match self.publish_snapshot(&lease, &snapshot).await {
                    Ok(()) => return Ok(()),
                    Err(err) => {
                        if let Some(stored) = self.store.load_room(&self.config.scope, snapshot.room).await?
                        {
                            if stored.phase == RoomPhase::Frozen
                                && stored.envelope.revision == snapshot.envelope.revision
                            {
                                return Ok(());
                            }
                        }
                        let _ = err;
                    }
                }
            }
        }
        self.store
            .commit_room(&snapshot.envelope, &snapshot)
            .await
    }

    async fn apply_transfer(
        &self,
        mut snapshot: RoomSnapshot,
        lease: OwnerLease,
        backup: BackupTransfer,
        now: u64,
    ) -> Result<OwnerLease, RegionalError> {
        self.community
            .stop_room(snapshot.room, RegionalError::GenerationFence)
            .await;
        self.store.commit_checkpoint(&backup.checkpoint).await?;
        let next = self.leases.transfer(&lease, &backup).await?;
        let previous_owner = snapshot.owner;
        snapshot.owner = next.owner;
        snapshot.standby = previous_owner;
        if snapshot.owner == snapshot.standby {
            return Err(RegionalError::DuplicateHost);
        }
        snapshot.envelope.generation = next.generation;
        snapshot.envelope.revision = 1;
        snapshot.phase = RoomPhase::Active;
        snapshot.journal_cursor = backup.checkpoint.cursor;
        snapshot.validate(now)?;
        self.registry
            .bind_room(snapshot.room, snapshot.owner, snapshot.standby)?;
        self.publish_snapshot(&next, &snapshot).await?;
        Ok(next)
    }

    async fn publish_snapshot(
        &self,
        lease: &OwnerLease,
        snapshot: &RoomSnapshot,
    ) -> Result<(), RegionalError> {
        let subject = Subject::build(
            &self.config.scope,
            snapshot.room,
            SubjectChannel::Events,
        )?;
        let payload = serde_json::to_vec(snapshot).map_err(|_| RegionalError::MalformedEnvelope)?;
        commit_then_publish(
            self.store.as_ref(),
            &self.bus,
            lease,
            &snapshot.envelope,
            snapshot,
            &subject,
            &payload,
            lease.owner,
            now_unix_ms(),
        )
        .await
    }
}

async fn place_room(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    operator_ok(&state, &headers)?;
    let request: PlacementRequest = parse_json(&body)?;
    let now = now_unix_ms();
    request.envelope.validate(now)?;
    state.require_issuer_scope(&request.envelope)?;
    let _guard = state.mutations.lock().await;
    if state
        .store
        .load_room(&state.config.scope, request.room)
        .await?
        .is_some()
    {
        return Err(RegionalError::StoreConflict.into());
    }
    let decision = LatencyAllocator::allocate(&state.registry, &request, now)?;
    let lease = state
        .leases
        .acquire_lease(decision.room, decision.active, decision.generation)
        .await?;
    state.persist_registry_host(decision.active).await?;
    state.persist_registry_host(decision.standby).await?;
    let snapshot = RoomSnapshot {
        room: decision.room,
        tier: request.tier,
        phase: RoomPhase::Active,
        envelope: request.envelope.clone(),
        owner: decision.active,
        standby: decision.standby,
        latency_group: decision.latency_group.clone(),
        journal_cursor: 0,
    };
    snapshot.validate(now)?;
    state.publish_snapshot(&lease, &snapshot).await?;
    state.schedule_lease(lease.clone()).await;
    if let Err(err) = state
        .start_community_worker(&snapshot, &lease, &request.quotas)
        .await
    {
        let _ = state.fail_closed_community(request.room, err.clone()).await;
        return Err(err.into());
    }
    Ok(Json(json!({
        "placement": decision,
        "snapshot": snapshot,
        "lease": {
            "room": lease.room,
            "owner": lease.owner,
            "generation": lease.generation,
            "expires_unix_ms": lease.expires_unix_ms,
        }
    })))
}

async fn scoped_snapshot(
    State(state): State<Arc<AppState>>,
    Path(room): Path<String>,
    headers: HeaderMap,
) -> Result<Json<RoomSnapshot>, ApiError> {
    operator_ok(&state, &headers)?;
    let room = RoomId::parse(&room)?;
    let subject = Subject::build(&state.config.scope, room, SubjectChannel::Events)?;
    let (_subscription, snapshot) = open_room(
        &state.bus,
        state.store.as_ref(),
        &subject,
        &state.config.scope,
        room,
    )
    .await?;
    let snapshot = snapshot.ok_or(RegionalError::WrongRoom)?;
    if snapshot.envelope.scope != state.config.scope {
        return Err(RegionalError::WrongScope.into());
    }
    snapshot.validate(now_unix_ms())?;
    Ok(Json(snapshot))
}

async fn commit_checkpoint(
    State(state): State<Arc<AppState>>,
    Path(room): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    operator_ok(&state, &headers)?;
    let room = RoomId::parse(&room)?;
    let checkpoint: JournalCheckpoint = parse_json(&body)?;
    if checkpoint.room != room {
        return Err(RegionalError::WrongRoom.into());
    }
    let now = now_unix_ms();
    checkpoint.validate(now)?;
    state.require_issuer_scope(&checkpoint.envelope)?;
    let _guard = state.mutations.lock().await;
    let lease = state
        .store
        .load_lease_record(room)?
        .ok_or(RegionalError::LeaseExpired)?;
    state
        .leases
        .verify_owner(&lease, lease.owner, lease.generation)
        .await?;
    if checkpoint.envelope.generation != lease.generation {
        return Err(RegionalError::GenerationFence.into());
    }
    state.store.commit_checkpoint(&checkpoint).await?;
    if let Some(mut snapshot) = state.store.load_room(&state.config.scope, room).await? {
        snapshot.journal_cursor = checkpoint.cursor;
        snapshot.envelope.revision = snapshot.envelope.revision.saturating_add(1);
        snapshot.validate(now)?;
        state.publish_snapshot(&lease, &snapshot).await?;
    }
    Ok(Json(json!({ "checkpoint": checkpoint })))
}

async fn transfer_standby(
    State(state): State<Arc<AppState>>,
    Path(room): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    operator_ok(&state, &headers)?;
    let room = RoomId::parse(&room)?;
    let mut backup: BackupTransfer = parse_json(&body)?;
    if backup.room != room {
        return Err(RegionalError::WrongRoom.into());
    }
    if backup.checkpoint.room != room {
        return Err(RegionalError::WrongRoom.into());
    }
    let now = now_unix_ms();
    state.require_issuer_scope(&backup.checkpoint.envelope)?;
    let _guard = state.mutations.lock().await;
    let snapshot = state
        .store
        .load_room(&state.config.scope, room)
        .await?
        .ok_or(RegionalError::WrongRoom)?;
    if backup.standby != snapshot.standby {
        return Err(RegionalError::NotOwner.into());
    }
    snapshot.validate(now)?;
    let lease = state
        .store
        .load_lease_record(room)?
        .ok_or(RegionalError::LeaseExpired)?;
    lease.validate(now)?;
    backup.validate(&lease, now)?;
    if backup.from_generation != snapshot.envelope.generation
        || backup.to_generation != backup.from_generation.saturating_add(1)
        || lease.generation != snapshot.envelope.generation
    {
        return Err(RegionalError::GenerationFence.into());
    }
    if backup.checkpoint.cursor < snapshot.journal_cursor {
        return Err(RegionalError::StaleEnvelope.into());
    }
    if backup.checkpoint.envelope.expiry_unix_ms == 0
        || now >= backup.checkpoint.envelope.expiry_unix_ms
    {
        return Err(RegionalError::ExpiredGrant.into());
    }
    let community_live = state.community.enabled() && snapshot.tier == ArenaTier::Community;
    let mut reservation = None;
    let mut saved_handoff = None;
    if community_live {
        if !state.community.has_worker(room).await {
            let _ = state
                .fail_closed_community(room, RegionalError::MissingCheckpoint)
                .await;
            return Err(RegionalError::MissingCheckpoint.into());
        }
        match state.community.stored_reservation(room).await {
            Ok(quotas) => reservation = Some(quotas),
            Err(err) => {
                let _ = state.fail_closed_community(room, err.clone()).await;
                return Err(err.into());
            }
        }
        match state
            .community
            .handoff_live(room, lease.generation, backup.checkpoint.cursor)
            .await
        {
            Ok(Some((saved, config))) => {
                if saved.record.room != room {
                    let _ = state
                        .fail_closed_community(room, RegionalError::WrongRoom)
                        .await;
                    return Err(RegionalError::WrongRoom.into());
                }
                if saved.record.envelope.generation != lease.generation
                    || saved.record.envelope.generation != backup.from_generation
                {
                    let _ = state
                        .fail_closed_community(room, RegionalError::GenerationFence)
                        .await;
                    return Err(RegionalError::GenerationFence.into());
                }
                if saved.record.cursor < snapshot.journal_cursor {
                    let _ = state
                        .fail_closed_community(room, RegionalError::StaleEnvelope)
                        .await;
                    return Err(RegionalError::StaleEnvelope.into());
                }
                if let Err(err) = state.require_issuer_scope(&saved.record.envelope) {
                    let _ = state.fail_closed_community(room, err.clone()).await;
                    return Err(err.into());
                }
                let handed_off_at = now_unix_ms();
                if saved.record.envelope.expiry_unix_ms == 0
                    || handed_off_at >= saved.record.envelope.expiry_unix_ms
                {
                    let _ = state
                        .fail_closed_community(room, RegionalError::ExpiredGrant)
                        .await;
                    return Err(RegionalError::ExpiredGrant.into());
                }
                backup.checkpoint = saved.record.clone();
                if let Err(err) = backup.validate(&lease, handed_off_at) {
                    let _ = state.fail_closed_community(room, err.clone()).await;
                    return Err(err.into());
                }
                saved_handoff = Some((saved, config));
            }
            Ok(None) => {
                let _ = state
                    .fail_closed_community(room, RegionalError::MissingCheckpoint)
                    .await;
                return Err(RegionalError::MissingCheckpoint.into());
            }
            Err(err) => {
                let _ = state.fail_closed_community(room, err.clone()).await;
                return Err(err.into());
            }
        }
    }
    let transfer_now = now_unix_ms();
    let next = match state
        .apply_transfer(snapshot, lease, backup, transfer_now)
        .await
    {
        Ok(next) => next,
        Err(err) => {
            if community_live {
                let _ = state.fail_closed_community(room, err.clone()).await;
            }
            return Err(err.into());
        }
    };
    state.schedule_lease(next.clone()).await;
    let snapshot = state
        .store
        .load_room(&state.config.scope, room)
        .await?
        .ok_or(RegionalError::StoreConflict)?;
    if let Some(quotas) = reservation {
        if let Err(err) = state
            .start_community_worker(&snapshot, &next, &quotas)
            .await
        {
            let _ = state.fail_closed_community(room, err.clone()).await;
            return Err(err.into());
        }
        if let Some((saved, config)) = saved_handoff {
            if let Err(err) = state
                .community
                .init_room(room, next.generation, config)
                .await
            {
                let _ = state.fail_closed_community(room, err.clone()).await;
                return Err(err.into());
            }
            if let Err(err) = state
                .community
                .restore_handoff(state.store.as_ref(), room, next.generation, saved)
                .await
            {
                let _ = state.fail_closed_community(room, err.clone()).await;
                return Err(err.into());
            }
        }
    }
    Ok(Json(json!({
        "lease": {
            "room": next.room,
            "owner": next.owner,
            "generation": next.generation,
            "expires_unix_ms": next.expires_unix_ms,
        },
        "snapshot": snapshot,
    })))
}

async fn operate_worker(
    State(state): State<Arc<AppState>>,
    Path(room): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    operator_ok(&state, &headers)?;
    let room = RoomId::parse(&room)?;
    let payload: WorkerBody = parse_json(&body)?;
    let now = now_unix_ms();
    let _guard = state.mutations.lock().await;
    if !state.community.enabled() {
        return Err(RegionalError::ConfigMissing.into());
    }
    let snapshot = state
        .store
        .load_room(&state.config.scope, room)
        .await?
        .ok_or(RegionalError::WrongRoom)?;
    if snapshot.tier != ArenaTier::Community {
        return Err(RegionalError::UntrustedResult.into());
    }
    if snapshot.phase != RoomPhase::Active {
        state
            .community
            .drop_room(room, RegionalError::LeaseExpired)
            .await;
        return Err(RegionalError::LeaseExpired.into());
    }
    snapshot.validate(now)?;
    let owner = state.registry.operator_record(snapshot.owner)?;
    owner.validate()?;
    let lease = state
        .store
        .load_lease_record(room)?
        .ok_or(RegionalError::LeaseExpired)?;
    if lease.validate(now).is_err() {
        state
            .community
            .drop_room(room, RegionalError::LeaseExpired)
            .await;
        return Err(RegionalError::LeaseExpired.into());
    }
    lease.require_owner(snapshot.owner, payload.generation, now)?;
    if payload.generation != snapshot.envelope.generation {
        return Err(RegionalError::GenerationFence.into());
    }
    let value = state.community.operate(room, payload).await?;
    Ok(Json(json!({ "worker": value })))
}

async fn durable_state(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    operator_ok(&state, &headers)?;
    let _ = &state.verifier;
    let counters = state.store.counters()?;
    let hosts = state.registry.public_hosts()?;
    let pending = state.store.unpublished_events()?;
    let mut rooms = Vec::new();
    let rooms_dir = state
        .store
        .root()
        .join("rooms")
        .join(state.config.scope.as_str());
    if rooms_dir.is_dir() {
        for entry in fs::read_dir(&rooms_dir).map_err(|_| RegionalError::StoreConflict)? {
            let entry = entry.map_err(|_| RegionalError::StoreConflict)?;
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                continue;
            }
            if let Some(snapshot) = state
                .store
                .load_room(
                    &state.config.scope,
                    RoomId::parse(
                        path.file_stem()
                            .and_then(|stem| stem.to_str())
                            .unwrap_or(""),
                    )
                    .unwrap_or_else(|_| RoomId::new(uuid::Uuid::nil())),
                )
                .await?
            {
                if snapshot.envelope.scope == state.config.scope {
                    rooms.push(snapshot);
                }
            }
        }
    }
    rooms.sort_by_key(|snapshot| snapshot.room.as_uuid());
    Ok(Json(json!({
        "scope": state.config.scope,
        "issuer": state.config.issuer,
        "counters": counters,
        "hosts": hosts,
        "rooms": rooms,
        "pending": pending.len(),
        "room_count": state.registry.room_count()?,
    })))
}

fn lease_coordinator(store: Arc<FileScopedStore>) -> Result<LeaseCoordinator, RegionalError> {
    match std::env::var(ENV_LEASE_MS) {
        Ok(value) if value.is_empty() => Err(RegionalError::ConfigInvalid),
        Ok(value) => {
            let millis = value
                .parse::<u64>()
                .map_err(|_| RegionalError::ConfigInvalid)?;
            LeaseCoordinator::with_duration_ms(store, millis)
        }
        Err(std::env::VarError::NotPresent) => Ok(LeaseCoordinator::new(store)),
        Err(_) => Err(RegionalError::ConfigInvalid),
    }
}

fn load_public_directory(scope: &ScopeId) -> Result<Option<PublicDirectory>, RegionalError> {
    let manifest = match std::env::var(ENV_PUBLIC_MANIFEST) {
        Ok(path) if !path.is_empty() => PathBuf::from(path),
        _ => return Ok(None),
    };
    let signature_path = match std::env::var(ENV_PUBLIC_SIGNATURE) {
        Ok(path) if !path.is_empty() => PathBuf::from(path),
        _ => return Ok(None),
    };
    let body = read_bounded_file(&manifest, MAX_BODY)?;
    validate_public_manifest(&body, scope, now_unix_ms())?;
    let signature = read_bounded_file(&signature_path, MAX_PUBLIC_SIGNATURE)?;
    let signature = String::from_utf8(signature).map_err(|_| RegionalError::ConfigInvalid)?;
    let signature = signature.trim_end_matches(['\r', '\n']).to_string();
    validate_signature_hex(&signature)?;
    Ok(Some(PublicDirectory { body, signature }))
}

fn read_bounded_file(path: &FsPath, max: usize) -> Result<Vec<u8>, RegionalError> {
    let metadata = fs::metadata(path).map_err(|_| RegionalError::ConfigInvalid)?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > max as u64 {
        return Err(RegionalError::ConfigInvalid);
    }
    let mut file = fs::File::open(path).map_err(|_| RegionalError::ConfigInvalid)?;
    let mut body = Vec::new();
    body.try_reserve_exact(metadata.len() as usize)
        .map_err(|_| RegionalError::ConfigInvalid)?;
    file.take(max as u64 + 1)
        .read_to_end(&mut body)
        .map_err(|_| RegionalError::ConfigInvalid)?;
    if body.is_empty() || body.len() > max {
        return Err(RegionalError::ConfigInvalid);
    }
    Ok(body)
}

fn validate_signature_hex(signature: &str) -> Result<(), RegionalError> {
    if signature.len() != 128
        || !signature
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(RegionalError::ConfigInvalid);
    }
    Ok(())
}

fn validate_public_manifest(
    body: &[u8],
    scope: &ScopeId,
    now_unix_ms: u64,
) -> Result<PublicManifest, RegionalError> {
    let value: Value = serde_json::from_slice(body).map_err(|_| RegionalError::ConfigInvalid)?;
    reject_secret_fields(&value)?;
    let manifest: PublicManifest =
        serde_json::from_slice(body).map_err(|_| RegionalError::ConfigInvalid)?;
    if manifest.scope != scope.as_str() {
        return Err(RegionalError::WrongScope);
    }
    ScopeId::parse(manifest.scope.clone())?;
    let now_unix_s = now_unix_ms / 1000;
    if manifest.game.is_empty()
        || !is_release_hex(&manifest.release)
        || manifest.revision == 0
        || manifest.expiry == 0
        || now_unix_s >= manifest.expiry
        || manifest.endpoints.is_empty()
        || manifest.endpoints.len() > MAX_PUBLIC_ENDPOINTS
    {
        return Err(RegionalError::ConfigInvalid);
    }
    for endpoint in &manifest.endpoints {
        if endpoint.is_empty()
            || endpoint.len() > MAX_PUBLIC_ENDPOINT
            || endpoint.contains('*')
            || endpoint.contains('>')
            || looks_secret(endpoint)
            || !is_public_directory_origin(endpoint)
        {
            return Err(RegionalError::ConfigInvalid);
        }
    }
    if looks_secret(&manifest.game) {
        return Err(RegionalError::ConfigInvalid);
    }
    Ok(manifest)
}

fn is_release_hex(release: &str) -> bool {
    release.len() == RELEASE_HEX_LEN
        && release
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_public_directory_origin(endpoint: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(endpoint) else {
        return false;
    };
    if url.scheme() != "https" && url.scheme() != "wss" {
        return false;
    }
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    if url.query().is_some() || url.fragment().is_some() {
        return false;
    }
    if url.origin().ascii_serialization() != endpoint {
        return false;
    }
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost")
        || host.ends_with(".localhost")
        || host.ends_with(".local")
    {
        return false;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return is_public_ip(ip);
    }
    host.contains('.') && !looks_secret(host)
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            !(v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || v4.octets()[0] == 0)
        }
        IpAddr::V6(v6) => {
            !(v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || v6.is_unique_local()
                || v6.is_unicast_link_local())
        }
    }
}

fn reject_secret_fields(value: &Value) -> Result<(), RegionalError> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let lowered = key.to_ascii_lowercase();
                if lowered.contains("operator")
                    || lowered.contains("secret")
                    || lowered.contains("private")
                    || lowered.contains("issuer_key")
                    || lowered == "issuer_key"
                    || lowered.contains("password")
                    || lowered.contains("token")
                {
                    return Err(RegionalError::ConfigInvalid);
                }
                reject_secret_fields(child)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                reject_secret_fields(item)?;
            }
        }
        Value::String(text) if looks_secret(text) => return Err(RegionalError::ConfigInvalid),
        _ => {}
    }
    Ok(())
}

fn looks_secret(value: &str) -> bool {
    let lowered = value.to_ascii_lowercase();
    lowered.contains("issuer_key")
        || lowered.contains("operator_key")
        || lowered.contains("private_key")
        || lowered.contains("begin private")
}

#[allow(dead_code)]
fn _loopback_only(addr: SocketAddr) -> bool {
    addr.ip().is_loopback()
}

#[cfg(test)]
mod tests {
    use super::*;
    use mauri_match_service::regional::{
        ArenaTier, Capability, EventBus, Grant, GrantId, HostRecord, IdempotencyKey, IssuerId,
        LatencyGroupId, OfficialResultSubmission, OwnerLease, ResourceQuotas, ResourceUsage,
        ResultTrust, RoomId, RunId, ScopedEnvelope, Subscription,
        trust::ResultTrustValidator,
    };
    use std::sync::Mutex as StdMutex;

    struct MemoryBus {
        issuer: IssuerId,
        scope: ScopeId,
        published: StdMutex<Vec<Vec<u8>>>,
    }

    struct IdleSubscription;

    #[async_trait::async_trait]
    impl Subscription for IdleSubscription {
        async fn next(&mut self) -> Result<Option<Vec<u8>>, RegionalError> {
            Ok(None)
        }
    }

    #[async_trait::async_trait]
    impl EventBus for MemoryBus {
        async fn subscribe(
            &self,
            subject: &Subject,
        ) -> Result<Box<dyn Subscription>, RegionalError> {
            subject.bind_room(subject.room, &self.scope)?;
            Ok(Box::new(IdleSubscription))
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
            if lease.room != subject.room || envelope.generation != lease.generation {
                return Err(RegionalError::GenerationFence);
            }
            subject.bind_room(lease.room, &self.scope)?;
            if payload.is_empty() {
                return Err(RegionalError::MalformedEnvelope);
            }
            self.published
                .lock()
                .map_err(|_| RegionalError::StoreConflict)?
                .push(payload.to_vec());
            Ok(())
        }
    }

    struct Harness {
        _dir: tempfile::TempDir,
        addr: SocketAddr,
        operator: String,
        issuer_key: String,
        scope: ScopeId,
        issuer: IssuerId,
        client: reqwest::Client,
        state: Arc<AppState>,
        _server: tokio::task::JoinHandle<()>,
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

    fn envelope(issuer: &IssuerId, scope: &ScopeId, revision: u64, generation: u64) -> ScopedEnvelope {
        ScopedEnvelope {
            issuer: issuer.clone(),
            scope: scope.clone(),
            run: RunId::parse("run-a").unwrap(),
            revision,
            generation,
            expiry_unix_ms: now_unix_ms().saturating_add(60_000),
        }
    }

    async fn spawn(public: Option<(PublicManifest, String)>) -> Harness {
        let dir = tempfile::tempdir().unwrap();
        let issuer = IssuerId::parse("issuer-a").unwrap();
        let scope = ScopeId::parse("scope-a").unwrap();
        let operator = "local-operator".to_string();
        let issuer_key = "local-issuer".to_string();
        if let Some((manifest, signature)) = &public {
            let manifest_path = dir.path().join("public.json");
            let signature_path = dir.path().join("public.sig");
            fs::write(&manifest_path, serde_json::to_vec(manifest).unwrap()).unwrap();
            fs::write(&signature_path, signature).unwrap();
            // Tests load directory through AppState.public, not process env.
            let _ = (manifest_path, signature_path);
        }
        let config = RegionalConfig::new(
            dir.path().join("data"),
            "nats://127.0.0.1:4222".into(),
            operator.clone(),
            issuer_key.clone(),
            issuer.clone(),
            scope.clone(),
        )
        .unwrap();
        let store = Arc::new(FileScopedStore::open(&config.data_dir).unwrap());
        let bus = Arc::new(MemoryBus {
            issuer: issuer.clone(),
            scope: scope.clone(),
            published: StdMutex::new(Vec::new()),
        });
        let state = AppState::boot(config, store, bus).await.unwrap();
        if let Some((manifest, signature)) = public {
            let body = serde_json::to_vec(&manifest).unwrap();
            validate_public_manifest(&body, &scope, now_unix_ms()).unwrap();
            validate_signature_hex(&signature).unwrap();
            *state.public.lock().await = Some(PublicDirectory { body, signature });
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_state = Arc::clone(&state);
        let server = tokio::spawn(async move {
            axum::serve(listener, router(server_state)).await.unwrap();
        });
        Harness {
            _dir: dir,
            addr,
            operator,
            issuer_key,
            scope,
            issuer,
            client: reqwest::Client::new(),
            state,
            _server: server,
        }
    }

    impl Harness {
        fn url(&self, path: &str) -> String {
            format!("http://{}{path}", self.addr)
        }

        async fn post(&self, path: &str, body: &Value) -> reqwest::Response {
            self.client
                .post(self.url(path))
                .header(OPERATOR_HEADER, &self.operator)
                .json(body)
                .send()
                .await
                .unwrap()
        }
    }

    fn signature_hex() -> String {
        "ab".repeat(64)
    }

    fn release_hex() -> String {
        "cd".repeat(32)
    }

    fn manifest(scope: &str) -> PublicManifest {
        PublicManifest {
            scope: scope.into(),
            game: "duel".into(),
            release: release_hex(),
            revision: 1,
            expiry: now_unix_ms() / 1000 + 60,
            endpoints: vec!["https://regional.example".into()],
        }
    }

    #[tokio::test]
    async fn operator_auth_and_secret_redaction() {
        let harness = spawn(None).await;
        let denied = harness
            .client
            .get(harness.url("/state"))
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let host_id = HostId::parse("550e8400-e29b-41d4-a716-446655440001").unwrap();
        let created = harness
            .post("/hosts", &serde_json::to_value(host(host_id, "10.0.0.8:9")).unwrap())
            .await;
        assert_eq!(created.status(), StatusCode::OK);
        let body = created.text().await.unwrap();
        assert!(!body.contains("10.0.0.8:9"));
        assert!(!body.contains(&harness.operator));
        assert!(!body.contains(&harness.issuer_key));
        let state = harness
            .client
            .get(harness.url("/state"))
            .header(OPERATOR_HEADER, &harness.operator)
            .send()
            .await
            .unwrap();
        assert_eq!(state.status(), StatusCode::OK);
        let text = state.text().await.unwrap();
        assert!(!text.contains(&harness.operator));
        assert!(!text.contains(&harness.issuer_key));
        assert!(!text.contains("10.0.0.8:9"));
    }

    #[tokio::test]
    async fn scoped_isolation_and_placement_snapshot() {
        let harness = spawn(None).await;
        let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440001").unwrap();
        let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440002").unwrap();
        assert_eq!(
            harness
                .post("/hosts", &serde_json::to_value(host(host_a, "127.0.0.1:9")).unwrap())
                .await
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            harness
                .post("/hosts", &serde_json::to_value(host(host_b, "127.0.0.1:10")).unwrap())
                .await
                .status(),
            StatusCode::OK
        );
        let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let mut foreign = envelope(&harness.issuer, &harness.scope, 1, 1);
        foreign.scope = ScopeId::parse("scope-b").unwrap();
        let rejected = harness
            .post(
                "/placements",
                &json!({
                    "room": room,
                    "tier": "dedicated",
                    "latency_group": "lat-a",
                    "quotas": quotas(),
                    "envelope": foreign,
                }),
            )
            .await;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        let placed = harness
            .post(
                "/placements",
                &json!({
                    "room": room,
                    "tier": "dedicated",
                    "latency_group": "lat-a",
                    "quotas": quotas(),
                    "envelope": envelope(&harness.issuer, &harness.scope, 1, 1),
                }),
            )
            .await;
        assert_eq!(placed.status(), StatusCode::OK);
        let snapshot = harness
            .client
            .get(harness.url(&format!("/rooms/{room}/snapshot")))
            .header(OPERATOR_HEADER, &harness.operator)
            .send()
            .await
            .unwrap();
        assert_eq!(snapshot.status(), StatusCode::OK);
        let text = snapshot.text().await.unwrap();
        assert!(!text.contains("127.0.0.1:9"));
        assert!(!text.contains("endpoint"));
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["room"], json!(room));
        assert_ne!(value["owner"], value["standby"]);
    }

    #[tokio::test]
    async fn transfer_and_consent_revoke() {
        let harness = spawn(None).await;
        let host_a = HostId::parse("550e8400-e29b-41d4-a716-446655440011").unwrap();
        let host_b = HostId::parse("550e8400-e29b-41d4-a716-446655440012").unwrap();
        let host_c = HostId::parse("550e8400-e29b-41d4-a716-446655440013").unwrap();
        for (id, endpoint) in [
            (host_a, "127.0.0.1:11"),
            (host_b, "127.0.0.1:12"),
            (host_c, "127.0.0.1:13"),
        ] {
            let mut record = host(id, endpoint);
            record.tier = ArenaTier::Community;
            record.consent = Some(
                CommunityConsent::issue(
                    mauri_match_service::regional::ConsentId::parse(format!(
                        "c-{}",
                        id.as_uuid().as_u128() % 1000
                    ))
                    .unwrap(),
                    id,
                    harness.scope.clone(),
                    1,
                )
                .unwrap(),
            );
            assert_eq!(
                harness
                    .post("/hosts", &serde_json::to_value(record).unwrap())
                    .await
                    .status(),
                StatusCode::OK
            );
        }
        let room = RoomId::parse("550e8400-e29b-41d4-a716-446655440010").unwrap();
        let placed = harness
            .post(
                "/placements",
                &json!({
                    "room": room,
                    "tier": "community",
                    "latency_group": "lat-a",
                    "quotas": quotas(),
                    "envelope": envelope(&harness.issuer, &harness.scope, 1, 1),
                }),
            )
            .await;
        assert_eq!(placed.status(), StatusCode::OK);
        let placed_json: Value = placed.json().await.unwrap();
        let owner = placed_json["snapshot"]["owner"].as_str().unwrap().to_string();
        let standby = placed_json["snapshot"]["standby"].as_str().unwrap().to_string();
        let checkpoint = json!({
            "room": room,
            "envelope": placed_json["snapshot"]["envelope"],
            "cursor": 4,
            "digest_hex": "ab".repeat(32),
        });
        let checked = harness
            .post(&format!("/rooms/{room}/checkpoint"), &checkpoint)
            .await;
        assert_eq!(checked.status(), StatusCode::OK);
        let checked_json: Value = checked.json().await.unwrap();
        let transfer = json!({
            "room": room,
            "from_generation": 1,
            "to_generation": 2,
            "standby": standby,
            "checkpoint": checked_json["checkpoint"],
        });
        let moved = harness
            .post(&format!("/rooms/{room}/transfer"), &transfer)
            .await;
        assert_eq!(moved.status(), StatusCode::OK);
        let moved_json: Value = moved.json().await.unwrap();
        assert_eq!(moved_json["lease"]["generation"], 2);
        assert_eq!(moved_json["snapshot"]["owner"], standby);
        let revoked = harness
            .post(
                &format!("/hosts/{}/consent/revoke", owner),
                &json!({ "at_unix_ms": now_unix_ms() }),
            )
            .await;
        assert_eq!(revoked.status(), StatusCode::OK);
        let revoked_text = revoked.text().await.unwrap();
        assert!(!revoked_text.contains(&harness.operator));
    }

    #[tokio::test]
    async fn bound_body_and_bootstrap_shape() {
        let signature = signature_hex();
        let public = manifest("scope-a");
        let expected = serde_json::to_vec(&public).unwrap();
        let harness = spawn(Some((public, signature.clone()))).await;
        let oversized = vec![b'x'; MAX_BODY + 8];
        let too_big = harness
            .client
            .post(harness.url("/hosts"))
            .header(OPERATOR_HEADER, &harness.operator)
            .header(header::CONTENT_TYPE, "application/json")
            .body(oversized)
            .send()
            .await
            .unwrap();
        assert!(
            too_big.status() == StatusCode::PAYLOAD_TOO_LARGE
                || too_big.status() == StatusCode::BAD_REQUEST
        );
        let bootstrap = harness
            .client
            .get(harness.url("/bootstrap"))
            .send()
            .await
            .unwrap();
        assert_eq!(bootstrap.status(), StatusCode::OK);
        assert_eq!(
            bootstrap
                .headers()
                .get(SIGNATURE_HEADER)
                .unwrap()
                .to_str()
                .unwrap(),
            signature
        );
        let body = bootstrap.bytes().await.unwrap();
        assert_eq!(body.as_ref(), expected.as_slice());
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(!text.contains("operator"));
        assert!(!text.contains("issuer_key"));
        let value: Value = serde_json::from_str(&text).unwrap();
        assert!(value.get("scope").is_some());
        assert!(value.get("game").is_some());
        assert!(value.get("release").is_some());
        assert!(value.get("revision").is_some());
        assert!(value.get("expiry").is_some());
        assert!(value.get("endpoints").is_some());
        let expiry = value["expiry"].as_u64().unwrap();
        assert!(expiry < 10_000_000_000);
        assert_eq!(
            validate_public_manifest(
                format!(
                    r#"{{"scope":"scope-a","game":"duel","release":"{}","revision":1,"expiry":{},"endpoints":["https://regional.example"],"operator_key":"nope"}}"#,
                    release_hex(),
                    now_unix_ms() / 1000 + 60
                )
                .as_bytes(),
                &harness.scope,
                now_unix_ms(),
            ),
            Err(RegionalError::ConfigInvalid)
        );
        assert_eq!(
            validate_signature_hex(&"AB".repeat(64)),
            Err(RegionalError::ConfigInvalid)
        );
        let official = OfficialResultSubmission {
            room: RoomId::parse("550e8400-e29b-41d4-a716-446655440000").unwrap(),
            idempotency_key: IdempotencyKey::parse("idem-1").unwrap(),
            envelope: envelope(&harness.issuer, &harness.scope, 1, 1),
            trust: ResultTrust::TrustedOfficial,
            tier: ArenaTier::Official,
            payload: b"score".to_vec(),
        };
        let trust = ResultTrustValidator::new(harness.issuer.clone(), harness.scope.clone());
        let lease = OwnerLease {
            room: official.room,
            owner: HostId::parse("550e8400-e29b-41d4-a716-446655440001").unwrap(),
            generation: 1,
            expires_unix_ms: now_unix_ms().saturating_add(4_000),
        };
        trust
            .accept_for_ratings(
                &official,
                &official.envelope,
                &lease,
                lease.owner,
                now_unix_ms(),
            )
            .unwrap();
        let grant = Grant {
            id: GrantId::parse("grant-1").unwrap(),
            issuer: harness.issuer.clone(),
            scope: harness.scope.clone(),
            room: official.room,
            capability: Capability::OperatorRegistry,
            expiry_unix_ms: now_unix_ms().saturating_add(60_000),
            revoked: false,
        };
        let verifier = GrantVerifier::new(harness.issuer_key.as_bytes()).unwrap();
        verifier.sign(&grant, &RunId::parse("run-a").unwrap()).unwrap();
    }

    #[tokio::test]
    async fn bootstrap_preserves_signed_bytes_and_rejects_expired_get() {
        let signature = signature_hex();
        let harness = spawn(None).await;
        let expiry = now_unix_ms() / 1000 + 120;
        let body = format!(
            "{{\n  \"endpoints\": [\"wss://play.example\"],\n  \"expiry\": {expiry},\n  \"revision\": 2,\n  \"release\": \"{}\",\n  \"game\": \"duel\",\n  \"scope\": \"scope-a\"\n}}\n",
            release_hex()
        )
        .into_bytes();
        validate_public_manifest(&body, &harness.scope, now_unix_ms()).unwrap();
        *harness.state.public.lock().await = Some(PublicDirectory {
            body: body.clone(),
            signature: signature.clone(),
        });
        let bootstrap = harness
            .client
            .get(harness.url("/bootstrap"))
            .send()
            .await
            .unwrap();
        assert_eq!(bootstrap.status(), StatusCode::OK);
        assert_eq!(
            bootstrap
                .headers()
                .get("x-mauri-regional-signature")
                .unwrap()
                .to_str()
                .unwrap(),
            signature
        );
        assert_eq!(bootstrap.bytes().await.unwrap().as_ref(), body.as_slice());

        let expired = format!(
            r#"{{"scope":"scope-a","game":"duel","release":"{}","revision":1,"expiry":{},"endpoints":["https://regional.example"]}}"#,
            release_hex(),
            now_unix_ms() / 1000
        )
        .into_bytes();
        *harness.state.public.lock().await = Some(PublicDirectory {
            body: expired,
            signature,
        });
        let rejected = harness
            .client
            .get(harness.url("/bootstrap"))
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
        let payload: Value = rejected.json().await.unwrap();
        assert_eq!(payload["error"], "config_invalid");
    }

    #[test]
    fn public_manifest_expiry_seconds_and_origin_rules() {
        let scope = ScopeId::parse("scope-a").unwrap();
        let now = now_unix_ms();
        let good = manifest("scope-a");
        assert!(good.expiry < 10_000_000_000);
        assert!(now >= good.expiry);
        validate_public_manifest(&serde_json::to_vec(&good).unwrap(), &scope, now).unwrap();

        let mut short_release = good.clone();
        short_release.release = "rel-1".into();
        assert_eq!(
            validate_public_manifest(&serde_json::to_vec(&short_release).unwrap(), &scope, now),
            Err(RegionalError::ConfigInvalid)
        );

        let mut upper_release = good.clone();
        upper_release.release = "CD".repeat(32);
        assert_eq!(
            validate_public_manifest(&serde_json::to_vec(&upper_release).unwrap(), &scope, now),
            Err(RegionalError::ConfigInvalid)
        );

        for endpoint in [
            "http://regional.example",
            "https://user:pass@regional.example",
            "https://regional.example?x=1",
            "https://regional.example#frag",
            "https://regional.example/path",
            "https://127.0.0.1",
            "wss://localhost",
        ] {
            let mut bad = good.clone();
            bad.endpoints = vec![endpoint.into()];
            assert_eq!(
                validate_public_manifest(&serde_json::to_vec(&bad).unwrap(), &scope, now),
                Err(RegionalError::ConfigInvalid),
                "{endpoint}"
            );
        }

        let dir = tempfile::tempdir().unwrap();
        let oversized = dir.path().join("too-big.json");
        fs::write(&oversized, vec![b'x'; MAX_BODY + 1]).unwrap();
        assert_eq!(
            read_bounded_file(&oversized, MAX_BODY),
            Err(RegionalError::ConfigInvalid)
        );
        let empty = dir.path().join("empty.json");
        fs::write(&empty, []).unwrap();
        assert_eq!(
            read_bounded_file(&empty, MAX_BODY),
            Err(RegionalError::ConfigInvalid)
        );
    }
}

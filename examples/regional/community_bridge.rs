//! Opt-in local Community worker map for the isolated regional operator.
//! Disabled unless the operator supplies a trusted absolute worker binary and
//! Wasm component. One worker per room; stop happens on the mutation lock.

use super::community_supervisor::{Allocation, Request, SavedCheckpoint, Worker};
use mauri_match_service::regional::{
    ArenaTier, FileScopedStore, OwnerLease, RegionalError, ResourceQuotas, RoomId, RoomPhase,
    RoomSnapshot, ScopedStore, MAX_ROOMS, now_unix_ms,
};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;

const ENV_WORKER: &str = "MAURI_REGIONAL_COMMUNITY_WORKER";
const ENV_WASM: &str = "MAURI_REGIONAL_COMMUNITY_WASM";
const ENV_WASM_SHA256: &str = "MAURI_REGIONAL_COMMUNITY_WASM_SHA256";
const MAX_PATH: usize = 4096;
const MAX_WASM: usize = 16 * 1024 * 1024;
const SHA256_HEX_LEN: usize = 64;

struct CommunityRelease {
    binary: PathBuf,
    wasm: Vec<u8>,
    digest: [u8; 32],
}

struct BoundWorker {
    generation: u64,
    inited: bool,
    init_config: Option<Value>,
    worker: Arc<Worker>,
}

pub struct CommunityRuntime {
    release: Option<CommunityRelease>,
    workers: Mutex<HashMap<RoomId, BoundWorker>>,
    reservations: Mutex<HashMap<RoomId, ResourceQuotas>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerBody {
    pub generation: u64,
    pub op: String,
    #[serde(default)]
    pub config: Option<Value>,
    #[serde(default)]
    pub now_ms: Option<u64>,
    #[serde(default)]
    pub dt_us: Option<u32>,
    #[serde(default)]
    pub events: Option<Value>,
    #[serde(default)]
    pub seat: Option<u32>,
}

impl CommunityRuntime {
    pub fn from_env() -> Result<Self, RegionalError> {
        Ok(Self {
            release: load_release()?,
            workers: Mutex::new(HashMap::new()),
            reservations: Mutex::new(HashMap::new()),
        })
    }

    pub fn enabled(&self) -> bool {
        self.release.is_some()
    }

    pub async fn room_ids(&self) -> Vec<RoomId> {
        self.workers.lock().await.keys().copied().collect()
    }

    pub async fn has_worker(&self, room: RoomId) -> bool {
        self.workers.lock().await.contains_key(&room)
    }

    pub fn room_reservation(quotas: &ResourceQuotas) -> Result<ResourceQuotas, RegionalError> {
        let reservation = ResourceQuotas {
            cpu_millis: quotas.cpu_millis,
            memory_bytes: quotas.memory_bytes,
            bandwidth_bps: quotas.bandwidth_bps,
            rooms: 1,
        };
        reservation.validate()?;
        Ok(reservation)
    }

    pub async fn start_room(
        &self,
        store: &FileScopedStore,
        snapshot: &RoomSnapshot,
        lease: &OwnerLease,
        request_quotas: &ResourceQuotas,
    ) -> Result<(), RegionalError> {
        let Some(release) = self.release.as_ref() else {
            return Ok(());
        };
        if snapshot.tier != ArenaTier::Community {
            return Ok(());
        }
        if snapshot.phase != RoomPhase::Active {
            return Err(RegionalError::LeaseExpired);
        }
        let now = now_unix_ms();
        snapshot.validate(now)?;
        lease.require_owner(snapshot.owner, snapshot.envelope.generation, now)?;
        if lease.room != snapshot.room || lease.generation != snapshot.envelope.generation {
            return Err(RegionalError::GenerationFence);
        }
        let reservation = Self::room_reservation(request_quotas)?;
        let stored_snapshot = store
            .load_room(&snapshot.envelope.scope, snapshot.room)
            .await?
            .ok_or(RegionalError::StaleEnvelope)?;
        let stored_lease = store
            .load_lease_record(snapshot.room)?
            .ok_or(RegionalError::LeaseExpired)?;
        if stored_snapshot != *snapshot || stored_lease != *lease {
            return Err(RegionalError::StaleEnvelope);
        }
        {
            let workers = self.workers.lock().await;
            if workers.contains_key(&snapshot.room) {
                return Err(RegionalError::StoreConflict);
            }
            if workers.len() >= MAX_ROOMS {
                return Err(RegionalError::RoomLimit);
            }
        }
        {
            let reservations = self.reservations.lock().await;
            if reservations.len() >= MAX_ROOMS && !reservations.contains_key(&snapshot.room) {
                return Err(RegionalError::RoomLimit);
            }
        }
        let consent_expiry_unix_ms = stored_lease
            .expires_unix_ms
            .min(stored_snapshot.envelope.expiry_unix_ms);
        if consent_expiry_unix_ms <= now || consent_expiry_unix_ms > stored_lease.expires_unix_ms {
            return Err(RegionalError::ExpiredGrant);
        }
        let allocation = Allocation {
            snapshot: stored_snapshot.clone(),
            lease: stored_lease.clone(),
            reservation,
            consent_expiry_unix_ms,
            wasm: release.wasm.clone(),
            digest: release.digest,
        };
        let worker = Worker::start(&release.binary, store, allocation).await?;
        let mut workers = self.workers.lock().await;
        if workers.contains_key(&snapshot.room) || workers.len() >= MAX_ROOMS {
            drop(workers);
            let _ = worker.stop(RegionalError::StoreConflict).await;
            return Err(RegionalError::StoreConflict);
        }
        workers.insert(
            snapshot.room,
            BoundWorker {
                generation: stored_lease.generation,
                inited: false,
                init_config: None,
                worker: Arc::new(worker),
            },
        );
        self.reservations
            .lock()
            .await
            .insert(snapshot.room, reservation);
        Ok(())
    }

    pub async fn stored_reservation(
        &self,
        room: RoomId,
    ) -> Result<ResourceQuotas, RegionalError> {
        self.reservations
            .lock()
            .await
            .get(&room)
            .copied()
            .ok_or(RegionalError::QuotaExceeded)
    }

    pub async fn stop_room(&self, room: RoomId, reason: RegionalError) {
        let bound = self.workers.lock().await.remove(&room);
        if let Some(bound) = bound {
            let _ = bound.worker.stop(reason).await;
        }
    }

    pub async fn drop_room(&self, room: RoomId, reason: RegionalError) {
        self.stop_room(room, reason).await;
        self.reservations.lock().await.remove(&room);
    }

    pub async fn stop_rooms(&self, rooms: &[RoomId], reason: RegionalError) {
        for room in rooms {
            self.stop_room(*room, reason.clone()).await;
        }
    }

    pub async fn handoff_live(
        &self,
        room: RoomId,
        generation: u64,
        cursor: u64,
    ) -> Result<Option<(SavedCheckpoint, Value)>, RegionalError> {
        let (worker, config) = {
            let workers = self.workers.lock().await;
            let Some(bound) = workers.get(&room) else {
                return Ok(None);
            };
            if bound.generation != generation {
                return Err(RegionalError::GenerationFence);
            }
            if !bound.inited {
                return Err(RegionalError::MissingCheckpoint);
            }
            let config = bound
                .init_config
                .clone()
                .ok_or(RegionalError::MissingCheckpoint)?;
            (Arc::clone(&bound.worker), config)
        };
        let saved = match worker.handoff_checkpoint(cursor).await {
            Ok(saved) => saved,
            Err(err) => {
                self.stop_room(room, err.clone()).await;
                return Err(err);
            }
        };
        let mut workers = self.workers.lock().await;
        if workers
            .get(&room)
            .is_some_and(|bound| bound.generation == generation)
        {
            workers.remove(&room);
        }
        Ok(Some((saved, config)))
    }

    pub async fn init_room(
        &self,
        room: RoomId,
        generation: u64,
        config: Value,
    ) -> Result<(), RegionalError> {
        let worker = self.bound_worker(room, generation).await?;
        worker
            .call(
                room,
                generation,
                Request::Init {
                    config: config.clone(),
                },
            )
            .await?;
        let mut workers = self.workers.lock().await;
        if let Some(bound) = workers.get_mut(&room) {
            if bound.generation == generation {
                bound.inited = true;
                bound.init_config = Some(config);
            }
        }
        Ok(())
    }

    pub async fn restore_handoff(
        &self,
        store: &FileScopedStore,
        room: RoomId,
        generation: u64,
        saved: SavedCheckpoint,
    ) -> Result<(), RegionalError> {
        {
            let workers = self.workers.lock().await;
            let bound = workers.get(&room).ok_or(RegionalError::WrongRoom)?;
            if bound.generation != generation {
                return Err(RegionalError::GenerationFence);
            }
            if !bound.inited {
                return Err(RegionalError::MissingCheckpoint);
            }
        }
        let worker = self.bound_worker(room, generation).await?;
        worker.restore_handoff(store, saved).await?;
        let mut workers = self.workers.lock().await;
        if let Some(bound) = workers.get_mut(&room) {
            if bound.generation == generation {
                bound.inited = true;
            }
        }
        Ok(())
    }

    pub async fn operate(
        &self,
        room: RoomId,
        body: WorkerBody,
    ) -> Result<Value, RegionalError> {
        if !self.enabled() {
            return Err(RegionalError::ConfigMissing);
        }
        if body.generation == 0 {
            return Err(RegionalError::GenerationFence);
        }
        let init = matches!(body.op.as_str(), "init" | "initialize");
        let init_config = if init {
            Some(body.config.clone().ok_or(RegionalError::MalformedEnvelope)?)
        } else {
            None
        };
        if matches!(body.op.as_str(), "restore" | "checkpoint") {
            return Err(RegionalError::MissingCheckpoint);
        }
        let request = match body.op.as_str() {
            "init" | "initialize" => Request::Init {
                config: init_config.clone().ok_or(RegionalError::MalformedEnvelope)?,
            },
            "step" => Request::Advance {
                now_ms: body.now_ms.ok_or(RegionalError::MalformedEnvelope)?,
                dt_us: body.dt_us.ok_or(RegionalError::MalformedEnvelope)?,
                events: body.events.ok_or(RegionalError::MalformedEnvelope)?,
            },
            "view" => Request::View {
                seat: body.seat.ok_or(RegionalError::MalformedEnvelope)?,
            },
            _ => return Err(RegionalError::UnknownCapability),
        };
        let worker = self.bound_worker(room, body.generation).await?;
        match worker.call(room, body.generation, request).await {
            Ok(reply) => {
                if init {
                    let mut workers = self.workers.lock().await;
                    if let Some(bound) = workers.get_mut(&room) {
                        if bound.generation == body.generation {
                            bound.inited = true;
                            bound.init_config = init_config;
                        }
                    }
                }
                Ok(reply.value)
            }
            Err(err) => {
                self.stop_room(room, err.clone()).await;
                Err(err)
            }
        }
    }

    async fn bound_worker(
        &self,
        room: RoomId,
        generation: u64,
    ) -> Result<Arc<Worker>, RegionalError> {
        let workers = self.workers.lock().await;
        let bound = workers.get(&room).ok_or(RegionalError::WrongRoom)?;
        if bound.generation != generation {
            return Err(RegionalError::GenerationFence);
        }
        Ok(Arc::clone(&bound.worker))
    }
}

fn load_release() -> Result<Option<CommunityRelease>, RegionalError> {
    let worker = env_opt(ENV_WORKER)?;
    let wasm = env_opt(ENV_WASM)?;
    let sha = env_opt(ENV_WASM_SHA256)?;
    match (worker, wasm, sha) {
        (None, None, None) => Ok(None),
        (Some(worker), Some(wasm), Some(sha)) => {
            let binary = trusted_absolute_file(&worker)?;
            let wasm_path = trusted_absolute_file(&wasm)?;
            let digest = parse_sha256(&sha)?;
            let bytes = read_bounded_file(&wasm_path, MAX_WASM)?;
            let actual: [u8; 32] = Sha256::digest(&bytes).into();
            if actual.ct_eq(&digest).unwrap_u8() != 1 {
                return Err(RegionalError::ConfigInvalid);
            }
            Ok(Some(CommunityRelease {
                binary,
                wasm: bytes,
                digest,
            }))
        }
        _ => Err(RegionalError::ConfigInvalid),
    }
}

fn env_opt(key: &str) -> Result<Option<String>, RegionalError> {
    match std::env::var(key) {
        Ok(value) if value.is_empty() => Err(RegionalError::ConfigInvalid),
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(RegionalError::ConfigInvalid),
    }
}

fn trusted_absolute_file(raw: &str) -> Result<PathBuf, RegionalError> {
    if raw.is_empty() || raw.len() > MAX_PATH {
        return Err(RegionalError::ConfigInvalid);
    }
    let path = PathBuf::from(raw);
    if !path.is_absolute() {
        return Err(RegionalError::ConfigInvalid);
    }
    let metadata = fs::metadata(&path).map_err(|_| RegionalError::ConfigInvalid)?;
    if !metadata.is_file() || metadata.len() == 0 {
        return Err(RegionalError::ConfigInvalid);
    }
    Ok(path)
}

fn parse_sha256(value: &str) -> Result<[u8; 32], RegionalError> {
    if value.len() != SHA256_HEX_LEN
        || !value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(RegionalError::ConfigInvalid);
    }
    let decoded = hex::decode(value).map_err(|_| RegionalError::ConfigInvalid)?;
    decoded
        .try_into()
        .map_err(|_| RegionalError::ConfigInvalid)
}

fn read_bounded_file(path: &Path, max: usize) -> Result<Vec<u8>, RegionalError> {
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

//! Durable isolated file-backed scoped store. Commits use write/fsync/rename
//! inside a caller-supplied directory so tempfile tests and local runs stay
//! isolated. Pending events are written before any bus publication.

use super::{
    CommunityConsent, HostId, HostRecord, JournalCheckpoint, MAX_ROOMS, OwnerLease, PendingEvent,
    RegionalError, ResourceQuotas, ResourceUsage, RoomId, RoomSnapshot, ScopeId, ScopedEnvelope,
    ScopedStore,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::Mutex,
};
use uuid::Uuid;

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct StoreCounters {
    pub revision: u64,
    pub generation: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QuotaState {
    pub host: HostId,
    pub quotas: ResourceQuotas,
    pub usage: ResourceUsage,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IdempotencyRecord {
    pub key: String,
    pub room: RoomId,
    pub generation: u64,
    pub revision: u64,
}

#[derive(Clone, Debug, Default)]
struct StoreCache {
    rooms: HashMap<(String, RoomId), RoomSnapshot>,
    hosts: HashMap<HostId, HostRecord>,
    leases: HashMap<RoomId, OwnerLease>,
    checkpoints: HashMap<RoomId, JournalCheckpoint>,
    consents: HashMap<String, CommunityConsent>,
    quotas: HashMap<HostId, QuotaState>,
    idempotency: HashMap<String, IdempotencyRecord>,
    outbox: HashMap<String, PendingEvent>,
    counters: StoreCounters,
}

/// File-backed store rooted at a caller-supplied directory.
pub struct FileScopedStore {
    root: PathBuf,
    cache: Mutex<StoreCache>,
}

impl FileScopedStore {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, RegionalError> {
        let root = root.into();
        if root.as_os_str().is_empty() {
            return Err(RegionalError::ConfigInvalid);
        }
        fs::create_dir_all(&root).map_err(|_| RegionalError::StoreConflict)?;
        for child in [
            "rooms",
            "hosts",
            "leases",
            "checkpoints",
            "consents",
            "quotas",
            "idempotency",
            "outbox",
        ] {
            fs::create_dir_all(root.join(child)).map_err(|_| RegionalError::StoreConflict)?;
        }
        let store = Self {
            root,
            cache: Mutex::new(StoreCache::default()),
        };
        store.reload()?;
        Ok(store)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn reload(&self) -> Result<(), RegionalError> {
        let mut cache = StoreCache::default();
        if let Some(counters) = read_json::<StoreCounters>(&self.root.join("meta.json"))? {
            cache.counters = counters;
        }
        load_room_tree(&self.root.join("rooms"), &mut cache.rooms)?;
        load_map_dir(&self.root.join("hosts"), |host: &HostRecord| host.id, &mut cache.hosts)?;
        load_map_dir(
            &self.root.join("leases"),
            |lease: &OwnerLease| lease.room,
            &mut cache.leases,
        )?;
        load_map_dir(
            &self.root.join("checkpoints"),
            |checkpoint: &JournalCheckpoint| checkpoint.room,
            &mut cache.checkpoints,
        )?;
        load_map_dir(
            &self.root.join("consents"),
            |consent: &CommunityConsent| consent.id.as_str().to_string(),
            &mut cache.consents,
        )?;
        load_map_dir(
            &self.root.join("quotas"),
            |quota: &QuotaState| quota.host,
            &mut cache.quotas,
        )?;
        load_map_dir(
            &self.root.join("idempotency"),
            |record: &IdempotencyRecord| record.key.clone(),
            &mut cache.idempotency,
        )?;
        load_map_dir(
            &self.root.join("outbox"),
            |event: &PendingEvent| event.id.clone(),
            &mut cache.outbox,
        )?;
        *self.cache.lock().map_err(|_| RegionalError::StoreConflict)? = cache;
        Ok(())
    }

    fn persist_counters(&self, counters: &StoreCounters) -> Result<(), RegionalError> {
        atomic_write_json(&self.root.join("meta.json"), counters)
    }

    pub fn commit_host_record(&self, host: &HostRecord) -> Result<(), RegionalError> {
        host.validate()?;
        let path = self.root.join("hosts").join(format!("{}.json", host.id));
        atomic_write_json(&path, host)?;
        let quota = QuotaState {
            host: host.id,
            quotas: host.quotas,
            usage: host.usage,
        };
        atomic_write_json(
            &self.root.join("quotas").join(format!("{}.json", host.id)),
            &quota,
        )?;
        if let Some(consent) = &host.consent {
            atomic_write_json(
                &self
                    .root
                    .join("consents")
                    .join(format!("{}.json", consent.id)),
                consent,
            )?;
        }
        let mut cache = self.cache.lock().map_err(|_| RegionalError::StoreConflict)?;
        cache.hosts.insert(host.id, host.clone());
        cache.quotas.insert(host.id, quota);
        if let Some(consent) = &host.consent {
            cache
                .consents
                .insert(consent.id.as_str().to_string(), consent.clone());
        }
        Ok(())
    }

    pub fn commit_lease_record(&self, lease: &OwnerLease) -> Result<(), RegionalError> {
        if lease.generation == 0 || lease.expires_unix_ms == 0 {
            return Err(RegionalError::LeaseExpired);
        }
        atomic_write_json(
            &self.root.join("leases").join(format!("{}.json", lease.room)),
            lease,
        )?;
        self.cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .leases
            .insert(lease.room, lease.clone());
        Ok(())
    }

    pub fn load_lease_record(&self, room: RoomId) -> Result<Option<OwnerLease>, RegionalError> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .leases
            .get(&room)
            .cloned())
    }

    pub fn load_checkpoint_record(
        &self,
        room: RoomId,
    ) -> Result<Option<JournalCheckpoint>, RegionalError> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .checkpoints
            .get(&room)
            .cloned())
    }

    pub fn counters(&self) -> Result<StoreCounters, RegionalError> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .counters
            .clone())
    }

    pub fn bump_revision(&self) -> Result<u64, RegionalError> {
        let mut cache = self.cache.lock().map_err(|_| RegionalError::StoreConflict)?;
        cache.counters.revision = cache.counters.revision.saturating_add(1);
        if cache.counters.revision == 0 {
            return Err(RegionalError::StoreConflict);
        }
        self.persist_counters(&cache.counters)?;
        Ok(cache.counters.revision)
    }

    pub fn bump_generation(&self) -> Result<u64, RegionalError> {
        let mut cache = self.cache.lock().map_err(|_| RegionalError::StoreConflict)?;
        cache.counters.generation = cache.counters.generation.saturating_add(1);
        if cache.counters.generation == 0 {
            return Err(RegionalError::StoreConflict);
        }
        self.persist_counters(&cache.counters)?;
        Ok(cache.counters.generation)
    }

    pub fn commit_consent_record(&self, consent: &CommunityConsent) -> Result<(), RegionalError> {
        atomic_write_json(
            &self
                .root
                .join("consents")
                .join(format!("{}.json", consent.id)),
            consent,
        )?;
        self.cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .consents
            .insert(consent.id.as_str().to_string(), consent.clone());
        Ok(())
    }

    pub fn load_consent_record(
        &self,
        id: &str,
    ) -> Result<Option<CommunityConsent>, RegionalError> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .consents
            .get(id)
            .cloned())
    }

    pub fn commit_quota_record(&self, quota: &QuotaState) -> Result<(), RegionalError> {
        quota.quotas.validate()?;
        atomic_write_json(
            &self.root.join("quotas").join(format!("{}.json", quota.host)),
            quota,
        )?;
        self.cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .quotas
            .insert(quota.host, quota.clone());
        Ok(())
    }

    pub fn load_quota_record(&self, host: HostId) -> Result<Option<QuotaState>, RegionalError> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .quotas
            .get(&host)
            .cloned())
    }

    pub fn lookup_idempotency_record(
        &self,
        key: &str,
    ) -> Result<Option<IdempotencyRecord>, RegionalError> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .idempotency
            .get(key)
            .cloned())
    }

    pub fn commit_idempotency_record(
        &self,
        record: &IdempotencyRecord,
    ) -> Result<(), RegionalError> {
        if record.key.is_empty() {
            return Err(RegionalError::MalformedId);
        }
        let mut cache = self.cache.lock().map_err(|_| RegionalError::StoreConflict)?;
        if let Some(existing) = cache.idempotency.get(&record.key) {
            if existing.room != record.room {
                return Err(RegionalError::WrongRoom);
            }
            return Err(RegionalError::DuplicateResult);
        }
        atomic_write_json(
            &self
                .root
                .join("idempotency")
                .join(format!("{}.json", record.key)),
            record,
        )?;
        cache.idempotency.insert(record.key.clone(), record.clone());
        Ok(())
    }

    pub fn enqueue_pending_event(&self, event: &PendingEvent) -> Result<(), RegionalError> {
        if event.id.is_empty() || event.published {
            return Err(RegionalError::MalformedEnvelope);
        }
        event.envelope.validate(0).or_else(|err| {
            if err == RegionalError::ExpiredGrant {
                Ok(())
            } else {
                Err(err)
            }
        })?;
        atomic_write_json(
            &self.root.join("outbox").join(format!("{}.json", event.id)),
            event,
        )?;
        self.cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .outbox
            .insert(event.id.clone(), event.clone());
        Ok(())
    }

    pub fn unpublished_events(&self) -> Result<Vec<PendingEvent>, RegionalError> {
        let cache = self.cache.lock().map_err(|_| RegionalError::StoreConflict)?;
        let mut events: Vec<PendingEvent> = cache
            .outbox
            .values()
            .filter(|event| !event.published)
            .cloned()
            .collect();
        events.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(events)
    }

    pub fn mark_event_published(&self, id: &str) -> Result<(), RegionalError> {
        let mut cache = self.cache.lock().map_err(|_| RegionalError::StoreConflict)?;
        let event = cache
            .outbox
            .get_mut(id)
            .ok_or(RegionalError::StoreConflict)?;
        event.published = true;
        atomic_write_json(
            &self.root.join("outbox").join(format!("{id}.json")),
            event,
        )?;
        Ok(())
    }

    pub fn new_event_id() -> String {
        Uuid::new_v4().to_string()
    }
}

#[async_trait::async_trait]
impl ScopedStore for FileScopedStore {
    async fn load_room(
        &self,
        scope: &ScopeId,
        room: RoomId,
    ) -> Result<Option<RoomSnapshot>, RegionalError> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .rooms
            .get(&(scope.as_str().to_string(), room))
            .cloned())
    }

    async fn commit_room(
        &self,
        envelope: &ScopedEnvelope,
        snapshot: &RoomSnapshot,
    ) -> Result<(), RegionalError> {
        if snapshot.envelope != *envelope {
            return Err(RegionalError::StaleEnvelope);
        }
        if snapshot.room != snapshot.checkpoint_room_guard()? {
            return Err(RegionalError::WrongRoom);
        }
        let key = (envelope.scope.as_str().to_string(), snapshot.room);
        let mut cache = self.cache.lock().map_err(|_| RegionalError::StoreConflict)?;
        if let Some(previous) = cache.rooms.get(&key) {
            snapshot.envelope.succeeds(&previous.envelope)?;
        } else if cache.rooms.len() >= MAX_ROOMS {
            return Err(RegionalError::RoomLimit);
        }
        let dir = self.root.join("rooms").join(envelope.scope.as_str());
        fs::create_dir_all(&dir).map_err(|_| RegionalError::StoreConflict)?;
        atomic_write_json(&dir.join(format!("{}.json", snapshot.room)), snapshot)?;
        if envelope.revision > cache.counters.revision {
            cache.counters.revision = envelope.revision;
        }
        if envelope.generation > cache.counters.generation {
            cache.counters.generation = envelope.generation;
        }
        self.persist_counters(&cache.counters)?;
        cache.rooms.insert(key, snapshot.clone());
        Ok(())
    }

    async fn load_host(&self, host: HostId) -> Result<Option<HostRecord>, RegionalError> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .hosts
            .get(&host)
            .cloned())
    }

    async fn commit_checkpoint(&self, checkpoint: &JournalCheckpoint) -> Result<(), RegionalError> {
        checkpoint.validate(0).or_else(|err| {
            if err == RegionalError::ExpiredGrant {
                Ok(())
            } else {
                Err(err)
            }
        })?;
        atomic_write_json(
            &self
                .root
                .join("checkpoints")
                .join(format!("{}.json", checkpoint.room)),
            checkpoint,
        )?;
        self.cache
            .lock()
            .map_err(|_| RegionalError::StoreConflict)?
            .checkpoints
            .insert(checkpoint.room, checkpoint.clone());
        Ok(())
    }

    async fn commit_host(&self, host: &HostRecord) -> Result<(), RegionalError> {
        self.commit_host_record(host)
    }

    async fn load_lease(&self, room: RoomId) -> Result<Option<OwnerLease>, RegionalError> {
        self.load_lease_record(room)
    }

    async fn commit_lease(&self, lease: &OwnerLease) -> Result<(), RegionalError> {
        self.commit_lease_record(lease)
    }

    async fn load_checkpoint(
        &self,
        room: RoomId,
    ) -> Result<Option<JournalCheckpoint>, RegionalError> {
        self.load_checkpoint_record(room)
    }

    async fn enqueue_pending(&self, event: &PendingEvent) -> Result<(), RegionalError> {
        self.enqueue_pending_event(event)
    }

    async fn pending_events(&self) -> Result<Vec<PendingEvent>, RegionalError> {
        self.unpublished_events()
    }

    async fn mark_published(&self, id: &str) -> Result<(), RegionalError> {
        self.mark_event_published(id)
    }

    async fn commit_idempotency(
        &self,
        key: &str,
        room: RoomId,
        generation: u64,
        revision: u64,
    ) -> Result<(), RegionalError> {
        self.commit_idempotency_record(&IdempotencyRecord {
            key: key.to_string(),
            room,
            generation,
            revision,
        })
    }

    async fn lookup_idempotency(
        &self,
        key: &str,
    ) -> Result<Option<(RoomId, u64, u64)>, RegionalError> {
        Ok(self
            .lookup_idempotency_record(key)?
            .map(|record| (record.room, record.generation, record.revision)))
    }
}

trait SnapshotRoomGuard {
    fn checkpoint_room_guard(&self) -> Result<RoomId, RegionalError>;
}

impl SnapshotRoomGuard for RoomSnapshot {
    fn checkpoint_room_guard(&self) -> Result<RoomId, RegionalError> {
        Ok(self.room)
    }
}

fn atomic_write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), RegionalError> {
    let bytes = serde_json::to_vec(value).map_err(|_| RegionalError::StoreConflict)?;
    atomic_write(path, &bytes)
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), RegionalError> {
    let parent = path.parent().ok_or(RegionalError::StoreConflict)?;
    fs::create_dir_all(parent).map_err(|_| RegionalError::StoreConflict)?;
    let tmp = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("record"),
        Uuid::new_v4()
    ));
    {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)
            .map_err(|_| RegionalError::StoreConflict)?;
        file.write_all(bytes)
            .map_err(|_| RegionalError::StoreConflict)?;
        file.sync_all().map_err(|_| RegionalError::StoreConflict)?;
    }
    fs::rename(&tmp, path).map_err(|_| RegionalError::StoreConflict)?;
    sync_dir(parent)?;
    Ok(())
}

fn sync_dir(dir: &Path) -> Result<(), RegionalError> {
    File::open(dir)
        .and_then(|file| file.sync_all())
        .map_err(|_| RegionalError::StoreConflict)
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<Option<T>, RegionalError> {
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path).map_err(|_| RegionalError::StoreConflict)?;
    let value = serde_json::from_slice(&bytes).map_err(|_| RegionalError::StoreConflict)?;
    Ok(Some(value))
}

fn load_map_dir<T, K, F>(
    dir: &Path,
    key_of: F,
    out: &mut HashMap<K, T>,
) -> Result<(), RegionalError>
where
    T: for<'de> Deserialize<'de>,
    K: Eq + std::hash::Hash,
    F: Fn(&T) -> K,
{
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir).map_err(|_| RegionalError::StoreConflict)? {
        let entry = entry.map_err(|_| RegionalError::StoreConflict)?;
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        if let Some(value) = read_json::<T>(&path)? {
            out.insert(key_of(&value), value);
        }
    }
    Ok(())
}

fn load_room_tree(
    dir: &Path,
    out: &mut HashMap<(String, RoomId), RoomSnapshot>,
) -> Result<(), RegionalError> {
    if !dir.exists() {
        return Ok(());
    }
    for scope_entry in fs::read_dir(dir).map_err(|_| RegionalError::StoreConflict)? {
        let scope_entry = scope_entry.map_err(|_| RegionalError::StoreConflict)?;
        let scope_path = scope_entry.path();
        if !scope_path.is_dir() {
            continue;
        }
        let scope = scope_entry.file_name().to_string_lossy().into_owned();
        for entry in fs::read_dir(&scope_path).map_err(|_| RegionalError::StoreConflict)? {
            let entry = entry.map_err(|_| RegionalError::StoreConflict)?;
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                continue;
            }
            if let Some(snapshot) = read_json::<RoomSnapshot>(&path)? {
                out.insert((scope.clone(), snapshot.room), snapshot);
            }
        }
    }
    Ok(())
}

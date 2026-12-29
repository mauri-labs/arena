//! Durable owner-lease coordinator. Acquire, transfer, and revocation serialize
//! against the current file-backed lease and journal checkpoint. Generation,
//! room, owner and expiry stay fenced after restart.

use super::{
    store::FileScopedStore, AuthorityCoordinator, BackupTransfer, HostId, JournalCheckpoint,
    OwnerLease, RegionalError, RoomId, OWNER_LEASE_MS,
};
use std::sync::{Arc, Mutex};

/// Inclusive opt-in lease duration bounds for longer local games.
const MIN_LEASE_DURATION_MS: u64 = OWNER_LEASE_MS;
const MAX_LEASE_DURATION_MS: u64 = 3_600_000;

/// Serializes lease mutations for one [`FileScopedStore`].
pub struct LeaseCoordinator {
    store: Arc<FileScopedStore>,
    gate: Mutex<()>,
    duration_ms: u64,
}

impl LeaseCoordinator {
    pub fn new(store: Arc<FileScopedStore>) -> Self {
        Self {
            store,
            gate: Mutex::new(()),
            duration_ms: OWNER_LEASE_MS,
        }
    }

    /// Opt-in bounded lease duration. Accepts `4000..=3600000` milliseconds.
    /// Applies to later acquire and transfer writes. Repeated acquire of a
    /// live lease returns the stored expiry and does not renew it.
    pub fn with_duration_ms(
        store: Arc<FileScopedStore>,
        duration_ms: u64,
    ) -> Result<Self, RegionalError> {
        if !(MIN_LEASE_DURATION_MS..=MAX_LEASE_DURATION_MS).contains(&duration_ms) {
            return Err(RegionalError::ConfigInvalid);
        }
        Ok(Self {
            store,
            gate: Mutex::new(()),
            duration_ms,
        })
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, ()>, RegionalError> {
        self.gate.lock().map_err(|_| RegionalError::StoreConflict)
    }

    fn now(&self) -> u64 {
        super::now_unix_ms()
    }

    fn load_current(&self, room: RoomId) -> Result<Option<OwnerLease>, RegionalError> {
        self.store.load_lease_record(room)
    }

    fn persist_lease(&self, lease: &OwnerLease) -> Result<(), RegionalError> {
        self.store.commit_lease_record(lease)
    }

    fn load_checkpoint(&self, room: RoomId) -> Result<Option<JournalCheckpoint>, RegionalError> {
        self.store.load_checkpoint_record(room)
    }

    fn require_live_current(
        &self,
        presented: &OwnerLease,
        now_unix_ms: u64,
    ) -> Result<OwnerLease, RegionalError> {
        let current = self
            .load_current(presented.room)?
            .ok_or(RegionalError::LeaseExpired)?;
        if current.room != presented.room {
            return Err(RegionalError::WrongRoom);
        }
        current.validate(now_unix_ms)?;
        if presented != &current {
            return Err(stale_lease(presented, &current));
        }
        Ok(current)
    }

    /// Expire the durable lease so the generation stays fenced after restart.
    pub async fn revoke(&self, lease: &OwnerLease) -> Result<(), RegionalError> {
        let _guard = self.lock()?;
        let now = self.now();
        let current = self.require_live_current(lease, now)?;
        let revoked = OwnerLease {
            expires_unix_ms: 1,
            ..current
        };
        self.persist_lease(&revoked)
    }

    fn acquire_locked(
        &self,
        room: RoomId,
        owner: HostId,
        generation: u64,
        now_unix_ms: u64,
    ) -> Result<OwnerLease, RegionalError> {
        if generation == 0 {
            return Err(RegionalError::GenerationFence);
        }
        if let Some(current) = self.load_current(room)? {
            if current.room != room {
                return Err(RegionalError::WrongRoom);
            }
            match current.validate(now_unix_ms) {
                Ok(()) => {
                    if current.owner == owner && current.generation == generation {
                        return Ok(current);
                    }
                    if generation < current.generation {
                        return Err(RegionalError::GenerationFence);
                    }
                    if generation == current.generation {
                        return Err(RegionalError::NotOwner);
                    }
                    return Err(RegionalError::GenerationFence);
                }
                Err(RegionalError::LeaseExpired) => {
                    if generation <= current.generation {
                        return Err(RegionalError::GenerationFence);
                    }
                }
                Err(err) => return Err(err),
            }
        }
        let lease = OwnerLease {
            room,
            owner,
            generation,
            expires_unix_ms: now_unix_ms.saturating_add(self.duration_ms),
        };
        lease.validate(now_unix_ms)?;
        self.persist_lease(&lease)?;
        Ok(lease)
    }

    fn transfer_locked(
        &self,
        lease: &OwnerLease,
        backup: &BackupTransfer,
        now_unix_ms: u64,
    ) -> Result<OwnerLease, RegionalError> {
        let current = self.require_live_current(lease, now_unix_ms)?;
        if backup.room != current.room {
            return Err(RegionalError::WrongRoom);
        }
        backup.validate(&current, now_unix_ms)?;
        let stored = self
            .load_checkpoint(backup.room)?
            .ok_or(RegionalError::MissingCheckpoint)?;
        stored.validate(now_unix_ms).or_else(|err| {
            if err == RegionalError::ExpiredGrant {
                Ok(())
            } else {
                Err(err)
            }
        })?;
        if stored != backup.checkpoint {
            return Err(RegionalError::MissingCheckpoint);
        }
        if stored.room != current.room || stored.envelope.generation != current.generation {
            return Err(RegionalError::GenerationFence);
        }
        let next = OwnerLease {
            room: current.room,
            owner: backup.standby,
            generation: backup.to_generation,
            expires_unix_ms: now_unix_ms.saturating_add(self.duration_ms),
        };
        next.validate(now_unix_ms)?;
        self.persist_lease(&next)?;
        Ok(next)
    }

    fn verify_locked(
        &self,
        lease: &OwnerLease,
        host: HostId,
        generation: u64,
        now_unix_ms: u64,
    ) -> Result<(), RegionalError> {
        let current = self
            .load_current(lease.room)?
            .ok_or(RegionalError::LeaseExpired)?;
        if current.room != lease.room {
            return Err(RegionalError::WrongRoom);
        }
        current.validate(now_unix_ms)?;
        if lease != &current {
            return Err(stale_lease(lease, &current));
        }
        current.require_owner(host, generation, now_unix_ms)
    }
}

fn stale_lease(presented: &OwnerLease, current: &OwnerLease) -> RegionalError {
    if presented.generation < current.generation || presented.room != current.room {
        RegionalError::GenerationFence
    } else {
        RegionalError::StaleEnvelope
    }
}

#[async_trait::async_trait]
impl AuthorityCoordinator for LeaseCoordinator {
    async fn acquire_lease(
        &self,
        room: RoomId,
        owner: HostId,
        generation: u64,
    ) -> Result<OwnerLease, RegionalError> {
        let _guard = self.lock()?;
        self.acquire_locked(room, owner, generation, self.now())
    }

    async fn transfer(
        &self,
        lease: &OwnerLease,
        backup: &BackupTransfer,
    ) -> Result<OwnerLease, RegionalError> {
        let _guard = self.lock()?;
        self.transfer_locked(lease, backup, self.now())
    }

    async fn verify_owner(
        &self,
        lease: &OwnerLease,
        host: HostId,
        generation: u64,
    ) -> Result<(), RegionalError> {
        let _guard = self.lock()?;
        self.verify_locked(lease, host, generation, self.now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::regional::{
        IssuerId, RunId, ScopeId, ScopedEnvelope, ScopedStore,
    };
    use std::sync::Arc;
    use uuid::Uuid;

    fn ids() -> (RoomId, HostId, HostId) {
        (
            RoomId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440000)),
            HostId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440001)),
            HostId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440002)),
        )
    }

    fn envelope(generation: u64) -> ScopedEnvelope {
        ScopedEnvelope {
            issuer: IssuerId::parse("issuer-a").unwrap(),
            scope: ScopeId::parse("scope-a").unwrap(),
            run: RunId::parse("run-a").unwrap(),
            revision: 1,
            generation,
            expiry_unix_ms: super::super::now_unix_ms().saturating_add(60_000),
        }
    }

    fn checkpoint(room: RoomId, generation: u64, digest: &str) -> JournalCheckpoint {
        JournalCheckpoint {
            room,
            envelope: envelope(generation),
            cursor: 30,
            digest_hex: digest.to_string(),
        }
    }

    fn digest() -> String {
        "ab".repeat(32)
    }

    async fn open() -> (tempfile::TempDir, Arc<FileScopedStore>, LeaseCoordinator) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileScopedStore::open(dir.path()).unwrap());
        let coordinator = LeaseCoordinator::new(store.clone());
        (dir, store, coordinator)
    }

    async fn commit_checkpoint(store: &FileScopedStore, checkpoint: &JournalCheckpoint) {
        store.commit_checkpoint(checkpoint).await.unwrap();
    }

    #[tokio::test]
    async fn stale_lease_refusal() {
        let (_dir, store, coordinator) = open().await;
        let (room, owner, standby) = ids();
        let lease = coordinator.acquire_lease(room, owner, 1).await.unwrap();
        coordinator
            .verify_owner(&lease, owner, 1)
            .await
            .unwrap();
        let stored = checkpoint(room, 1, &digest());
        commit_checkpoint(&store, &stored).await;
        let next = coordinator
            .transfer(
                &lease,
                &BackupTransfer {
                    room,
                    from_generation: 1,
                    to_generation: 2,
                    standby,
                    checkpoint: stored,
                },
            )
            .await
            .unwrap();
        assert_eq!(next.generation, 2);
        assert_eq!(next.owner, standby);
        assert_eq!(
            coordinator.verify_owner(&lease, owner, 1).await,
            Err(RegionalError::GenerationFence)
        );
        assert_eq!(
            coordinator.acquire_lease(room, owner, 1).await,
            Err(RegionalError::GenerationFence)
        );
        let mut forged = next.clone();
        forged.expires_unix_ms = forged.expires_unix_ms.saturating_add(1);
        assert_eq!(
            coordinator.verify_owner(&forged, standby, 2).await,
            Err(RegionalError::StaleEnvelope)
        );
    }

    #[tokio::test]
    async fn checkpoint_mismatch() {
        let (_dir, store, coordinator) = open().await;
        let (room, owner, standby) = ids();
        let lease = coordinator.acquire_lease(room, owner, 1).await.unwrap();
        let stored = checkpoint(room, 1, &digest());
        commit_checkpoint(&store, &stored).await;
        let mut other = stored.clone();
        other.digest_hex = "cd".repeat(32);
        other.cursor = 31;
        assert_eq!(
            coordinator
                .transfer(
                    &lease,
                    &BackupTransfer {
                        room,
                        from_generation: 1,
                        to_generation: 2,
                        standby,
                        checkpoint: other,
                    },
                )
                .await,
            Err(RegionalError::MissingCheckpoint)
        );
        coordinator.verify_owner(&lease, owner, 1).await.unwrap();
        coordinator
            .transfer(
                &lease,
                &BackupTransfer {
                    room,
                    from_generation: 1,
                    to_generation: 2,
                    standby,
                    checkpoint: stored,
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn duplicate_transfer() {
        let (_dir, store, coordinator) = open().await;
        let (room, owner, standby) = ids();
        let lease = coordinator.acquire_lease(room, owner, 1).await.unwrap();
        let stored = checkpoint(room, 1, &digest());
        commit_checkpoint(&store, &stored).await;
        let backup = BackupTransfer {
            room,
            from_generation: 1,
            to_generation: 2,
            standby,
            checkpoint: stored,
        };
        let next = coordinator.transfer(&lease, &backup).await.unwrap();
        assert_eq!(
            coordinator.transfer(&lease, &backup).await,
            Err(RegionalError::GenerationFence)
        );
        assert_eq!(
            coordinator.transfer(&next, &backup).await,
            Err(RegionalError::GenerationFence)
        );
        coordinator
            .verify_owner(&next, standby, 2)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn reserve_revoked() {
        let (_dir, store, coordinator) = open().await;
        let (room, owner, standby) = ids();
        let lease = coordinator.acquire_lease(room, owner, 1).await.unwrap();
        coordinator.revoke(&lease).await.unwrap();
        assert_eq!(
            coordinator.verify_owner(&lease, owner, 1).await,
            Err(RegionalError::LeaseExpired)
        );
        assert_eq!(
            coordinator.acquire_lease(room, owner, 1).await,
            Err(RegionalError::GenerationFence)
        );
        let stored = checkpoint(room, 1, &digest());
        commit_checkpoint(&store, &stored).await;
        assert_eq!(
            coordinator
                .transfer(
                    &lease,
                    &BackupTransfer {
                        room,
                        from_generation: 1,
                        to_generation: 2,
                        standby,
                        checkpoint: stored,
                    },
                )
                .await,
            Err(RegionalError::LeaseExpired)
        );
        let next = coordinator.acquire_lease(room, standby, 2).await.unwrap();
        coordinator
            .verify_owner(&next, standby, 2)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn restart() {
        let dir = tempfile::tempdir().unwrap();
        let (room, owner, standby) = ids();
        let lease;
        let next;
        {
            let store = Arc::new(FileScopedStore::open(dir.path()).unwrap());
            let coordinator = LeaseCoordinator::new(store.clone());
            lease = coordinator.acquire_lease(room, owner, 1).await.unwrap();
            coordinator
                .verify_owner(&lease, owner, 1)
                .await
                .unwrap();
            assert_eq!(
                coordinator.verify_owner(&lease, standby, 1).await,
                Err(RegionalError::NotOwner)
            );
            assert_eq!(
                coordinator.verify_owner(&lease, owner, 9).await,
                Err(RegionalError::GenerationFence)
            );
            let stored = checkpoint(room, 1, &digest());
            commit_checkpoint(&store, &stored).await;
            next = coordinator
                .transfer(
                    &lease,
                    &BackupTransfer {
                        room,
                        from_generation: 1,
                        to_generation: 2,
                        standby,
                        checkpoint: stored,
                    },
                )
                .await
                .unwrap();
        }
        let store = Arc::new(FileScopedStore::open(dir.path()).unwrap());
        let coordinator = LeaseCoordinator::new(store);
        coordinator
            .verify_owner(&next, standby, 2)
            .await
            .unwrap();
        assert_eq!(
            coordinator.verify_owner(&lease, owner, 1).await,
            Err(RegionalError::GenerationFence)
        );
        assert_eq!(next.room, room);
        assert_eq!(next.owner, standby);
        assert_eq!(next.generation, 2);
        coordinator.revoke(&next).await.unwrap();
        drop(coordinator);
        let store = Arc::new(FileScopedStore::open(dir.path()).unwrap());
        let coordinator = LeaseCoordinator::new(store);
        assert_eq!(
            coordinator.verify_owner(&next, standby, 2).await,
            Err(RegionalError::LeaseExpired)
        );
        assert_eq!(
            coordinator.acquire_lease(room, standby, 2).await,
            Err(RegionalError::GenerationFence)
        );
    }

    fn assert_duration(lease: &OwnerLease, before: u64, after: u64, duration_ms: u64) {
        assert!(lease.expires_unix_ms >= before.saturating_add(duration_ms));
        assert!(lease.expires_unix_ms <= after.saturating_add(duration_ms));
    }

    #[test]
    fn invalid_duration() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileScopedStore::open(dir.path()).unwrap());
        for duration_ms in [0, 3_999, MAX_LEASE_DURATION_MS + 1, u64::MAX] {
            assert!(matches!(
                LeaseCoordinator::with_duration_ms(store.clone(), duration_ms),
                Err(RegionalError::ConfigInvalid)
            ));
        }
        assert!(LeaseCoordinator::with_duration_ms(store.clone(), MIN_LEASE_DURATION_MS).is_ok());
        assert!(LeaseCoordinator::with_duration_ms(store, MAX_LEASE_DURATION_MS).is_ok());
    }

    #[tokio::test]
    async fn duration_replay() {
        let (_dir, _store, coordinator) = open().await;
        let (room, owner, _) = ids();
        let before = super::super::now_unix_ms();
        let default_lease = coordinator.acquire_lease(room, owner, 1).await.unwrap();
        let after = super::super::now_unix_ms();
        assert_duration(&default_lease, before, after, OWNER_LEASE_MS);
        let replay = coordinator.acquire_lease(room, owner, 1).await.unwrap();
        assert_eq!(replay, default_lease);

        let duration_ms = 60_000;
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileScopedStore::open(dir.path()).unwrap());
        let coordinator = LeaseCoordinator::with_duration_ms(store, duration_ms).unwrap();
        let before = super::super::now_unix_ms();
        let lease = coordinator.acquire_lease(room, owner, 1).await.unwrap();
        let after = super::super::now_unix_ms();
        assert_duration(&lease, before, after, duration_ms);
        let replay = coordinator.acquire_lease(room, owner, 1).await.unwrap();
        assert_eq!(replay, lease);
        assert_eq!(replay.expires_unix_ms, lease.expires_unix_ms);
    }

    #[tokio::test]
    async fn duration_fenced_generation() {
        let duration_ms = 12_000;
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileScopedStore::open(dir.path()).unwrap());
        let coordinator = LeaseCoordinator::with_duration_ms(store.clone(), duration_ms).unwrap();
        let (room, owner, standby) = ids();
        let lease = coordinator.acquire_lease(room, owner, 1).await.unwrap();
        let stored = checkpoint(room, 1, &digest());
        commit_checkpoint(&store, &stored).await;
        let backup = BackupTransfer {
            room,
            from_generation: 1,
            to_generation: 2,
            standby,
            checkpoint: stored,
        };
        let before = super::super::now_unix_ms();
        let next = coordinator.transfer(&lease, &backup).await.unwrap();
        let after = super::super::now_unix_ms();
        assert_eq!(next.generation, 2);
        assert_eq!(next.owner, standby);
        assert_duration(&next, before, after, duration_ms);
        assert_eq!(
            coordinator.acquire_lease(room, owner, 1).await,
            Err(RegionalError::GenerationFence)
        );
        assert_eq!(
            coordinator.transfer(&lease, &backup).await,
            Err(RegionalError::GenerationFence)
        );
        coordinator
            .verify_owner(&next, standby, 2)
            .await
            .unwrap();
        let replay = coordinator.acquire_lease(room, standby, 2).await.unwrap();
        assert_eq!(replay, next);
    }
}

#[path = "../examples/community_supervisor.rs"]
mod community_supervisor;

use community_supervisor::{Allocation, Request, SavedCheckpoint, Worker};
use mauri_match_service::regional::{
    ArenaTier, AuthorityCoordinator, BackupTransfer, CommunityConsent, ConsentId, FileScopedStore,
    HostId, HostRecord, HostRegistry, IssuerId, LatencyAllocator, LatencyGroupId, OwnerLease,
    PlacementRequest, RegionalError, ResourceQuotas, ResourceUsage, RoomId, RoomPhase,
    RoomSnapshot, RunId, ScopeId, ScopedEnvelope, ScopedStore, authority::LeaseCoordinator,
    now_unix_ms,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::time::timeout;
use uuid::Uuid;

struct Master {
    _dir: tempfile::TempDir,
    store: Arc<FileScopedStore>,
    registry: HostRegistry,
    authority: LeaseCoordinator,
    demand: ResourceQuotas,
    snapshot: RoomSnapshot,
    lease: OwnerLease,
    binary: PathBuf,
    wasm: Vec<u8>,
}

impl Master {
    async fn start() -> Self {
        let example =
            PathBuf::from("examples").join(format!("community{}", std::env::consts::EXE_SUFFIX));
        let binary = std::env::current_exe()
            .unwrap()
            .ancestors()
            .map(|dir| dir.join(&example))
            .find(|candidate| candidate.is_file())
            .expect("build the community example first");
        let wasm = std::fs::read(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("examples/tic-tac-toe/target/wasm32-wasip2/release/tic_tac_toe.wasm"),
        )
        .expect("build the tic-tac-toe wasm32-wasip2 rules component first");
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileScopedStore::open(dir.path()).unwrap());
        let registry = HostRegistry::new();
        let authority = LeaseCoordinator::with_duration_ms(store.clone(), 30_000).unwrap();
        let now = now_unix_ms();
        let quota = ResourceQuotas {
            cpu_millis: 10_000,
            memory_bytes: 64 * 1024 * 1024,
            bandwidth_bps: 64_000_000,
            rooms: 1,
        };
        let envelope = ScopedEnvelope {
            issuer: IssuerId::parse("supervisor-test").unwrap(),
            scope: ScopeId::parse("test-scope").unwrap(),
            run: RunId::parse("test-run").unwrap(),
            revision: 1,
            generation: 1,
            expiry_unix_ms: now + 60_000,
        };
        let latency_group = LatencyGroupId::parse("loopback").unwrap();
        for (id, rtt) in [(1_u128, 1), (2, 2)] {
            let id = HostId::new(Uuid::from_u128(id));
            registry
                .register(HostRecord {
                    id,
                    tier: ArenaTier::Community,
                    latency_group: latency_group.clone(),
                    endpoint: "local-test".into(),
                    quotas: quota,
                    usage: ResourceUsage::default(),
                    eligible: true,
                    consent: Some(
                        CommunityConsent::issue(
                            ConsentId::parse(format!("consent-{rtt}")).unwrap(),
                            id,
                            envelope.scope.clone(),
                            now,
                        )
                        .unwrap(),
                    ),
                    group_rtt_ms: rtt,
                })
                .unwrap();
        }
        let room = RoomId::new(Uuid::new_v4());
        let placement = LatencyAllocator::allocate(
            &registry,
            &PlacementRequest {
                room,
                tier: ArenaTier::Community,
                latency_group,
                quotas: quota,
                envelope: envelope.clone(),
            },
            now,
        )
        .unwrap();
        assert_eq!(placement.active, HostId::new(Uuid::from_u128(1)));
        assert_eq!(placement.standby, HostId::new(Uuid::from_u128(2)));
        for host in [placement.active, placement.standby] {
            let record = registry.operator_record(host).unwrap();
            assert_eq!(record.usage.rooms, 1);
            store.commit_host(&record).await.unwrap();
        }
        let snapshot = RoomSnapshot {
            room,
            tier: ArenaTier::Community,
            phase: RoomPhase::Active,
            envelope,
            owner: placement.active,
            standby: placement.standby,
            latency_group: placement.latency_group,
            journal_cursor: 0,
        };
        let lease = authority
            .acquire_lease(room, placement.active, placement.generation)
            .await
            .unwrap();
        store
            .commit_room(&snapshot.envelope, &snapshot)
            .await
            .unwrap();
        Self {
            _dir: dir,
            store,
            registry,
            authority,
            demand: quota,
            snapshot,
            lease,
            binary,
            wasm,
        }
    }

    fn allocation(&self, consent_expiry_unix_ms: u64) -> Allocation {
        Allocation {
            snapshot: self.snapshot.clone(),
            lease: self.lease.clone(),
            reservation: self.demand,
            consent_expiry_unix_ms,
            digest: Sha256::digest(&self.wasm).into(),
            wasm: self.wasm.clone(),
        }
    }

    async fn worker(&self) -> Worker {
        Worker::start(
            &self.binary,
            &self.store,
            self.allocation(self.snapshot.envelope.expiry_unix_ms),
        )
        .await
        .expect("worker ready")
    }

    async fn revoke_consent(&self, worker: &Worker) {
        let affected = self
            .registry
            .revoke_consent(self.snapshot.owner, now_unix_ms())
            .unwrap();
        assert_eq!(affected, vec![self.snapshot.room]);
        worker.invalidate(RegionalError::ConsentRevoked);
        let host = self.registry.operator_record(self.snapshot.owner).unwrap();
        self.store
            .commit_consent_record(host.consent.as_ref().unwrap())
            .unwrap();
        assert_eq!(
            Worker::start(
                &self.binary,
                &self.store,
                self.allocation(now_unix_ms() + 4_000)
            )
            .await
            .err(),
            Some(RegionalError::ConsentRevoked),
        );
        self.authority.revoke(&self.lease).await.unwrap();
        assert_eq!(worker.stopped().await, RegionalError::ConsentRevoked);
    }

    async fn handoff(&mut self, worker: &Worker) -> SavedCheckpoint {
        let checkpoint = worker.handoff_checkpoint(2).await.unwrap();
        self.store
            .commit_checkpoint(&checkpoint.record)
            .await
            .unwrap();
        let from_generation = self.lease.generation;
        let next = self
            .authority
            .transfer(
                &self.lease,
                &BackupTransfer {
                    room: self.snapshot.room,
                    from_generation,
                    to_generation: from_generation + 1,
                    standby: self.snapshot.standby,
                    checkpoint: checkpoint.record.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            self.authority
                .verify_owner(&self.lease, self.lease.owner, from_generation)
                .await,
            Err(RegionalError::GenerationFence),
        );
        std::mem::swap(&mut self.snapshot.owner, &mut self.snapshot.standby);
        self.snapshot.envelope.generation = next.generation;
        self.snapshot.journal_cursor = 2;
        self.store
            .commit_room(&self.snapshot.envelope, &self.snapshot)
            .await
            .unwrap();
        self.lease = next;
        checkpoint
    }
}

fn init() -> Request {
    Request::Init {
        config: json!({"matchId":"community-supervisor","players":2,"seed":1}),
    }
}

#[tokio::test]
async fn real_placement_checkpoint_handoff_and_consent_revocation() {
    let mut master = Master::start().await;
    let room = master.snapshot.room;
    let first = master.worker().await;
    first.call(room, 1, init()).await.unwrap();
    first
        .call(
            room,
            1,
            Request::Advance {
                now_ms: 1,
                dt_us: 0,
                events: json!([
                    {"type":"presence","seat":0,"online":true},
                    {"type":"presence","seat":1,"online":true}
                ]),
            },
        )
        .await
        .unwrap();
    let before = first
        .call(room, 1, Request::View { seat: 0 })
        .await
        .unwrap();
    let turn = before.value["view"]["turn"].as_u64().unwrap();
    first
        .call(
            room,
            1,
            Request::Advance {
                now_ms: 2,
                dt_us: 0,
                events: json!([{"type":"input","seat": turn,"payload":{"choice":0,"round":0}}]),
            },
        )
        .await
        .unwrap();
    let before = first
        .call(room, 1, Request::View { seat: 0 })
        .await
        .unwrap();
    assert_eq!(before.value["view"]["board"][0], 1);
    assert_eq!(
        first
            .call(RoomId::new(Uuid::new_v4()), 1, Request::View { seat: 0 })
            .await
            .err(),
        Some(RegionalError::CrossRoomSubject)
    );

    let checkpoint = master.handoff(&first).await;
    let next = master.worker().await;
    assert_eq!(
        first.call(room, 1, Request::View { seat: 0 }).await.err(),
        Some(RegionalError::GenerationFence)
    );
    assert_eq!(
        next.call(room, 1, Request::View { seat: 0 }).await.err(),
        Some(RegionalError::GenerationFence)
    );
    next.call(room, 2, init()).await.unwrap();
    next.restore_handoff(&master.store, checkpoint)
        .await
        .unwrap();
    let restored = next.call(room, 2, Request::View { seat: 0 }).await.unwrap();
    assert_eq!(restored.value["view"], before.value["view"]);
    master.revoke_consent(&next).await;
    assert_eq!(
        next.call(room, 2, Request::View { seat: 0 }).await.err(),
        Some(RegionalError::ConsentRevoked)
    );
}

#[tokio::test]
async fn invalid_allocation_and_oversized_request_fail_closed() {
    let master = Master::start().await;
    let mut allocation = master.allocation(now_unix_ms() + 5_000);
    allocation.digest[0] ^= 1;
    assert_eq!(
        Worker::start(&master.binary, &master.store, allocation)
            .await
            .err(),
        Some(RegionalError::MalformedEnvelope)
    );
    let mut allocation = master.allocation(now_unix_ms() + 5_000);
    allocation.reservation.memory_bytes += 1;
    assert_eq!(
        Worker::start(&master.binary, &master.store, allocation)
            .await
            .err(),
        Some(RegionalError::QuotaExceeded)
    );
    let mut allocation = master.allocation(now_unix_ms() + 5_000);
    allocation.lease.expires_unix_ms += 1;
    assert_eq!(
        Worker::start(&master.binary, &master.store, allocation)
            .await
            .err(),
        Some(RegionalError::GenerationFence)
    );

    let worker = master.worker().await;
    let oversized = Request::Init {
        config: json!("x".repeat(66_000)),
    };
    assert_eq!(
        worker.call(master.snapshot.room, 1, oversized).await.err(),
        Some(RegionalError::QuotaExceeded)
    );
    assert_eq!(worker.stopped().await, RegionalError::QuotaExceeded);
}

#[tokio::test]
async fn loss_event_and_idle_grant_deadline_reap_children() {
    let master = Master::start().await;
    let worker = master.worker().await;
    assert_eq!(
        worker.stop(RegionalError::BusUnavailable).await,
        RegionalError::BusUnavailable
    );
    let master = Master::start().await;
    let allocation = master.allocation(now_unix_ms() + 10_000);
    let worker = Worker::start(&master.binary, &master.store, allocation)
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(12), worker.stopped())
            .await
            .unwrap(),
        RegionalError::ExpiredGrant,
    );
}

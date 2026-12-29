//! Startup recovery for unpublished regional events.
//! One bounded sweep after hydrate. Republish only an exact current active
//! RoomSnapshot whose envelope, room, subject, scope, issuer, unexpired lease,
//! host and consent still match durable state. Fail closed on spoofing or
//! stale authority. Do not restart Community workers.

use mauri_match_service::regional::{
    EventBus, FileScopedStore, HostId, HostRecord, OwnerLease, PendingEvent, RegionalConfig,
    RegionalError, RoomPhase, RoomSnapshot, ScopedStore, Subject, SubjectChannel, now_unix_ms,
};
use std::sync::Arc;

const MAX_PAYLOAD: usize = 65_536;
const MAX_EVENT_ID: usize = 128;

pub async fn recover_unpublished(
    config: &RegionalConfig,
    store: Arc<FileScopedStore>,
    bus: Arc<dyn EventBus>,
) -> Result<(), RegionalError> {
    let events = store.unpublished_events()?;
    let mut delivery = Ok(());
    for event in events {
        let now = now_unix_ms();
        match eligible_republish(config, store.as_ref(), &event, now).await? {
            Some((lease, snapshot)) => {
                let now = now_unix_ms();
                match eligible_republish(config, store.as_ref(), &event, now).await? {
                    Some((live_lease, live_snapshot))
                        if live_lease == lease && live_snapshot == snapshot =>
                    {
                        match bus
                            .publish(
                                &live_lease,
                                &live_snapshot.envelope,
                                &event.subject,
                                &event.payload,
                            )
                            .await
                        {
                            Ok(()) => store.mark_published(&event.id).await?,
                            Err(err) => delivery = Err(err),
                        }
                    }
                    _ => {}
                }
            }
            None => {}
        }
    }
    delivery
}

async fn eligible_republish(
    config: &RegionalConfig,
    store: &FileScopedStore,
    event: &PendingEvent,
    now: u64,
) -> Result<Option<(OwnerLease, RoomSnapshot)>, RegionalError> {
    if event.published || !event_id_ok(&event.id) {
        return Ok(None);
    }
    if event.payload.is_empty() || event.payload.len() > MAX_PAYLOAD {
        return Ok(None);
    }
    if event.envelope.issuer != config.issuer || event.envelope.scope != config.scope {
        return Ok(None);
    }
    if event.subject.scope != config.scope
        || event.subject.room != event.room
        || event.subject.channel != SubjectChannel::Events
    {
        return Ok(None);
    }
    let expected = match Subject::build(&config.scope, event.room, SubjectChannel::Events) {
        Ok(subject) => subject,
        Err(_) => return Ok(None),
    };
    if event.subject != expected {
        return Ok(None);
    }
    if event.subject.bind_room(event.room, &config.scope).is_err() {
        return Ok(None);
    }
    if event.envelope.validate(now).is_err() {
        return Ok(None);
    }

    let snapshot: RoomSnapshot = match serde_json::from_slice(&event.payload) {
        Ok(snapshot) => snapshot,
        Err(_) => return Ok(None),
    };
    let exact = match serde_json::to_vec(&snapshot) {
        Ok(bytes) => bytes,
        Err(_) => return Ok(None),
    };
    if exact != event.payload {
        return Ok(None);
    }
    if snapshot.room != event.room
        || snapshot.envelope != event.envelope
        || snapshot.envelope.issuer != config.issuer
        || snapshot.envelope.scope != config.scope
        || snapshot.phase != RoomPhase::Active
    {
        return Ok(None);
    }
    if snapshot.validate(now).is_err() {
        return Ok(None);
    }

    let Some(current) = store.load_room(&config.scope, event.room).await? else {
        return Ok(None);
    };
    if current != snapshot
        || current.envelope != event.envelope
        || current.phase != RoomPhase::Active
        || current.room != event.room
        || current.owner != snapshot.owner
        || current.standby != snapshot.standby
        || current.envelope.generation != snapshot.envelope.generation
        || current.envelope.revision != snapshot.envelope.revision
    {
        return Ok(None);
    }
    if current.validate(now).is_err() {
        return Ok(None);
    }
    let current_bytes = match serde_json::to_vec(&current) {
        Ok(bytes) => bytes,
        Err(_) => return Ok(None),
    };
    if current_bytes != event.payload {
        return Ok(None);
    }

    let Some(lease) = store.load_lease(event.room).await? else {
        return Ok(None);
    };
    if lease.room != event.room
        || lease.owner != current.owner
        || lease.generation != current.envelope.generation
        || lease.generation != event.envelope.generation
    {
        return Ok(None);
    }
    if lease.validate(now).is_err() {
        return Ok(None);
    }
    if lease
        .require_owner(current.owner, current.envelope.generation, now)
        .is_err()
    {
        return Ok(None);
    }

    if !host_and_consent_valid(config, store, &current, now).await? {
        return Ok(None);
    }

    Ok(Some((lease, current)))
}

fn event_id_ok(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_EVENT_ID
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'-' || *b == b'_')
}

async fn host_and_consent_valid(
    config: &RegionalConfig,
    store: &FileScopedStore,
    snapshot: &RoomSnapshot,
    now: u64,
) -> Result<bool, RegionalError> {
    if !host_matches(config, store, snapshot.owner, snapshot, now).await? {
        return Ok(false);
    }
    host_matches(config, store, snapshot.standby, snapshot, now).await
}

async fn host_matches(
    config: &RegionalConfig,
    store: &FileScopedStore,
    host: HostId,
    snapshot: &RoomSnapshot,
    now: u64,
) -> Result<bool, RegionalError> {
    let Some(record) = load_host_with_consent(store, host).await? else {
        return Ok(false);
    };
    if record.id != host
        || record.tier != snapshot.tier
        || record.latency_group != snapshot.latency_group
    {
        return Ok(false);
    }
    if record.validate().is_err() {
        return Ok(false);
    }
    if record.tier.requires_community_consent() {
        let Some(consent) = record.consent.as_ref() else {
            return Ok(false);
        };
        if consent.granted_unix_ms == 0 || consent.granted_unix_ms > now {
            return Ok(false);
        }
        if consent.require_active(record.id, &config.scope).is_err() {
            return Ok(false);
        }
        if consent.scope != snapshot.envelope.scope {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn load_host_with_consent(
    store: &FileScopedStore,
    host: HostId,
) -> Result<Option<HostRecord>, RegionalError> {
    let Some(mut record) = store.load_host(host).await? else {
        return Ok(None);
    };
    if record.tier.requires_community_consent() {
        let Some(entry) = record.consent.as_ref() else {
            return Ok(Some(record));
        };
        match store.load_consent_record(entry.id.as_str())? {
            Some(stored) => record.consent = Some(stored),
            None => record.consent = None,
        }
    } else if let Some(consent) = record.consent.as_ref() {
        if let Some(stored) = store.load_consent_record(consent.id.as_str())? {
            record.consent = Some(stored);
        }
    }
    Ok(Some(record))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mauri_match_service::regional::{
        ArenaTier, CommunityConsent, ConsentId, HostId, IssuerId, LatencyGroupId, OwnerLease,
        ResourceQuotas, ResourceUsage, RunId, ScopeId, ScopedEnvelope, Subscription,
    };
    use std::sync::Mutex as StdMutex;

    struct MemoryBus {
        issuer: IssuerId,
        scope: ScopeId,
        published: StdMutex<Vec<Vec<u8>>>,
        subscribes: StdMutex<u32>,
        fail_publish: StdMutex<bool>,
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
            *self
                .subscribes
                .lock()
                .map_err(|_| RegionalError::StoreConflict)? += 1;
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
            if *self
                .fail_publish
                .lock()
                .map_err(|_| RegionalError::StoreConflict)?
            {
                return Err(RegionalError::BusUnavailable);
            }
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

    struct Fixture {
        _dir: tempfile::TempDir,
        config: RegionalConfig,
        store: Arc<FileScopedStore>,
        bus: Arc<MemoryBus>,
        room: mauri_match_service::regional::RoomId,
        snapshot: RoomSnapshot,
        lease: OwnerLease,
    }

    fn quotas() -> ResourceQuotas {
        ResourceQuotas {
            cpu_millis: 1000,
            memory_bytes: 2048,
            bandwidth_bps: 3000,
            rooms: 8,
        }
    }

    fn host(id: HostId, endpoint: &str, scope: &ScopeId, community: bool) -> HostRecord {
        let mut record = HostRecord {
            id,
            tier: if community {
                ArenaTier::Community
            } else {
                ArenaTier::Dedicated
            },
            latency_group: LatencyGroupId::parse("lat-a").unwrap(),
            endpoint: endpoint.into(),
            quotas: quotas(),
            usage: ResourceUsage::default(),
            eligible: true,
            consent: None,
            group_rtt_ms: 1,
        };
        if community {
            record.consent = Some(
                CommunityConsent::issue(
                    ConsentId::parse(format!("c-{}", id.as_uuid().as_u128() % 1000)).unwrap(),
                    id,
                    scope.clone(),
                    1,
                )
                .unwrap(),
            );
        }
        record
    }

    fn envelope(
        issuer: &IssuerId,
        scope: &ScopeId,
        revision: u64,
        generation: u64,
    ) -> ScopedEnvelope {
        ScopedEnvelope {
            issuer: issuer.clone(),
            scope: scope.clone(),
            run: RunId::parse("run-a").unwrap(),
            revision,
            generation,
            expiry_unix_ms: now_unix_ms().saturating_add(60_000),
        }
    }

    async fn make_fixture(community: bool) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let issuer = IssuerId::parse("issuer-a").unwrap();
        let scope = ScopeId::parse("scope-a").unwrap();
        let config = RegionalConfig::new(
            dir.path().join("data"),
            "nats://127.0.0.1:4222".into(),
            "local-operator".into(),
            "local-issuer".into(),
            issuer.clone(),
            scope.clone(),
        )
        .unwrap();
        let store = Arc::new(FileScopedStore::open(&config.data_dir).unwrap());
        let bus = Arc::new(MemoryBus {
            issuer: issuer.clone(),
            scope: scope.clone(),
            published: StdMutex::new(Vec::new()),
            subscribes: StdMutex::new(0),
            fail_publish: StdMutex::new(false),
        });
        let owner = HostId::parse("550e8400-e29b-41d4-a716-446655440001").unwrap();
        let standby = HostId::parse("550e8400-e29b-41d4-a716-446655440002").unwrap();
        store
            .commit_host(&host(owner, "127.0.0.1:9", &scope, community))
            .await
            .unwrap();
        store
            .commit_host(&host(standby, "127.0.0.1:10", &scope, community))
            .await
            .unwrap();
        let room = mauri_match_service::regional::RoomId::parse(
            "550e8400-e29b-41d4-a716-446655440000",
        )
        .unwrap();
        let snapshot = RoomSnapshot {
            room,
            tier: if community {
                ArenaTier::Community
            } else {
                ArenaTier::Dedicated
            },
            phase: RoomPhase::Active,
            envelope: envelope(&issuer, &scope, 1, 1),
            owner,
            standby,
            latency_group: LatencyGroupId::parse("lat-a").unwrap(),
            journal_cursor: 0,
        };
        store
            .commit_room(&snapshot.envelope, &snapshot)
            .await
            .unwrap();
        let lease = OwnerLease {
            room,
            owner,
            generation: 1,
            expires_unix_ms: now_unix_ms().saturating_add(60_000),
        };
        store.commit_lease(&lease).await.unwrap();
        Fixture {
            _dir: dir,
            config,
            store,
            bus,
            room,
            snapshot,
            lease,
        }
    }

    async fn enqueue_snapshot(fixture: &Fixture, snapshot: &RoomSnapshot) {
        let payload = serde_json::to_vec(snapshot).unwrap();
        let event = PendingEvent {
            id: format!(
                "{}-{}-{}",
                snapshot.room, snapshot.envelope.generation, snapshot.envelope.revision
            ),
            envelope: snapshot.envelope.clone(),
            room: snapshot.room,
            subject: Subject::build(&fixture.config.scope, snapshot.room, SubjectChannel::Events)
                .unwrap(),
            payload,
            published: false,
        };
        fixture.store.enqueue_pending(&event).await.unwrap();
    }

    fn bus_dyn(bus: &Arc<MemoryBus>) -> Arc<dyn EventBus> {
        bus.clone()
    }

    #[tokio::test]
    async fn retry_after_publish_failure_preserves_then_marks() {
        let fixture = make_fixture(false).await;
        enqueue_snapshot(&fixture, &fixture.snapshot).await;
        *fixture.bus.fail_publish.lock().unwrap() = true;
        let failed = recover_unpublished(
            &fixture.config,
            Arc::clone(&fixture.store),
            bus_dyn(&fixture.bus),
        )
        .await;
        assert_eq!(failed, Err(RegionalError::BusUnavailable));
        assert_eq!(fixture.store.unpublished_events().unwrap().len(), 1);
        assert!(fixture.bus.published.lock().unwrap().is_empty());

        *fixture.bus.fail_publish.lock().unwrap() = false;
        recover_unpublished(
            &fixture.config,
            Arc::clone(&fixture.store),
            bus_dyn(&fixture.bus),
        )
        .await
        .unwrap();
        assert!(fixture.store.unpublished_events().unwrap().is_empty());
        let published = fixture.bus.published.lock().unwrap();
        assert_eq!(published.len(), 1);
        assert_eq!(
            published[0],
            serde_json::to_vec(&fixture.snapshot).unwrap()
        );
        assert_eq!(*fixture.bus.subscribes.lock().unwrap(), 0);
    }

    #[tokio::test]
    async fn stale_generation_is_not_republished() {
        let fixture = make_fixture(false).await;
        enqueue_snapshot(&fixture, &fixture.snapshot).await;

        let mut next = fixture.snapshot.clone();
        next.envelope.generation = 2;
        next.envelope.revision = 1;
        fixture
            .store
            .commit_room(&next.envelope, &next)
            .await
            .unwrap();
        let next_lease = OwnerLease {
            generation: 2,
            expires_unix_ms: now_unix_ms().saturating_add(60_000),
            ..fixture.lease.clone()
        };
        fixture.store.commit_lease(&next_lease).await.unwrap();

        recover_unpublished(
            &fixture.config,
            Arc::clone(&fixture.store),
            bus_dyn(&fixture.bus),
        )
        .await
        .unwrap();
        assert_eq!(fixture.store.unpublished_events().unwrap().len(), 1);
        assert!(fixture.bus.published.lock().unwrap().is_empty());
        assert_eq!(*fixture.bus.subscribes.lock().unwrap(), 0);
        let _ = fixture.room;
    }

    #[tokio::test]
    async fn idle_recovery_issues_no_bus_requests() {
        let fixture = make_fixture(false).await;
        let before = fixture.store.counters().unwrap();
        recover_unpublished(
            &fixture.config,
            Arc::clone(&fixture.store),
            bus_dyn(&fixture.bus),
        )
        .await
        .unwrap();
        recover_unpublished(
            &fixture.config,
            Arc::clone(&fixture.store),
            bus_dyn(&fixture.bus),
        )
        .await
        .unwrap();
        assert_eq!(fixture.store.counters().unwrap(), before);
        assert!(fixture.bus.published.lock().unwrap().is_empty());
        assert_eq!(*fixture.bus.subscribes.lock().unwrap(), 0);
        assert!(fixture.store.unpublished_events().unwrap().is_empty());
    }

    #[tokio::test]
    async fn spoofed_payload_and_revoked_community_consent_fail_closed() {
        let fixture = make_fixture(true).await;
        let mut spoofed = fixture.snapshot.clone();
        spoofed.owner = fixture.snapshot.standby;
        spoofed.standby = fixture.snapshot.owner;
        enqueue_snapshot(&fixture, &spoofed).await;
        recover_unpublished(
            &fixture.config,
            Arc::clone(&fixture.store),
            bus_dyn(&fixture.bus),
        )
        .await
        .unwrap();
        assert_eq!(fixture.store.unpublished_events().unwrap().len(), 1);
        assert!(fixture.bus.published.lock().unwrap().is_empty());

        let clean = make_fixture(true).await;
        enqueue_snapshot(&clean, &clean.snapshot).await;
        let mut owner = clean
            .store
            .load_host(clean.snapshot.owner)
            .await
            .unwrap()
            .unwrap();
        owner.consent.as_mut().unwrap().revoke(2).unwrap();
        clean
            .store
            .commit_consent_record(owner.consent.as_ref().unwrap())
            .unwrap();
        recover_unpublished(&clean.config, Arc::clone(&clean.store), bus_dyn(&clean.bus))
            .await
            .unwrap();
        assert_eq!(clean.store.unpublished_events().unwrap().len(), 1);
        assert!(clean.bus.published.lock().unwrap().is_empty());
        assert_eq!(*clean.bus.subscribes.lock().unwrap(), 0);
    }
}

//! Integration checks for the isolated regional master.
//! Uses disposable data dirs and the public `mauri_match_service::regional` API.
//! Production `DATABASE_URL`, match tables and provider credentials stay unset.

use mauri_match_service::regional::{
    self, ArenaTier, Capability, CapabilityCheck, CommunityConsent, FileScopedStore, Grant,
    GrantId, GrantTable, GrantVerifier, HostId, HostRecord, HostRegistry, IdempotencyKey,
    IssuerId, LatencyAllocator, LatencyGroupId, OfficialResultSubmission, OwnerLease,
    PlacementRequest, RegionalConfig, RegionalError, ResourceQuotas, ResourceUsage, ResultTrust,
    ResultTrustValidator, RoomId, RunId, ScopeId, ScopedEnvelope, ScopedStore,
    SignedCapabilityCheck, trust,
};
use std::path::Path;
use uuid::Uuid;

const NOW: u64 = 1_700_000_000_000;
const EXPIRY: u64 = 1_800_000_000_000;

fn issuer() -> IssuerId {
    IssuerId::parse("issuer-a").unwrap()
}

fn other_issuer() -> IssuerId {
    IssuerId::parse("issuer-b").unwrap()
}

fn scope() -> ScopeId {
    ScopeId::parse("scope-a").unwrap()
}

fn other_scope() -> ScopeId {
    ScopeId::parse("scope-b").unwrap()
}

fn run() -> RunId {
    RunId::parse("run-a").unwrap()
}

fn room() -> RoomId {
    RoomId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440000))
}

fn other_room() -> RoomId {
    RoomId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440099))
}

fn host_a() -> HostId {
    HostId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440001))
}

fn host_b() -> HostId {
    HostId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440002))
}

fn group() -> LatencyGroupId {
    LatencyGroupId::parse("lat-a").unwrap()
}

fn quotas() -> ResourceQuotas {
    ResourceQuotas {
        cpu_millis: 2_000,
        memory_bytes: 4_096,
        bandwidth_bps: 8_000,
        rooms: 4,
    }
}

fn demand() -> ResourceQuotas {
    ResourceQuotas {
        cpu_millis: 500,
        memory_bytes: 1_024,
        bandwidth_bps: 2_000,
        rooms: 1,
    }
}

fn envelope(scope: ScopeId, generation: u64, revision: u64) -> ScopedEnvelope {
    ScopedEnvelope {
        issuer: issuer(),
        scope,
        run: run(),
        revision,
        generation,
        expiry_unix_ms: EXPIRY,
    }
}

fn dedicated_host(id: HostId, cpu_usage: u32, cpu_quota: u32) -> HostRecord {
    HostRecord {
        id,
        tier: ArenaTier::Dedicated,
        latency_group: group(),
        endpoint: format!("127.0.0.1:{}", 4_000 + (id.as_uuid().as_u128() % 50) as u16),
        quotas: ResourceQuotas {
            cpu_millis: cpu_quota,
            ..quotas()
        },
        usage: ResourceUsage {
            cpu_millis: cpu_usage,
            ..ResourceUsage::default()
        },
        eligible: true,
        consent: None,
        group_rtt_ms: 8,
    }
}

fn community_host(id: HostId, host_scope: ScopeId) -> HostRecord {
    let consent = CommunityConsent::issue(
        regional::ConsentId::parse(format!("consent-{}", &id.to_string()[..8])).unwrap(),
        id,
        host_scope,
        1,
    )
    .unwrap();
    HostRecord {
        id,
        tier: ArenaTier::Community,
        latency_group: group(),
        endpoint: "127.0.0.1:4100".into(),
        quotas: quotas(),
        usage: ResourceUsage::default(),
        eligible: true,
        consent: Some(consent),
        group_rtt_ms: 8,
    }
}

fn join_grant(room: RoomId, scope: ScopeId) -> Grant {
    Grant {
        id: GrantId::parse("grant-join-1").unwrap(),
        issuer: issuer(),
        scope,
        room,
        capability: Capability::JoinRoom,
        expiry_unix_ms: EXPIRY,
        revoked: false,
    }
}

fn official_submission(room: RoomId, key: &str) -> OfficialResultSubmission {
    OfficialResultSubmission {
        room,
        idempotency_key: IdempotencyKey::parse(key).unwrap(),
        envelope: envelope(scope(), 1, 1),
        trust: ResultTrust::TrustedOfficial,
        tier: ArenaTier::Official,
        payload: b"official-score".to_vec(),
    }
}

fn owner_lease(room: RoomId, owner: HostId) -> OwnerLease {
    OwnerLease {
        room,
        owner,
        generation: 1,
        expires_unix_ms: EXPIRY,
    }
}

fn disposable_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("mauri-regional-")
        .tempdir()
        .unwrap()
}

fn assert_under(root: &Path, path: &Path) {
    let root = root.canonicalize().unwrap();
    let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    assert!(
        path.starts_with(&root),
        "regional path {} escaped disposable root {}",
        path.display(),
        root.display()
    );
}

#[test]
fn scoped_admission_fails_closed_across_scope_and_store() {
    let dir = disposable_dir();
    let store = FileScopedStore::open(dir.path()).unwrap();
    assert_under(dir.path(), store.root());

    let grant = join_grant(room(), scope());
    let mut table = GrantTable::default();
    table.insert(grant.clone()).unwrap();
    let expected = CapabilityCheck {
        issuer: issuer(),
        scope: scope(),
        room: room(),
        capability: Capability::JoinRoom,
    };
    regional::verify_capability(&table, &grant.id, &expected, NOW).unwrap();

    let wrong_scope = CapabilityCheck {
        scope: other_scope(),
        ..expected.clone()
    };
    assert_eq!(
        regional::verify_capability(&table, &grant.id, &wrong_scope, NOW),
        Err(RegionalError::WrongScope)
    );
    let wrong_room = CapabilityCheck {
        room: other_room(),
        ..expected.clone()
    };
    assert_eq!(
        regional::verify_capability(&table, &grant.id, &wrong_room, NOW),
        Err(RegionalError::WrongRoom)
    );
    let wrong_issuer = CapabilityCheck {
        issuer: other_issuer(),
        ..expected
    };
    assert_eq!(
        regional::verify_capability(&table, &grant.id, &wrong_issuer, NOW),
        Err(RegionalError::WrongIssuer)
    );

    let verifier = GrantVerifier::new(b"local-issuer").unwrap();
    let signed = verifier.sign(&grant, &run()).unwrap();
    let signed_ok = SignedCapabilityCheck {
        issuer: issuer(),
        scope: scope(),
        room: room(),
        run: run(),
        capability: Capability::JoinRoom,
    };
    verifier
        .verify(&table, &grant.id, &signed.mac, &signed_ok, NOW)
        .unwrap();
    let signed_wrong_scope = SignedCapabilityCheck {
        scope: other_scope(),
        ..signed_ok.clone()
    };
    assert_eq!(
        verifier.verify(&table, &grant.id, &signed.mac, &signed_wrong_scope, NOW),
        Err(RegionalError::WrongScope)
    );

    let registry = HostRegistry::new();
    registry.register(community_host(host_a(), scope())).unwrap();
    registry.register(community_host(host_b(), scope())).unwrap();
    assert_eq!(
        registry
            .eligible_hosts(ArenaTier::Community, &group(), &scope(), NOW)
            .unwrap()
            .len(),
        2
    );
    assert!(
        registry
            .eligible_hosts(ArenaTier::Community, &group(), &other_scope(), NOW)
            .unwrap()
            .is_empty()
    );

    let request = PlacementRequest {
        room: room(),
        tier: ArenaTier::Community,
        latency_group: group(),
        quotas: demand(),
        envelope: envelope(other_scope(), 1, 1),
    };
    assert_eq!(
        LatencyAllocator::allocate(&registry, &request, NOW),
        Err(RegionalError::MissingStandby)
    );

    let admitted = PlacementRequest {
        envelope: envelope(scope(), 1, 1),
        ..request
    };
    let decision = LatencyAllocator::allocate(&registry, &admitted, NOW).unwrap();
    assert_ne!(decision.active, decision.standby);
    assert_eq!(registry.room_count().unwrap(), 1);

    let snapshot = regional::RoomSnapshot {
        room: room(),
        tier: ArenaTier::Community,
        phase: regional::RoomPhase::Lobby,
        envelope: envelope(scope(), 1, 1),
        owner: decision.active,
        standby: decision.standby,
        latency_group: group(),
        journal_cursor: 0,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        store
            .commit_room(&snapshot.envelope, &snapshot)
            .await
            .unwrap();
        assert!(
            store
                .load_room(&scope(), room())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .load_room(&other_scope(), room())
                .await
                .unwrap()
                .is_none()
        );
    });
}

#[test]
fn consent_revoke_is_immediate_and_durable() {
    let dir = disposable_dir();
    let store = FileScopedStore::open(dir.path()).unwrap();
    let registry = HostRegistry::new();
    let first = community_host(host_a(), scope());
    let second = community_host(host_b(), scope());
    let consent_id = first.consent.as_ref().unwrap().id.as_str().to_string();
    registry.register(first.clone()).unwrap();
    registry.register(second.clone()).unwrap();
    store.commit_host_record(&first).unwrap();
    store.commit_host_record(&second).unwrap();

    let request = PlacementRequest {
        room: room(),
        tier: ArenaTier::Community,
        latency_group: group(),
        quotas: demand(),
        envelope: envelope(scope(), 1, 1),
    };
    LatencyAllocator::allocate(&registry, &request, NOW).unwrap();

    let affected = registry.revoke_consent(host_a(), NOW).unwrap();
    assert_eq!(affected, vec![room()]);
    assert_eq!(
        registry.rooms_needing_fenced_transfer().unwrap(),
        vec![room()]
    );
    assert!(!registry.operator_record(host_a()).unwrap().eligible);
    assert_eq!(
        registry
            .operator_record(host_a())
            .unwrap()
            .consent
            .as_ref()
            .unwrap()
            .require_active(host_a(), &scope()),
        Err(RegionalError::ConsentRevoked)
    );
    assert_eq!(
        registry.reserve(host_a(), &demand()),
        Err(RegionalError::ConsentRevoked)
    );

    let remaining = registry
        .eligible_hosts(ArenaTier::Community, &group(), &scope(), NOW)
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id, host_b());
    assert_eq!(
        LatencyAllocator::allocate(
            &registry,
            &PlacementRequest {
                room: other_room(),
                ..request
            },
            NOW
        ),
        Err(RegionalError::MissingStandby)
    );

    let mut revoked = first.consent.clone().unwrap();
    revoked.revoke(NOW).unwrap();
    store.commit_consent_record(&revoked).unwrap();
    drop(store);

    let reopened = FileScopedStore::open(dir.path()).unwrap();
    let loaded = reopened
        .load_consent_record(&consent_id)
        .unwrap()
        .expect("revoked consent survives reopen");
    assert_eq!(
        loaded.require_active(host_a(), &scope()),
        Err(RegionalError::ConsentRevoked)
    );
    assert!(!loaded.is_active());
}

#[test]
fn failed_reserve_leaves_usage_unchanged() {
    let registry = HostRegistry::new();
    registry
        .register(dedicated_host(host_a(), 0, 2_000))
        .unwrap();
    let before = registry.operator_record(host_a()).unwrap().usage;

    let too_big = ResourceQuotas {
        cpu_millis: 4_000,
        ..demand()
    };
    assert_eq!(
        registry.reserve(host_a(), &too_big),
        Err(RegionalError::QuotaExceeded)
    );
    assert_eq!(registry.operator_record(host_a()).unwrap().usage, before);

    registry.set_eligible(host_a(), false).unwrap();
    assert_eq!(
        registry.reserve(host_a(), &demand()),
        Err(RegionalError::ConsentRevoked)
    );
    assert_eq!(registry.operator_record(host_a()).unwrap().usage, before);
}

#[test]
fn quota_rollback_restores_active_after_failed_standby_reserve() {
    let registry = HostRegistry::new();
    // Healthy active candidate.
    registry
        .register(dedicated_host(host_a(), 0, 2_000))
        .unwrap();
    // Standby still passes saturating admission, then checked reserve overflows.
    registry
        .register(HostRecord {
            group_rtt_ms: 20,
            ..dedicated_host(host_b(), u32::MAX, u32::MAX)
        })
        .unwrap();

    let request = PlacementRequest {
        room: room(),
        tier: ArenaTier::Dedicated,
        latency_group: group(),
        quotas: demand(),
        envelope: envelope(scope(), 1, 1),
    };
    let before_a = registry.operator_record(host_a()).unwrap().usage;
    let before_b = registry.operator_record(host_b()).unwrap().usage;

    assert_eq!(
        LatencyAllocator::allocate(&registry, &request, NOW),
        Err(RegionalError::QuotaExceeded)
    );
    assert_eq!(
        registry.operator_record(host_a()).unwrap().usage,
        before_a,
        "failed standby reserve must roll the active reservation back"
    );
    assert_eq!(registry.operator_record(host_b()).unwrap().usage, before_b);
    assert_eq!(registry.room_count().unwrap(), 0);
    assert!(registry.reserved_hosts().unwrap().is_empty());
}

#[test]
fn results_reject_untrusted_private_and_non_official() {
    let validator = ResultTrustValidator::new(issuer(), scope());
    let lease = owner_lease(room(), host_a());
    let env = envelope(scope(), 1, 1);
    let official = official_submission(room(), "idem-official");
    validator
        .accept_for_ratings(&official, &env, &lease, host_a(), NOW)
        .unwrap();
    trust::reject_untrusted_tier(ArenaTier::Official, ResultTrust::TrustedOfficial).unwrap();

    let private = OfficialResultSubmission {
        trust: ResultTrust::PrivateUntrusted,
        ..official.clone()
    };
    assert_eq!(
        validator.accept_for_ratings(&private, &env, &lease, host_a(), NOW),
        Err(RegionalError::UntrustedResult)
    );
    for tier in [ArenaTier::Player, ArenaTier::Community, ArenaTier::Dedicated] {
        let rejected = OfficialResultSubmission {
            tier,
            ..official.clone()
        };
        assert_eq!(
            rejected.accept_for_ratings(NOW),
            Err(RegionalError::UntrustedResult)
        );
        assert_eq!(
            validator.accept_for_ratings(&rejected, &env, &lease, host_a(), NOW),
            Err(RegionalError::UntrustedResult)
        );
        assert_eq!(
            trust::reject_untrusted_tier(tier, ResultTrust::TrustedOfficial),
            Err(RegionalError::UntrustedResult)
        );
    }

    let empty = OfficialResultSubmission {
        payload: Vec::new(),
        ..official.clone()
    };
    assert_eq!(
        validator.accept_for_ratings(&empty, &env, &lease, host_a(), NOW),
        Err(RegionalError::UntrustedResult)
    );
    assert_eq!(
        validator.accept_for_ratings(&official, &env, &lease, host_b(), NOW),
        Err(RegionalError::NotOwner)
    );
    let foreign_scope = OfficialResultSubmission {
        envelope: envelope(other_scope(), 1, 1),
        ..official
    };
    assert_eq!(
        validator.accept_for_ratings(&foreign_scope, &env, &lease, host_a(), NOW),
        Err(RegionalError::WrongScope)
    );
}

#[tokio::test]
async fn official_idempotence_survives_store_reopen() {
    let dir = disposable_dir();
    let validator = ResultTrustValidator::new(issuer(), scope());
    let lease = owner_lease(room(), host_a());
    let env = envelope(scope(), 1, 1);
    let official = official_submission(room(), "idem-reopen");
    let rejected = OfficialResultSubmission {
        trust: ResultTrust::PrivateUntrusted,
        idempotency_key: IdempotencyKey::parse("idem-private").unwrap(),
        ..official.clone()
    };

    {
        let store = FileScopedStore::open(dir.path()).unwrap();
        assert_eq!(
            validator
                .commit_durable(&store, &rejected, &env, &lease, host_a(), NOW)
                .await,
            Err(RegionalError::UntrustedResult)
        );
        assert!(
            store
                .lookup_idempotency(rejected.idempotency_key.as_str())
                .await
                .unwrap()
                .is_none()
        );
        validator
            .commit_durable(&store, &official, &env, &lease, host_a(), NOW)
            .await
            .unwrap();
        assert_eq!(
            store
                .lookup_idempotency(official.idempotency_key.as_str())
                .await
                .unwrap(),
            Some((room(), 1, 1))
        );
    }

    let reopened = FileScopedStore::open(dir.path()).unwrap();
    assert_under(dir.path(), reopened.root());
    assert_eq!(
        reopened
            .lookup_idempotency(official.idempotency_key.as_str())
            .await
            .unwrap(),
        Some((room(), 1, 1))
    );
    assert_eq!(
        validator
            .commit_durable(&reopened, &official, &env, &lease, host_a(), NOW)
            .await,
        Err(RegionalError::DuplicateResult)
    );
    let other = OfficialResultSubmission {
        room: other_room(),
        ..official.clone()
    };
    let other_lease = owner_lease(other_room(), host_a());
    assert_eq!(
        reopened
            .commit_idempotency(official.idempotency_key.as_str(), other_room(), 1, 2)
            .await,
        Err(RegionalError::WrongRoom)
    );
    assert_eq!(
        validator
            .commit_durable(&reopened, &other, &env, &other_lease, host_a(), NOW)
            .await,
        Err(RegionalError::DuplicateResult)
    );
}

#[test]
fn no_production_access_stays_on_disposable_paths() {
    let dir = disposable_dir();
    let store = FileScopedStore::open(dir.path()).unwrap();
    assert_under(dir.path(), store.root());
    assert!(matches!(
        FileScopedStore::open(""),
        Err(RegionalError::ConfigInvalid)
    ));

    let config = RegionalConfig::new(
        dir.path(),
        "nats://127.0.0.1:4222".into(),
        "local-operator".into(),
        "local-issuer".into(),
        issuer(),
        scope(),
    )
    .unwrap();
    assert_under(dir.path(), &config.data_dir);
    assert!(config.nats_url.starts_with("nats://127.0.0.1"));
    assert_eq!(
        RegionalConfig::new(
            dir.path(),
            "postgres://example".into(),
            "local-operator".into(),
            "local-issuer".into(),
            issuer(),
            scope(),
        )
        .unwrap_err(),
        RegionalError::ConfigInvalid
    );

    store
        .commit_host_record(&dedicated_host(host_a(), 0, 2_000))
        .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let loaded = runtime
        .block_on(store.load_host(host_a()))
        .unwrap()
        .unwrap();
    let public = serde_json::to_value(loaded.public_view()).unwrap();
    assert!(public.get("endpoint").is_none());
    assert!(public.get("quotas").is_none());
    assert!(public.get("consent").is_none());

    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let path = entry.unwrap().path();
        assert_under(dir.path(), &path);
        let name = path.file_name().unwrap().to_string_lossy();
        assert_ne!(name, "matches.sql");
        assert!(!name.contains("DATABASE_URL"));
    }
}

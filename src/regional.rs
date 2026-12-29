//! Standalone M4–M6 regional room master contract.
//! Isolated opt-in service: durable scoped state before NATS events, subscribe
//! then snapshot, owner-only publish, fail-closed grants. Production matches
//! stay outside this module. Host addresses stay operator-only.

use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fmt,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

pub mod authority;
pub mod bus;
pub mod placement;
pub mod registry;
pub mod store;
pub mod trust;

pub use placement::LatencyAllocator;
pub use registry::HostRegistry;
pub use store::{FileScopedStore, IdempotencyRecord, QuotaState, StoreCounters};
pub use trust::{
    GrantVerifier, ResultTrustValidator, SignedCapabilityCheck, SignedGrant,
};

/// Process-local room bound, matching the distributed room master.
pub const MAX_ROOMS: usize = 128;
/// Owner lease duration in milliseconds. Only the owner expires on this clock.
pub const OWNER_LEASE_MS: u64 = 4_000;
/// NATS subject prefix. Tokens never include wildcards.
pub const SUBJECT_PREFIX: &str = "arena.regional.v1";

pub const ENV_DATA_DIR: &str = "MAURI_REGIONAL_DATA_DIR";
pub const ENV_NATS_URL: &str = "MAURI_REGIONAL_NATS_URL";
pub const ENV_OPERATOR_KEY: &str = "MAURI_REGIONAL_OPERATOR_KEY";
pub const ENV_ISSUER_KEY: &str = "MAURI_REGIONAL_ISSUER_KEY";
pub const ENV_ISSUER_ID: &str = "MAURI_REGIONAL_ISSUER_ID";
pub const ENV_SCOPE: &str = "MAURI_REGIONAL_SCOPE";

const MAX_TOKEN: usize = 64;
const MAX_ENDPOINT: usize = 256;
const MAX_PAYLOAD: usize = 65_536;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegionalError {
    RoomLimit,
    MalformedId,
    MalformedEnvelope,
    StaleEnvelope,
    UnknownGrant,
    MalformedGrant,
    WrongIssuer,
    WrongScope,
    WrongRoom,
    RevokedGrant,
    ExpiredGrant,
    UnknownCapability,
    QuotaExceeded,
    InvalidQuota,
    ConsentRequired,
    ConsentRevoked,
    MissingStandby,
    DuplicateHost,
    WrongLatencyGroup,
    GenerationFence,
    MissingCheckpoint,
    LeaseExpired,
    NotOwner,
    UntrustedResult,
    DuplicateResult,
    CrossRoomSubject,
    WildcardSubject,
    MalformedSubject,
    ConfigMissing,
    ConfigInvalid,
    StoreConflict,
    BusUnavailable,
}

impl RegionalError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::RoomLimit => "room_limit",
            Self::MalformedId => "malformed_id",
            Self::MalformedEnvelope => "malformed_envelope",
            Self::StaleEnvelope => "stale_envelope",
            Self::UnknownGrant => "unknown_grant",
            Self::MalformedGrant => "malformed_grant",
            Self::WrongIssuer => "wrong_issuer",
            Self::WrongScope => "wrong_scope",
            Self::WrongRoom => "wrong_room",
            Self::RevokedGrant => "revoked_grant",
            Self::ExpiredGrant => "expired_grant",
            Self::UnknownCapability => "unknown_capability",
            Self::QuotaExceeded => "quota_exceeded",
            Self::InvalidQuota => "invalid_quota",
            Self::ConsentRequired => "consent_required",
            Self::ConsentRevoked => "consent_revoked",
            Self::MissingStandby => "missing_standby",
            Self::DuplicateHost => "duplicate_host",
            Self::WrongLatencyGroup => "wrong_latency_group",
            Self::GenerationFence => "generation_fence",
            Self::MissingCheckpoint => "missing_checkpoint",
            Self::LeaseExpired => "lease_expired",
            Self::NotOwner => "not_owner",
            Self::UntrustedResult => "untrusted_result",
            Self::DuplicateResult => "duplicate_result",
            Self::CrossRoomSubject => "cross_room_subject",
            Self::WildcardSubject => "wildcard_subject",
            Self::MalformedSubject => "malformed_subject",
            Self::ConfigMissing => "config_missing",
            Self::ConfigInvalid => "config_invalid",
            Self::StoreConflict => "store_conflict",
            Self::BusUnavailable => "bus_unavailable",
        }
    }
}

impl fmt::Display for RegionalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for RegionalError {}

fn token_ok(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_TOKEN
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'-' || *b == b'_')
}

fn reject_wildcard(value: &str) -> Result<(), RegionalError> {
    if value.contains('*') || value.contains('>') || value.contains('.') || value.contains(' ') {
        return Err(RegionalError::WildcardSubject);
    }
    Ok(())
}

macro_rules! token_id {
    ($name:ident) => {
        #[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn parse(value: impl Into<String>) -> Result<Self, RegionalError> {
                let value = value.into();
                reject_wildcard(&value).map_err(|_| RegionalError::MalformedId)?;
                if !token_ok(&value) {
                    return Err(RegionalError::MalformedId);
                }
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

token_id!(IssuerId);
token_id!(ScopeId);
token_id!(RunId);
token_id!(GrantId);
token_id!(ConsentId);
token_id!(LatencyGroupId);
token_id!(IdempotencyKey);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RoomId(Uuid);

impl RoomId {
    pub fn new(id: Uuid) -> Self {
        Self(id)
    }

    pub fn parse(value: &str) -> Result<Self, RegionalError> {
        reject_wildcard(value).map_err(|_| RegionalError::MalformedId)?;
        Uuid::parse_str(value)
            .map(Self)
            .map_err(|_| RegionalError::MalformedId)
    }

    pub fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for RoomId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HostId(Uuid);

impl HostId {
    pub fn new(id: Uuid) -> Self {
        Self(id)
    }

    pub fn parse(value: &str) -> Result<Self, RegionalError> {
        reject_wildcard(value).map_err(|_| RegionalError::MalformedId)?;
        Uuid::parse_str(value)
            .map(Self)
            .map_err(|_| RegionalError::MalformedId)
    }

    pub fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for HostId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Arena placement tiers. Ratings accept trusted official results only.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArenaTier {
    Player,
    Community,
    Dedicated,
    Official,
}

impl ArenaTier {
    pub fn parse(value: &str) -> Result<Self, RegionalError> {
        match value {
            "player" => Ok(Self::Player),
            "community" => Ok(Self::Community),
            "dedicated" => Ok(Self::Dedicated),
            "official" => Ok(Self::Official),
            _ => Err(RegionalError::MalformedId),
        }
    }

    pub fn requires_community_consent(self) -> bool {
        matches!(self, Self::Community)
    }

    pub fn accepts_ratings(self) -> bool {
        matches!(self, Self::Official)
    }
}

/// Durable scoped envelope. Every stored record and bus event carries this.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScopedEnvelope {
    pub issuer: IssuerId,
    pub scope: ScopeId,
    pub run: RunId,
    pub revision: u64,
    pub generation: u64,
    pub expiry_unix_ms: u64,
}

impl ScopedEnvelope {
    pub fn validate(&self, now_unix_ms: u64) -> Result<(), RegionalError> {
        if self.revision == 0 || self.generation == 0 || self.expiry_unix_ms == 0 {
            return Err(RegionalError::MalformedEnvelope);
        }
        if now_unix_ms >= self.expiry_unix_ms {
            return Err(RegionalError::ExpiredGrant);
        }
        Ok(())
    }

    /// Same issuer, scope and run. Generation never decreases. Equal generation
    /// requires a strictly greater revision. A new generation fences the old one.
    pub fn succeeds(&self, previous: &Self) -> Result<(), RegionalError> {
        if self.issuer != previous.issuer
            || self.scope != previous.scope
            || self.run != previous.run
        {
            return Err(RegionalError::StaleEnvelope);
        }
        if self.generation < previous.generation {
            return Err(RegionalError::GenerationFence);
        }
        if self.generation == previous.generation && self.revision <= previous.revision {
            return Err(RegionalError::StaleEnvelope);
        }
        if self.expiry_unix_ms < previous.expiry_unix_ms && self.generation == previous.generation {
            return Err(RegionalError::StaleEnvelope);
        }
        Ok(())
    }

    pub fn cmp_order(&self, other: &Self) -> std::cmp::Ordering {
        self.generation
            .cmp(&other.generation)
            .then(self.revision.cmp(&other.revision))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    JoinRoom,
    HostRoom,
    PublishEvents,
    SubmitOfficialResult,
    OperatorRegistry,
    BackupTransfer,
}

impl Capability {
    pub fn parse(value: &str) -> Result<Self, RegionalError> {
        match value {
            "join_room" => Ok(Self::JoinRoom),
            "host_room" => Ok(Self::HostRoom),
            "publish_events" => Ok(Self::PublishEvents),
            "submit_official_result" => Ok(Self::SubmitOfficialResult),
            "operator_registry" => Ok(Self::OperatorRegistry),
            "backup_transfer" => Ok(Self::BackupTransfer),
            _ => Err(RegionalError::UnknownCapability),
        }
    }
}

/// Bearer grant. Verification fails closed on every uncertain field.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Grant {
    pub id: GrantId,
    pub issuer: IssuerId,
    pub scope: ScopeId,
    pub room: RoomId,
    pub capability: Capability,
    pub expiry_unix_ms: u64,
    pub revoked: bool,
}

impl Grant {
    pub fn validate_shape(&self) -> Result<(), RegionalError> {
        if self.expiry_unix_ms == 0 {
            return Err(RegionalError::MalformedGrant);
        }
        Ok(())
    }
}

/// Expected binding for a presented grant. Unknown grants fail closed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapabilityCheck {
    pub issuer: IssuerId,
    pub scope: ScopeId,
    pub room: RoomId,
    pub capability: Capability,
}

pub trait GrantLookup {
    fn lookup(&self, id: &GrantId) -> Option<&Grant>;
}

/// In-memory grant table for the opt-in master. Missing ids are unknown.
#[derive(Clone, Debug, Default)]
pub struct GrantTable {
    grants: HashMap<String, Grant>,
}

impl GrantTable {
    pub fn insert(&mut self, grant: Grant) -> Result<(), RegionalError> {
        grant.validate_shape()?;
        self.grants.insert(grant.id.as_str().to_string(), grant);
        Ok(())
    }

    pub fn revoke(&mut self, id: &GrantId) -> Result<(), RegionalError> {
        let grant = self
            .grants
            .get_mut(id.as_str())
            .ok_or(RegionalError::UnknownGrant)?;
        grant.revoked = true;
        Ok(())
    }
}

impl GrantLookup for GrantTable {
    fn lookup(&self, id: &GrantId) -> Option<&Grant> {
        self.grants.get(id.as_str())
    }
}

/// Fail closed: unknown, malformed, wrong issuer/scope/room, revoked, expired.
pub fn verify_capability(
    lookup: &dyn GrantLookup,
    presented_id: &GrantId,
    expected: &CapabilityCheck,
    now_unix_ms: u64,
) -> Result<Grant, RegionalError> {
    let grant = lookup
        .lookup(presented_id)
        .ok_or(RegionalError::UnknownGrant)?;
    grant.validate_shape()?;
    if grant.revoked {
        return Err(RegionalError::RevokedGrant);
    }
    if now_unix_ms >= grant.expiry_unix_ms {
        return Err(RegionalError::ExpiredGrant);
    }
    if grant.issuer != expected.issuer {
        return Err(RegionalError::WrongIssuer);
    }
    if grant.scope != expected.scope {
        return Err(RegionalError::WrongScope);
    }
    if grant.room != expected.room {
        return Err(RegionalError::WrongRoom);
    }
    if grant.capability != expected.capability {
        return Err(RegionalError::UnknownCapability);
    }
    Ok(grant.clone())
}

/// Parse a grant from JSON and reject unknown capabilities or extra wildcards.
pub fn parse_grant_json(bytes: &[u8]) -> Result<Grant, RegionalError> {
    let grant: Grant = serde_json::from_slice(bytes).map_err(|_| RegionalError::MalformedGrant)?;
    grant.validate_shape()?;
    Ok(grant)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResourceQuotas {
    pub cpu_millis: u32,
    pub memory_bytes: u64,
    pub bandwidth_bps: u64,
    pub rooms: u16,
}

impl ResourceQuotas {
    pub fn validate(&self) -> Result<(), RegionalError> {
        if self.cpu_millis == 0
            || self.memory_bytes == 0
            || self.bandwidth_bps == 0
            || self.rooms == 0
            || usize::from(self.rooms) > MAX_ROOMS
        {
            return Err(RegionalError::InvalidQuota);
        }
        Ok(())
    }

    pub fn allows(&self, used: &ResourceUsage, extra_rooms: u16) -> Result<(), RegionalError> {
        self.validate()?;
        if used.cpu_millis > self.cpu_millis
            || used.memory_bytes > self.memory_bytes
            || used.bandwidth_bps > self.bandwidth_bps
            || used.rooms.saturating_add(extra_rooms) > self.rooms
        {
            return Err(RegionalError::QuotaExceeded);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResourceUsage {
    pub cpu_millis: u32,
    pub memory_bytes: u64,
    pub bandwidth_bps: u64,
    pub rooms: u16,
}

/// Explicit community host consent. Revocation is immediate and durable.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CommunityConsent {
    pub id: ConsentId,
    pub host: HostId,
    pub scope: ScopeId,
    pub granted_unix_ms: u64,
    pub revoked_unix_ms: Option<u64>,
}

impl CommunityConsent {
    pub fn issue(
        id: ConsentId,
        host: HostId,
        scope: ScopeId,
        granted_unix_ms: u64,
    ) -> Result<Self, RegionalError> {
        if granted_unix_ms == 0 {
            return Err(RegionalError::ConsentRequired);
        }
        Ok(Self {
            id,
            host,
            scope,
            granted_unix_ms,
            revoked_unix_ms: None,
        })
    }

    pub fn is_active(&self) -> bool {
        self.revoked_unix_ms.is_none()
    }

    pub fn revoke(&mut self, at_unix_ms: u64) -> Result<(), RegionalError> {
        if at_unix_ms < self.granted_unix_ms {
            return Err(RegionalError::ConsentRevoked);
        }
        self.revoked_unix_ms = Some(at_unix_ms);
        Ok(())
    }

    pub fn require_active(&self, host: HostId, scope: &ScopeId) -> Result<(), RegionalError> {
        if self.host != host || &self.scope != scope {
            return Err(RegionalError::ConsentRequired);
        }
        if !self.is_active() {
            return Err(RegionalError::ConsentRevoked);
        }
        Ok(())
    }
}

/// Operator-only host record. The internal endpoint never leaves this type.
/// Persistence may serialize this record; public views, snapshots and events must not.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HostRecord {
    pub id: HostId,
    pub tier: ArenaTier,
    pub latency_group: LatencyGroupId,
    pub endpoint: String,
    pub quotas: ResourceQuotas,
    pub usage: ResourceUsage,
    pub eligible: bool,
    pub consent: Option<CommunityConsent>,
    pub group_rtt_ms: u32,
}

impl HostRecord {
    pub fn validate(&self) -> Result<(), RegionalError> {
        if self.endpoint.is_empty()
            || self.endpoint.len() > MAX_ENDPOINT
            || self.endpoint.contains('*')
            || self.endpoint.contains('>')
        {
            return Err(RegionalError::MalformedId);
        }
        self.quotas.validate()?;
        if self.tier.requires_community_consent() {
            let consent = self
                .consent
                .as_ref()
                .ok_or(RegionalError::ConsentRequired)?;
            if consent.host != self.id {
                return Err(RegionalError::ConsentRequired);
            }
            if !consent.is_active() {
                return Err(RegionalError::ConsentRevoked);
            }
        }
        Ok(())
    }

    pub fn public_view(&self) -> PublicHostView {
        PublicHostView {
            id: self.id,
            tier: self.tier,
            latency_group: self.latency_group.clone(),
            eligible: self.eligible,
        }
    }

    pub fn remaining_rooms(&self) -> u16 {
        self.quotas.rooms.saturating_sub(self.usage.rooms)
    }
}

/// Public host projection. No address book, endpoint or operator fields.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PublicHostView {
    pub id: HostId,
    pub tier: ArenaTier,
    pub latency_group: LatencyGroupId,
    pub eligible: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomPhase {
    Lobby,
    Active,
    Frozen,
    Migrating,
    Closed,
}

/// Public room snapshot. Host ids only; never an address book.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RoomSnapshot {
    pub room: RoomId,
    pub tier: ArenaTier,
    pub phase: RoomPhase,
    pub envelope: ScopedEnvelope,
    pub owner: HostId,
    pub standby: HostId,
    pub latency_group: LatencyGroupId,
    pub journal_cursor: u64,
}

impl RoomSnapshot {
    pub fn validate(&self, now_unix_ms: u64) -> Result<(), RegionalError> {
        self.envelope.validate(now_unix_ms)?;
        if self.owner == self.standby {
            return Err(RegionalError::DuplicateHost);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlacementRequest {
    pub room: RoomId,
    pub tier: ArenaTier,
    pub latency_group: LatencyGroupId,
    pub quotas: ResourceQuotas,
    pub envelope: ScopedEnvelope,
}

/// Placement reserves one active host and one distinct eligible standby.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlacementDecision {
    pub room: RoomId,
    pub latency_group: LatencyGroupId,
    pub active: HostId,
    pub standby: HostId,
    pub generation: u64,
}

impl PlacementDecision {
    pub fn validate(&self) -> Result<(), RegionalError> {
        if self.active == self.standby {
            return Err(RegionalError::DuplicateHost);
        }
        if self.generation == 0 {
            return Err(RegionalError::GenerationFence);
        }
        Ok(())
    }
}

/// Rank healthy hosts in the requested latency group. Capacity is remaining rooms.
pub fn decide_placement(
    request: &PlacementRequest,
    hosts: &[HostRecord],
    now_unix_ms: u64,
) -> Result<PlacementDecision, RegionalError> {
    request.envelope.validate(now_unix_ms)?;
    request.quotas.validate()?;
    let mut eligible: Vec<&HostRecord> = Vec::new();
    for host in hosts {
        if host.latency_group != request.latency_group {
            continue;
        }
        if host.tier != request.tier || !host.eligible {
            continue;
        }
        if host.validate().is_err() {
            continue;
        }
        if host
            .quotas
            .allows(&host.usage, 1)
            .is_err()
        {
            continue;
        }
        eligible.push(host);
    }
    if eligible.len() < 2 {
        return Err(RegionalError::MissingStandby);
    }
    eligible.sort_by(|a, b| placement::compare_hosts(a, b));
    let decision = PlacementDecision {
        room: request.room,
        latency_group: request.latency_group.clone(),
        active: eligible[0].id,
        standby: eligible[1].id,
        generation: request.envelope.generation,
    };
    decision.validate()?;
    Ok(decision)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct JournalCheckpoint {
    pub room: RoomId,
    pub envelope: ScopedEnvelope,
    pub cursor: u64,
    pub digest_hex: String,
}

impl JournalCheckpoint {
    pub fn validate(&self, now_unix_ms: u64) -> Result<(), RegionalError> {
        self.envelope.validate(now_unix_ms)?;
        if self.digest_hex.len() != 64 || !self.digest_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(RegionalError::MissingCheckpoint);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OwnerLease {
    pub room: RoomId,
    pub owner: HostId,
    pub generation: u64,
    pub expires_unix_ms: u64,
}

impl OwnerLease {
    pub fn validate(&self, now_unix_ms: u64) -> Result<(), RegionalError> {
        if self.generation == 0 || self.expires_unix_ms == 0 {
            return Err(RegionalError::LeaseExpired);
        }
        if now_unix_ms >= self.expires_unix_ms {
            return Err(RegionalError::LeaseExpired);
        }
        Ok(())
    }

    pub fn require_owner(&self, host: HostId, generation: u64, now_unix_ms: u64) -> Result<(), RegionalError> {
        self.validate(now_unix_ms)?;
        if self.owner != host {
            return Err(RegionalError::NotOwner);
        }
        if generation != self.generation {
            return Err(RegionalError::GenerationFence);
        }
        Ok(())
    }
}

/// Backup transfer fences the previous generation after a journal checkpoint.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BackupTransfer {
    pub room: RoomId,
    pub from_generation: u64,
    pub to_generation: u64,
    pub standby: HostId,
    pub checkpoint: JournalCheckpoint,
}

impl BackupTransfer {
    pub fn validate(&self, lease: &OwnerLease, now_unix_ms: u64) -> Result<(), RegionalError> {
        self.checkpoint.validate(now_unix_ms)?;
        if self.checkpoint.room != self.room || lease.room != self.room {
            return Err(RegionalError::WrongRoom);
        }
        if self.from_generation != lease.generation
            || self.to_generation != self.from_generation.saturating_add(1)
            || self.checkpoint.envelope.generation != self.from_generation
        {
            return Err(RegionalError::GenerationFence);
        }
        if self.standby == lease.owner {
            return Err(RegionalError::DuplicateHost);
        }
        Ok(())
    }
}

/// Live migration uses the same fencing and checkpoint rules as backup transfer.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Migration {
    pub transfer: BackupTransfer,
    pub drain_unix_ms: u64,
}

impl Migration {
    pub fn validate(&self, lease: &OwnerLease, now_unix_ms: u64) -> Result<(), RegionalError> {
        if self.drain_unix_ms == 0 || now_unix_ms >= self.drain_unix_ms {
            return Err(RegionalError::LeaseExpired);
        }
        self.transfer.validate(lease, now_unix_ms)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultTrust {
    TrustedOfficial,
    PrivateUntrusted,
}

/// Official result submission. Duplicate idempotency keys stay rejected.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OfficialResultSubmission {
    pub room: RoomId,
    pub idempotency_key: IdempotencyKey,
    pub envelope: ScopedEnvelope,
    pub trust: ResultTrust,
    pub tier: ArenaTier,
    pub payload: Vec<u8>,
}

impl OfficialResultSubmission {
    pub fn validate(&self, now_unix_ms: u64) -> Result<(), RegionalError> {
        self.envelope.validate(now_unix_ms)?;
        if self.payload.is_empty() || self.payload.len() > MAX_PAYLOAD {
            return Err(RegionalError::UntrustedResult);
        }
        Ok(())
    }

    /// Ratings accept trusted official results only. Private and untrusted
    /// submissions never enter the rating path.
    pub fn accept_for_ratings(&self, now_unix_ms: u64) -> Result<(), RegionalError> {
        self.validate(now_unix_ms)?;
        if self.trust != ResultTrust::TrustedOfficial || !self.tier.accepts_ratings() {
            return Err(RegionalError::UntrustedResult);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct ResultLedger {
    seen: HashMap<String, RoomId>,
}

impl ResultLedger {
    pub fn commit(&mut self, submission: &OfficialResultSubmission, now_unix_ms: u64) -> Result<(), RegionalError> {
        submission.accept_for_ratings(now_unix_ms)?;
        let key = submission.idempotency_key.as_str().to_string();
        if let Some(room) = self.seen.get(&key) {
            if *room != submission.room {
                return Err(RegionalError::WrongRoom);
            }
            return Err(RegionalError::DuplicateResult);
        }
        self.seen.insert(key, submission.room);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubjectChannel {
    Events,
    Control,
    Results,
    Journal,
}

impl SubjectChannel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Control => "control",
            Self::Results => "results",
            Self::Journal => "journal",
        }
    }

    pub fn parse(value: &str) -> Result<Self, RegionalError> {
        match value {
            "events" => Ok(Self::Events),
            "control" => Ok(Self::Control),
            "results" => Ok(Self::Results),
            "journal" => Ok(Self::Journal),
            _ => Err(RegionalError::MalformedSubject),
        }
    }
}

/// Exact NATS subject. Builders and parsers reject wildcards and extra tokens.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct Subject {
    pub scope: ScopeId,
    pub room: RoomId,
    pub channel: SubjectChannel,
}

impl Subject {
    pub fn build(scope: &ScopeId, room: RoomId, channel: SubjectChannel) -> Result<Self, RegionalError> {
        reject_wildcard(scope.as_str())?;
        Ok(Self {
            scope: scope.clone(),
            room,
            channel,
        })
    }

    pub fn render(&self) -> String {
        format!(
            "{}.{}.{}.{}",
            SUBJECT_PREFIX,
            self.scope.as_str(),
            self.room,
            self.channel.as_str()
        )
    }

    pub fn parse(raw: &str) -> Result<Self, RegionalError> {
        if raw.contains('*') || raw.contains('>') {
            return Err(RegionalError::WildcardSubject);
        }
        let parts: Vec<&str> = raw.split('.').collect();
        if parts.len() != 6
            || parts[0] != "arena"
            || parts[1] != "regional"
            || parts[2] != "v1"
        {
            return Err(RegionalError::MalformedSubject);
        }
        let scope = ScopeId::parse(parts[3]).map_err(|_| RegionalError::MalformedSubject)?;
        let room = RoomId::parse(parts[4]).map_err(|_| RegionalError::MalformedSubject)?;
        let channel = SubjectChannel::parse(parts[5])?;
        Ok(Self {
            scope,
            room,
            channel,
        })
    }

    pub fn bind_room(&self, room: RoomId, scope: &ScopeId) -> Result<(), RegionalError> {
        if &self.scope != scope {
            return Err(RegionalError::WrongScope);
        }
        if self.room != room {
            return Err(RegionalError::CrossRoomSubject);
        }
        Ok(())
    }
}

/// Canonical isolated config for the opt-in regional example.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegionalConfig {
    pub data_dir: PathBuf,
    pub nats_url: String,
    pub operator_key: String,
    pub issuer_key: String,
    pub issuer: IssuerId,
    pub scope: ScopeId,
}

impl RegionalConfig {
    pub fn from_env() -> Result<Self, RegionalError> {
        let data_dir = std::env::var(ENV_DATA_DIR).map_err(|_| RegionalError::ConfigMissing)?;
        let nats_url = std::env::var(ENV_NATS_URL).map_err(|_| RegionalError::ConfigMissing)?;
        let operator_key = std::env::var(ENV_OPERATOR_KEY).map_err(|_| RegionalError::ConfigMissing)?;
        let issuer_key = std::env::var(ENV_ISSUER_KEY).map_err(|_| RegionalError::ConfigMissing)?;
        let issuer = IssuerId::parse(
            std::env::var(ENV_ISSUER_ID).map_err(|_| RegionalError::ConfigMissing)?,
        )?;
        let scope =
            ScopeId::parse(std::env::var(ENV_SCOPE).map_err(|_| RegionalError::ConfigMissing)?)?;
        Self::new(data_dir, nats_url, operator_key, issuer_key, issuer, scope)
    }

    pub fn new(
        data_dir: impl Into<PathBuf>,
        nats_url: String,
        operator_key: String,
        issuer_key: String,
        issuer: IssuerId,
        scope: ScopeId,
    ) -> Result<Self, RegionalError> {
        let data_dir = data_dir.into();
        if data_dir.as_os_str().is_empty()
            || operator_key.is_empty()
            || issuer_key.is_empty()
            || !(nats_url.starts_with("nats://") || nats_url.starts_with("tls://"))
        {
            return Err(RegionalError::ConfigInvalid);
        }
        Ok(Self {
            data_dir,
            nats_url,
            operator_key,
            issuer_key,
            issuer,
            scope,
        })
    }
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Durable pending bus event. Written before any NATS publish so restart can
/// detect unpublished work after a crash or lost final event.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PendingEvent {
    pub id: String,
    pub envelope: ScopedEnvelope,
    pub room: RoomId,
    pub subject: Subject,
    pub payload: Vec<u8>,
    pub published: bool,
}

/// Durable scoped store. Commits land before any bus publication.
#[async_trait::async_trait]
pub trait ScopedStore: Send + Sync {
    async fn load_room(
        &self,
        scope: &ScopeId,
        room: RoomId,
    ) -> Result<Option<RoomSnapshot>, RegionalError>;

    async fn commit_room(
        &self,
        envelope: &ScopedEnvelope,
        snapshot: &RoomSnapshot,
    ) -> Result<(), RegionalError>;

    async fn load_host(&self, host: HostId) -> Result<Option<HostRecord>, RegionalError>;

    async fn commit_checkpoint(&self, checkpoint: &JournalCheckpoint) -> Result<(), RegionalError>;

    async fn commit_host(&self, host: &HostRecord) -> Result<(), RegionalError>;

    async fn load_lease(&self, room: RoomId) -> Result<Option<OwnerLease>, RegionalError>;

    async fn commit_lease(&self, lease: &OwnerLease) -> Result<(), RegionalError>;

    async fn load_checkpoint(
        &self,
        room: RoomId,
    ) -> Result<Option<JournalCheckpoint>, RegionalError>;

    async fn enqueue_pending(&self, event: &PendingEvent) -> Result<(), RegionalError>;

    async fn pending_events(&self) -> Result<Vec<PendingEvent>, RegionalError>;

    async fn mark_published(&self, id: &str) -> Result<(), RegionalError>;

    async fn commit_idempotency(
        &self,
        key: &str,
        room: RoomId,
        generation: u64,
        revision: u64,
    ) -> Result<(), RegionalError>;

    async fn lookup_idempotency(
        &self,
        key: &str,
    ) -> Result<Option<(RoomId, u64, u64)>, RegionalError>;
}

/// Subscription handle. Callers subscribe before reading a snapshot.
#[async_trait::async_trait]
pub trait Subscription: Send {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, RegionalError>;
}

/// Event bus. Publish only as the current owner. Subjects stay room-scoped.
#[async_trait::async_trait]
pub trait EventBus: Send + Sync {
    async fn subscribe(&self, subject: &Subject) -> Result<Box<dyn Subscription>, RegionalError>;

    async fn publish(
        &self,
        lease: &OwnerLease,
        envelope: &ScopedEnvelope,
        subject: &Subject,
        payload: &[u8],
    ) -> Result<(), RegionalError>;
}

/// Authority coordinator: one owner lease, generation fence, checkpointed transfer.
#[async_trait::async_trait]
pub trait AuthorityCoordinator: Send + Sync {
    async fn acquire_lease(
        &self,
        room: RoomId,
        owner: HostId,
        generation: u64,
    ) -> Result<OwnerLease, RegionalError>;

    async fn transfer(
        &self,
        lease: &OwnerLease,
        backup: &BackupTransfer,
    ) -> Result<OwnerLease, RegionalError>;

    async fn verify_owner(
        &self,
        lease: &OwnerLease,
        host: HostId,
        generation: u64,
    ) -> Result<(), RegionalError>;
}

/// Open sequence: subscribe first, then snapshot. No polling.
pub async fn open_room<B, S>(
    bus: &B,
    store: &S,
    subject: &Subject,
    scope: &ScopeId,
    room: RoomId,
) -> Result<(Box<dyn Subscription>, Option<RoomSnapshot>), RegionalError>
where
    B: EventBus + ?Sized,
    S: ScopedStore,
{
    subject.bind_room(room, scope)?;
    let subscription = bus.subscribe(subject).await?;
    let snapshot = store.load_room(scope, room).await?;
    Ok((subscription, snapshot))
}

/// Persist scoped state, then publish as owner.
///
/// Fail closed: the presented lease must match the current stored lease
/// identity and generation, the snapshot must bind to the envelope, event
/// data must be within bounds, and the durable owner is re-checked before
/// any bus publication.
pub async fn commit_then_publish<B, S>(
    store: &S,
    bus: &B,
    lease: &OwnerLease,
    envelope: &ScopedEnvelope,
    snapshot: &RoomSnapshot,
    subject: &Subject,
    payload: &[u8],
    host: HostId,
    now_unix_ms: u64,
) -> Result<(), RegionalError>
where
    B: EventBus + ?Sized,
    S: ScopedStore,
{
    lease.require_owner(host, envelope.generation, now_unix_ms)?;
    envelope.validate(now_unix_ms)?;
    snapshot.validate(now_unix_ms)?;
    if payload.is_empty() || payload.len() > MAX_PAYLOAD {
        return Err(RegionalError::MalformedEnvelope);
    }
    if snapshot.envelope != *envelope {
        return Err(RegionalError::StaleEnvelope);
    }
    if snapshot.room != lease.room {
        return Err(RegionalError::WrongRoom);
    }
    if snapshot.owner != host || snapshot.owner != lease.owner {
        return Err(RegionalError::NotOwner);
    }
    if snapshot.envelope.generation != lease.generation {
        return Err(RegionalError::GenerationFence);
    }
    subject.bind_room(snapshot.room, &envelope.scope)?;

    let stored_lease = store
        .load_lease(snapshot.room)
        .await?
        .ok_or(RegionalError::LeaseExpired)?;
    stored_lease.require_owner(host, envelope.generation, now_unix_ms)?;
    if stored_lease.room != lease.room {
        return Err(RegionalError::WrongRoom);
    }
    if stored_lease.owner != lease.owner {
        return Err(RegionalError::NotOwner);
    }
    if stored_lease.generation != lease.generation {
        return Err(RegionalError::GenerationFence);
    }

    store.commit_room(envelope, snapshot).await?;
    let pending = PendingEvent {
        id: format!(
            "{}-{}-{}",
            snapshot.room,
            envelope.generation,
            envelope.revision
        ),
        envelope: envelope.clone(),
        room: snapshot.room,
        subject: subject.clone(),
        payload: payload.to_vec(),
        published: false,
    };
    store.enqueue_pending(&pending).await?;

    let durable_lease = store
        .load_lease(snapshot.room)
        .await?
        .ok_or(RegionalError::LeaseExpired)?;
    durable_lease.require_owner(host, envelope.generation, now_unix_ms)?;
    if durable_lease.room != lease.room {
        return Err(RegionalError::WrongRoom);
    }
    if durable_lease.owner != lease.owner || durable_lease.owner != snapshot.owner {
        return Err(RegionalError::NotOwner);
    }
    if durable_lease.generation != lease.generation {
        return Err(RegionalError::GenerationFence);
    }

    let durable_snapshot = store
        .load_room(&envelope.scope, snapshot.room)
        .await?
        .ok_or(RegionalError::StoreConflict)?;
    if durable_snapshot.envelope != *envelope {
        return Err(RegionalError::StaleEnvelope);
    }
    if durable_snapshot.room != snapshot.room {
        return Err(RegionalError::WrongRoom);
    }
    if durable_snapshot.owner != host || durable_snapshot.owner != durable_lease.owner {
        return Err(RegionalError::NotOwner);
    }
    if durable_snapshot.envelope.generation != durable_lease.generation {
        return Err(RegionalError::GenerationFence);
    }

    bus.publish(lease, envelope, subject, payload).await?;
    store.mark_published(&pending.id).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids() -> (IssuerId, ScopeId, RunId, RoomId, HostId, HostId) {
        (
            IssuerId::parse("issuer-a").unwrap(),
            ScopeId::parse("scope-a").unwrap(),
            RunId::parse("run-a").unwrap(),
            RoomId::parse("550e8400-e29b-41d4-a716-446655440000").unwrap(),
            HostId::parse("550e8400-e29b-41d4-a716-446655440001").unwrap(),
            HostId::parse("550e8400-e29b-41d4-a716-446655440002").unwrap(),
        )
    }

    #[test]
    fn envelope_orders_and_fences() {
        let (issuer, scope, run, ..) = ids();
        let first = ScopedEnvelope {
            issuer: issuer.clone(),
            scope: scope.clone(),
            run: run.clone(),
            revision: 1,
            generation: 1,
            expiry_unix_ms: 50,
        };
        first.validate(10).unwrap();
        let next = ScopedEnvelope {
            revision: 2,
            ..first.clone()
        };
        next.succeeds(&first).unwrap();
        let stale = ScopedEnvelope {
            revision: 1,
            ..first.clone()
        };
        assert_eq!(stale.succeeds(&first), Err(RegionalError::StaleEnvelope));
        let fenced = ScopedEnvelope {
            generation: 0,
            revision: 3,
            ..first.clone()
        };
        assert_eq!(fenced.validate(10), Err(RegionalError::MalformedEnvelope));
        let older_gen = ScopedEnvelope {
            generation: 1,
            revision: 9,
            ..first.clone()
        };
        let newer_gen = ScopedEnvelope {
            generation: 2,
            revision: 1,
            ..first
        };
        assert_eq!(
            older_gen.succeeds(&newer_gen),
            Err(RegionalError::GenerationFence)
        );
    }

    #[test]
    fn grants_fail_closed() {
        let (issuer, scope, _, room, ..) = ids();
        let grant = Grant {
            id: GrantId::parse("grant-1").unwrap(),
            issuer: issuer.clone(),
            scope: scope.clone(),
            room,
            capability: Capability::JoinRoom,
            expiry_unix_ms: 100,
            revoked: false,
        };
        let mut table = GrantTable::default();
        table.insert(grant.clone()).unwrap();
        let expected = CapabilityCheck {
            issuer: issuer.clone(),
            scope: scope.clone(),
            room,
            capability: Capability::JoinRoom,
        };
        verify_capability(&table, &grant.id, &expected, 10).unwrap();
        let missing = GrantId::parse("missing").unwrap();
        assert_eq!(
            verify_capability(&table, &missing, &expected, 10),
            Err(RegionalError::UnknownGrant)
        );
        table.revoke(&grant.id).unwrap();
        assert_eq!(
            verify_capability(&table, &grant.id, &expected, 10),
            Err(RegionalError::RevokedGrant)
        );
        let other_room = RoomId::parse("550e8400-e29b-41d4-a716-446655440099").unwrap();
        let mut fresh = GrantTable::default();
        let mut live = grant.clone();
        live.revoked = false;
        fresh.insert(live.clone()).unwrap();
        let wrong_room = CapabilityCheck {
            room: other_room,
            ..expected.clone()
        };
        assert_eq!(
            verify_capability(&fresh, &live.id, &wrong_room, 10),
            Err(RegionalError::WrongRoom)
        );
        assert_eq!(
            verify_capability(&fresh, &live.id, &expected, 100),
            Err(RegionalError::ExpiredGrant)
        );
        assert_eq!(
            parse_grant_json(br#"{"nope":true}"#),
            Err(RegionalError::MalformedGrant)
        );
        assert_eq!(Capability::parse("admin"), Err(RegionalError::UnknownCapability));
        let wrong_issuer = CapabilityCheck {
            issuer: IssuerId::parse("issuer-b").unwrap(),
            ..expected.clone()
        };
        assert_eq!(
            verify_capability(&fresh, &live.id, &wrong_issuer, 10),
            Err(RegionalError::WrongIssuer)
        );
        let wrong_scope = CapabilityCheck {
            scope: ScopeId::parse("scope-b").unwrap(),
            ..expected
        };
        assert_eq!(
            verify_capability(&fresh, &live.id, &wrong_scope, 10),
            Err(RegionalError::WrongScope)
        );
    }

    #[test]
    fn subjects_reject_wildcards_and_cross_room() {
        let (_, scope, _, room, ..) = ids();
        let subject = Subject::build(&scope, room, SubjectChannel::Events).unwrap();
        let parsed = Subject::parse(&subject.render()).unwrap();
        assert_eq!(parsed, subject);
        assert_eq!(
            Subject::parse("arena.regional.v1.scope-a.*.events"),
            Err(RegionalError::WildcardSubject)
        );
        assert_eq!(
            Subject::parse("arena.regional.v1.scope-a.>"),
            Err(RegionalError::WildcardSubject)
        );
        let other = RoomId::parse("550e8400-e29b-41d4-a716-446655440099").unwrap();
        assert_eq!(
            subject.bind_room(other, &scope),
            Err(RegionalError::CrossRoomSubject)
        );
        assert!(ScopeId::parse("scope.*").is_err());
    }

    #[test]
    fn public_views_omit_endpoints_and_ratings_stay_official() {
        let (_, scope, run, room, host_a, host_b) = ids();
        let quotas = ResourceQuotas {
            cpu_millis: 1000,
            memory_bytes: 1024,
            bandwidth_bps: 1000,
            rooms: 4,
        };
        let record = HostRecord {
            id: host_a,
            tier: ArenaTier::Dedicated,
            latency_group: LatencyGroupId::parse("lat-a").unwrap(),
            endpoint: "10.0.0.8:4222".into(),
            quotas,
            usage: ResourceUsage::default(),
            eligible: true,
            consent: None,
            group_rtt_ms: 0,
        };
        record.validate().unwrap();
        let view = record.public_view();
        let encoded = serde_json::to_value(&view).unwrap();
        assert!(encoded.get("endpoint").is_none());
        let snapshot = RoomSnapshot {
            room,
            tier: ArenaTier::Official,
            phase: RoomPhase::Active,
            envelope: ScopedEnvelope {
                issuer: IssuerId::parse("issuer-a").unwrap(),
                scope: scope.clone(),
                run,
                revision: 1,
                generation: 1,
                expiry_unix_ms: 99,
            },
            owner: host_a,
            standby: host_b,
            latency_group: LatencyGroupId::parse("lat-a").unwrap(),
            journal_cursor: 0,
        };
        let snap = serde_json::to_value(&snapshot).unwrap();
        assert!(snap.get("endpoint").is_none());
        assert!(snap.get("hosts").is_none());
        let private = OfficialResultSubmission {
            room,
            idempotency_key: IdempotencyKey::parse("idem-1").unwrap(),
            envelope: snapshot.envelope.clone(),
            trust: ResultTrust::PrivateUntrusted,
            tier: ArenaTier::Player,
            payload: b"score".to_vec(),
        };
        assert_eq!(
            private.accept_for_ratings(1),
            Err(RegionalError::UntrustedResult)
        );
        let mut ledger = ResultLedger::default();
        let official = OfficialResultSubmission {
            trust: ResultTrust::TrustedOfficial,
            tier: ArenaTier::Official,
            ..private.clone()
        };
        ledger.commit(&official, 1).unwrap();
        assert_eq!(
            ledger.commit(&official, 1),
            Err(RegionalError::DuplicateResult)
        );
        let mut consent =
            CommunityConsent::issue(ConsentId::parse("c1").unwrap(), host_a, scope, 1).unwrap();
        assert!(consent.require_active(host_a, &consent.scope).is_ok());
        consent.revoke(2).unwrap();
        assert_eq!(
            consent.require_active(host_a, &consent.scope.clone()),
            Err(RegionalError::ConsentRevoked)
        );
    }

    #[test]
    fn placement_reserves_standby_and_quotas_bound_rooms() {
        let (issuer, scope, run, room, host_a, host_b) = ids();
        let quotas = ResourceQuotas {
            cpu_millis: 1000,
            memory_bytes: 2048,
            bandwidth_bps: 3000,
            rooms: 8,
        };
        let group = LatencyGroupId::parse("lat-a").unwrap();
        let host = |id, rooms| HostRecord {
            id,
            tier: ArenaTier::Player,
            latency_group: group.clone(),
            endpoint: "127.0.0.1:9".into(),
            quotas,
            usage: ResourceUsage {
                rooms,
                ..ResourceUsage::default()
            },
            eligible: true,
            consent: None,
            group_rtt_ms: 0,
        };
        let request = PlacementRequest {
            room,
            tier: ArenaTier::Player,
            latency_group: group.clone(),
            quotas,
            envelope: ScopedEnvelope {
                issuer,
                scope,
                run,
                revision: 1,
                generation: 1,
                expiry_unix_ms: 50,
            },
        };
        let decision = decide_placement(&request, &[host(host_a, 1), host(host_b, 0)], 1).unwrap();
        assert_eq!(decision.active, host_b);
        assert_eq!(decision.standby, host_a);
        assert_eq!(
            decide_placement(&request, &[host(host_a, 0)], 1),
            Err(RegionalError::MissingStandby)
        );
        let over = ResourceQuotas {
            rooms: (MAX_ROOMS as u16) + 1,
            ..quotas
        };
        assert_eq!(over.validate(), Err(RegionalError::InvalidQuota));
        let transfer_lease = OwnerLease {
            room,
            owner: host_a,
            generation: 1,
            expires_unix_ms: 40,
        };
        let checkpoint = JournalCheckpoint {
            room,
            envelope: request.envelope.clone(),
            cursor: 30,
            digest_hex: "ab".repeat(32),
        };
        BackupTransfer {
            room,
            from_generation: 1,
            to_generation: 2,
            standby: host_b,
            checkpoint,
        }
        .validate(&transfer_lease, 1)
        .unwrap();
    }
}

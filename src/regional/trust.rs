//! Fail-closed grant verification and official result trust. HMAC checks use
//! constant-time comparison. Ratings accept trusted official results only.

use super::{
    ArenaTier, Capability, CapabilityCheck, Grant, GrantId, GrantLookup, HostId, IdempotencyKey,
    IssuerId, OfficialResultSubmission, OwnerLease, RegionalError, ResultTrust, RoomId, RunId,
    ScopeId, ScopedEnvelope, ScopedStore, verify_capability,
};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

/// Signed grant covering issuer, scope, room, run and expiry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignedGrant {
    pub grant: Grant,
    pub run: RunId,
    pub mac: [u8; 32],
}

/// Expected binding including run, so a grant cannot cross rooms or runs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignedCapabilityCheck {
    pub issuer: IssuerId,
    pub scope: ScopeId,
    pub room: RoomId,
    pub run: RunId,
    pub capability: Capability,
}

pub struct GrantVerifier {
    issuer_key: Vec<u8>,
}

impl GrantVerifier {
    pub fn new(issuer_key: impl AsRef<[u8]>) -> Result<Self, RegionalError> {
        let issuer_key = issuer_key.as_ref();
        if issuer_key.is_empty() {
            return Err(RegionalError::ConfigInvalid);
        }
        Ok(Self {
            issuer_key: issuer_key.to_vec(),
        })
    }

    pub fn sign(&self, grant: &Grant, run: &RunId) -> Result<SignedGrant, RegionalError> {
        grant.validate_shape()?;
        Ok(SignedGrant {
            grant: grant.clone(),
            run: run.clone(),
            mac: self.mac(grant, run)?,
        })
    }

    pub fn verify(
        &self,
        lookup: &dyn GrantLookup,
        presented_id: &GrantId,
        presented_mac: &[u8],
        expected: &SignedCapabilityCheck,
        now_unix_ms: u64,
    ) -> Result<Grant, RegionalError> {
        let grant = lookup
            .lookup(presented_id)
            .ok_or(RegionalError::UnknownGrant)?;
        grant.validate_shape()?;
        let expected_mac = self.mac(grant, &expected.run)?;
        mac_eq(&expected_mac, presented_mac)?;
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
        let check = CapabilityCheck {
            issuer: expected.issuer.clone(),
            scope: expected.scope.clone(),
            room: expected.room,
            capability: expected.capability,
        };
        verify_capability(lookup, presented_id, &check, now_unix_ms)
    }

    fn mac(&self, grant: &Grant, run: &RunId) -> Result<[u8; 32], RegionalError> {
        let mut mac = HmacSha256::new_from_slice(&self.issuer_key)
            .map_err(|_| RegionalError::MalformedGrant)?;
        mac.update(b"arena.regional.grant.v1");
        update_field(&mut mac, grant.issuer.as_str().as_bytes());
        update_field(&mut mac, grant.scope.as_str().as_bytes());
        update_field(&mut mac, grant.room.to_string().as_bytes());
        update_field(&mut mac, run.as_str().as_bytes());
        mac.update(&grant.expiry_unix_ms.to_be_bytes());
        update_field(&mut mac, grant.id.as_str().as_bytes());
        update_field(&mut mac, capability_bytes(grant.capability));
        let bytes = mac.finalize().into_bytes();
        let mut out = [0u8; 32];
        out.copy_from_slice(&bytes);
        Ok(out)
    }
}

fn update_field(mac: &mut HmacSha256, value: &[u8]) {
    mac.update(&(value.len() as u64).to_be_bytes());
    mac.update(value);
}

fn capability_bytes(capability: Capability) -> &'static [u8] {
    match capability {
        Capability::JoinRoom => b"join_room",
        Capability::HostRoom => b"host_room",
        Capability::PublishEvents => b"publish_events",
        Capability::SubmitOfficialResult => b"submit_official_result",
        Capability::OperatorRegistry => b"operator_registry",
        Capability::BackupTransfer => b"backup_transfer",
    }
}

fn mac_eq(expected: &[u8; 32], presented: &[u8]) -> Result<(), RegionalError> {
    if presented.len() != expected.len() {
        return Err(RegionalError::MalformedGrant);
    }
    if bool::from(expected.ct_eq(presented)) {
        Ok(())
    } else {
        Err(RegionalError::MalformedGrant)
    }
}

/// Official result authority. Ratings reject private, player and community data.
#[derive(Clone, Debug)]
pub struct ResultTrustValidator {
    pub official_issuer: IssuerId,
    pub official_scope: ScopeId,
}

impl ResultTrustValidator {
    pub fn new(official_issuer: IssuerId, official_scope: ScopeId) -> Self {
        Self {
            official_issuer,
            official_scope,
        }
    }

    pub fn accept_for_ratings(
        &self,
        submission: &OfficialResultSubmission,
        envelope: &ScopedEnvelope,
        lease: &OwnerLease,
        owner: HostId,
        now_unix_ms: u64,
    ) -> Result<(), RegionalError> {
        submission.validate(now_unix_ms)?;
        envelope.validate(now_unix_ms)?;
        lease.require_owner(owner, envelope.generation, now_unix_ms)?;
        if submission.trust != ResultTrust::TrustedOfficial
            || submission.tier != ArenaTier::Official
            || !submission.tier.accepts_ratings()
        {
            return Err(RegionalError::UntrustedResult);
        }
        if submission.envelope.issuer != self.official_issuer
            || envelope.issuer != self.official_issuer
        {
            return Err(RegionalError::WrongIssuer);
        }
        if submission.envelope.scope != self.official_scope || envelope.scope != self.official_scope
        {
            return Err(RegionalError::WrongScope);
        }
        if submission.room != lease.room {
            return Err(RegionalError::WrongRoom);
        }
        if submission.envelope.run != envelope.run {
            return Err(RegionalError::StaleEnvelope);
        }
        if submission.envelope.generation != envelope.generation
            || lease.generation != envelope.generation
        {
            return Err(RegionalError::GenerationFence);
        }
        if submission.envelope.revision != envelope.revision {
            return Err(RegionalError::StaleEnvelope);
        }
        Ok(())
    }

    pub async fn commit_durable<S: ScopedStore>(
        &self,
        store: &S,
        submission: &OfficialResultSubmission,
        envelope: &ScopedEnvelope,
        lease: &OwnerLease,
        owner: HostId,
        now_unix_ms: u64,
    ) -> Result<(), RegionalError> {
        self.accept_for_ratings(submission, envelope, lease, owner, now_unix_ms)?;
        if store
            .lookup_idempotency(submission.idempotency_key.as_str())
            .await?
            .is_some()
        {
            return Err(RegionalError::DuplicateResult);
        }
        store
            .commit_idempotency(
                submission.idempotency_key.as_str(),
                submission.room,
                envelope.generation,
                envelope.revision,
            )
            .await
    }
}

pub fn reject_untrusted_tier(tier: ArenaTier, trust: ResultTrust) -> Result<(), RegionalError> {
    if trust != ResultTrust::TrustedOfficial || tier != ArenaTier::Official {
        return Err(RegionalError::UntrustedResult);
    }
    Ok(())
}

pub fn idempotency_key_ok(key: &IdempotencyKey) -> bool {
    !key.as_str().is_empty()
}

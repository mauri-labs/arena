//! Operator-only host registry. Raw endpoints stay on HostRecord and never
//! enter PublicHostView, RoomSnapshot, or published events.

use super::{
    ArenaTier, CommunityConsent, ConsentId, HostId, HostRecord, LatencyGroupId, MAX_ROOMS,
    PublicHostView, RegionalError, ResourceQuotas, ResourceUsage, RoomId, ScopeId,
};
use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
};

#[derive(Clone, Debug, Eq, PartialEq)]
struct RoomBinding {
    owner: HostId,
    standby: HostId,
    fenced_transfer: bool,
}

#[derive(Debug, Default)]
struct RegistryState {
    hosts: HashMap<HostId, HostRecord>,
    rooms: HashMap<RoomId, RoomBinding>,
}

/// Operator registry with bounded rooms, revocable community consent, and
/// atomic cpu/memory/bandwidth/room quota reserve and release.
pub struct HostRegistry {
    state: Mutex<RegistryState>,
}

impl Default for HostRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl HostRegistry {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(RegistryState::default()),
        }
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, RegistryState>, RegionalError> {
        self.state.lock().map_err(|_| RegionalError::StoreConflict)
    }

    pub fn register(&self, mut host: HostRecord) -> Result<(), RegionalError> {
        host.validate()?;
        let mut state = self.lock()?;
        if state.hosts.contains_key(&host.id) {
            return Err(RegionalError::DuplicateHost);
        }
        if host.tier.requires_community_consent() {
            let consent = host.consent.as_ref().ok_or(RegionalError::ConsentRequired)?;
            consent.require_active(host.id, &consent.scope)?;
        }
        host.eligible = host_is_eligible(&host);
        state.hosts.insert(host.id, host);
        Ok(())
    }

    pub fn grant_consent(&self, consent: CommunityConsent) -> Result<(), RegionalError> {
        let mut state = self.lock()?;
        let host = state
            .hosts
            .get_mut(&consent.host)
            .ok_or(RegionalError::MalformedId)?;
        if !host.tier.requires_community_consent() {
            return Err(RegionalError::ConsentRequired);
        }
        consent.require_active(host.id, &consent.scope)?;
        host.consent = Some(consent);
        host.eligible = host_is_eligible(host);
        host.validate()?;
        Ok(())
    }

    /// Revocation is immediate: the host becomes ineligible and every room it
    /// owns or stands by for is marked for fenced transfer.
    pub fn revoke_consent(
        &self,
        host_id: HostId,
        at_unix_ms: u64,
    ) -> Result<Vec<RoomId>, RegionalError> {
        let mut state = self.lock()?;
        let host = state
            .hosts
            .get_mut(&host_id)
            .ok_or(RegionalError::MalformedId)?;
        let consent = host
            .consent
            .as_mut()
            .ok_or(RegionalError::ConsentRequired)?;
        consent.revoke(at_unix_ms)?;
        host.eligible = false;
        let mut affected = Vec::new();
        for (room, binding) in state.rooms.iter_mut() {
            if binding.owner == host_id || binding.standby == host_id {
                binding.fenced_transfer = true;
                affected.push(*room);
            }
        }
        affected.sort_by_key(|room| room.as_uuid());
        Ok(affected)
    }

    pub fn set_eligible(&self, host_id: HostId, eligible: bool) -> Result<(), RegionalError> {
        let mut state = self.lock()?;
        let host = state
            .hosts
            .get_mut(&host_id)
            .ok_or(RegionalError::MalformedId)?;
        if eligible {
            host.validate()?;
        }
        host.eligible = eligible && host_is_eligible(host);
        Ok(())
    }

    pub fn operator_record(&self, host_id: HostId) -> Result<HostRecord, RegionalError> {
        self.lock()?
            .hosts
            .get(&host_id)
            .cloned()
            .ok_or(RegionalError::MalformedId)
    }

    pub fn public_view(&self, host_id: HostId) -> Result<PublicHostView, RegionalError> {
        Ok(self.operator_record(host_id)?.public_view())
    }

    pub fn public_hosts(&self) -> Result<Vec<PublicHostView>, RegionalError> {
        let state = self.lock()?;
        let mut views: Vec<PublicHostView> = state.hosts.values().map(HostRecord::public_view).collect();
        views.sort_by_key(|view| view.id.as_uuid());
        Ok(views)
    }

    pub fn eligible_hosts(
        &self,
        tier: ArenaTier,
        latency_group: &LatencyGroupId,
        scope: &ScopeId,
        now_unix_ms: u64,
    ) -> Result<Vec<HostRecord>, RegionalError> {
        let _ = now_unix_ms;
        let state = self.lock()?;
        let mut hosts = Vec::new();
        for host in state.hosts.values() {
            if host.tier != tier || host.latency_group != *latency_group || !host.eligible {
                continue;
            }
            if host.validate().is_err() {
                continue;
            }
            if host.tier.requires_community_consent() {
                let Some(consent) = host.consent.as_ref() else {
                    continue;
                };
                if consent.require_active(host.id, scope).is_err() {
                    continue;
                }
            }
            hosts.push(host.clone());
        }
        Ok(hosts)
    }

    pub fn reserve(
        &self,
        host_id: HostId,
        demand: &ResourceQuotas,
    ) -> Result<(), RegionalError> {
        demand.validate()?;
        let mut state = self.lock()?;
        let host = state
            .hosts
            .get_mut(&host_id)
            .ok_or(RegionalError::MalformedId)?;
        if !host.eligible || host.validate().is_err() {
            return Err(RegionalError::ConsentRevoked);
        }
        let next = add_demand(&host.usage, demand)?;
        fit_quotas(&host.quotas, &next)?;
        host.usage = next;
        Ok(())
    }

    pub fn release(
        &self,
        host_id: HostId,
        demand: &ResourceQuotas,
    ) -> Result<(), RegionalError> {
        demand.validate()?;
        let mut state = self.lock()?;
        let host = state
            .hosts
            .get_mut(&host_id)
            .ok_or(RegionalError::MalformedId)?;
        host.usage = sub_demand(&host.usage, demand)?;
        Ok(())
    }

    pub fn bind_room(
        &self,
        room: RoomId,
        owner: HostId,
        standby: HostId,
    ) -> Result<(), RegionalError> {
        if owner == standby {
            return Err(RegionalError::DuplicateHost);
        }
        let mut state = self.lock()?;
        if !state.hosts.contains_key(&owner) || !state.hosts.contains_key(&standby) {
            return Err(RegionalError::MalformedId);
        }
        if !state.rooms.contains_key(&room) && state.rooms.len() >= MAX_ROOMS {
            return Err(RegionalError::RoomLimit);
        }
        state.rooms.insert(
            room,
            RoomBinding {
                owner,
                standby,
                fenced_transfer: false,
            },
        );
        Ok(())
    }

    pub fn unbind_room(&self, room: RoomId) -> Result<(), RegionalError> {
        self.lock()?.rooms.remove(&room);
        Ok(())
    }

    pub fn room_count(&self) -> Result<usize, RegionalError> {
        Ok(self.lock()?.rooms.len())
    }

    pub fn rooms_needing_fenced_transfer(&self) -> Result<Vec<RoomId>, RegionalError> {
        let state = self.lock()?;
        let mut rooms: Vec<RoomId> = state
            .rooms
            .iter()
            .filter(|(_, binding)| binding.fenced_transfer)
            .map(|(room, _)| *room)
            .collect();
        rooms.sort_by_key(|room| room.as_uuid());
        Ok(rooms)
    }

    pub fn mark_fenced_transfer(&self, room: RoomId) -> Result<(), RegionalError> {
        let mut state = self.lock()?;
        let binding = state
            .rooms
            .get_mut(&room)
            .ok_or(RegionalError::WrongRoom)?;
        binding.fenced_transfer = true;
        Ok(())
    }

    pub fn reserved_hosts(&self) -> Result<HashSet<HostId>, RegionalError> {
        let state = self.lock()?;
        Ok(state
            .hosts
            .values()
            .filter(|host| host.usage.rooms > 0)
            .map(|host| host.id)
            .collect())
    }

    pub fn issue_consent(
        id: ConsentId,
        host: HostId,
        scope: ScopeId,
        granted_unix_ms: u64,
    ) -> Result<CommunityConsent, RegionalError> {
        CommunityConsent::issue(id, host, scope, granted_unix_ms)
    }
}

fn host_is_eligible(host: &HostRecord) -> bool {
    if host.validate().is_err() {
        return false;
    }
    if host.tier.requires_community_consent() {
        return host
            .consent
            .as_ref()
            .is_some_and(|consent| consent.is_active() && consent.host == host.id);
    }
    true
}

fn add_demand(usage: &ResourceUsage, demand: &ResourceQuotas) -> Result<ResourceUsage, RegionalError> {
    Ok(ResourceUsage {
        cpu_millis: usage
            .cpu_millis
            .checked_add(demand.cpu_millis)
            .ok_or(RegionalError::QuotaExceeded)?,
        memory_bytes: usage
            .memory_bytes
            .checked_add(demand.memory_bytes)
            .ok_or(RegionalError::QuotaExceeded)?,
        bandwidth_bps: usage
            .bandwidth_bps
            .checked_add(demand.bandwidth_bps)
            .ok_or(RegionalError::QuotaExceeded)?,
        rooms: usage
            .rooms
            .checked_add(1)
            .ok_or(RegionalError::QuotaExceeded)?,
    })
}

fn sub_demand(usage: &ResourceUsage, demand: &ResourceQuotas) -> Result<ResourceUsage, RegionalError> {
    Ok(ResourceUsage {
        cpu_millis: usage
            .cpu_millis
            .checked_sub(demand.cpu_millis)
            .ok_or(RegionalError::QuotaExceeded)?,
        memory_bytes: usage
            .memory_bytes
            .checked_sub(demand.memory_bytes)
            .ok_or(RegionalError::QuotaExceeded)?,
        bandwidth_bps: usage
            .bandwidth_bps
            .checked_sub(demand.bandwidth_bps)
            .ok_or(RegionalError::QuotaExceeded)?,
        rooms: usage
            .rooms
            .checked_sub(1)
            .ok_or(RegionalError::QuotaExceeded)?,
    })
}

fn fit_quotas(quotas: &ResourceQuotas, usage: &ResourceUsage) -> Result<(), RegionalError> {
    quotas.validate()?;
    if usage.cpu_millis > quotas.cpu_millis
        || usage.memory_bytes > quotas.memory_bytes
        || usage.bandwidth_bps > quotas.bandwidth_bps
        || usage.rooms > quotas.rooms
        || usize::from(usage.rooms) > MAX_ROOMS
    {
        return Err(RegionalError::QuotaExceeded);
    }
    Ok(())
}

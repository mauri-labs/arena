//! Group-latency allocator. Eligible hosts rank by group RTT, then remaining
//! capacity, then host id. Exactly one distinct eligible standby is reserved.

use super::{
    HostId, HostRecord, HostRegistry, PlacementDecision, PlacementRequest, RegionalError,
    ResourceQuotas,
};

/// Rank key used for deterministic placement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Rank {
    group_rtt_ms: u32,
    remaining_rooms: u16,
    remaining_cpu: u32,
    host: HostId,
}

pub struct LatencyAllocator;

impl LatencyAllocator {
    pub fn rank(hosts: &[HostRecord]) -> Vec<HostId> {
        let mut ranked: Vec<&HostRecord> = hosts.iter().collect();
        ranked.sort_by(|a, b| compare_hosts(a, b));
        ranked.into_iter().map(|host| host.id).collect()
    }

    /// Select an active host and exactly one distinct standby, then atomically
    /// reserve quotas on both. A failed standby reservation rolls the active
    /// reservation back.
    pub fn allocate(
        registry: &HostRegistry,
        request: &PlacementRequest,
        now_unix_ms: u64,
    ) -> Result<PlacementDecision, RegionalError> {
        request.envelope.validate(now_unix_ms)?;
        request.quotas.validate()?;
        if registry.room_count()? >= super::MAX_ROOMS {
            return Err(RegionalError::RoomLimit);
        }
        let eligible = registry.eligible_hosts(
            request.tier,
            &request.latency_group,
            &request.envelope.scope,
            now_unix_ms,
        )?;
        let mut candidates: Vec<HostRecord> = eligible
            .into_iter()
            .filter(|host| can_accept(host, &request.quotas))
            .collect();
        if candidates.len() < 2 {
            return Err(RegionalError::MissingStandby);
        }
        candidates.sort_by(compare_hosts);
        let active = candidates[0].id;
        let standby = candidates[1].id;
        if active == standby {
            return Err(RegionalError::DuplicateHost);
        }
        registry.reserve(active, &request.quotas)?;
        if let Err(err) = registry.reserve(standby, &request.quotas) {
            let _ = registry.release(active, &request.quotas);
            return Err(err);
        }
        if let Err(err) = registry.bind_room(request.room, active, standby) {
            let _ = registry.release(standby, &request.quotas);
            let _ = registry.release(active, &request.quotas);
            return Err(err);
        }
        let decision = PlacementDecision {
            room: request.room,
            latency_group: request.latency_group.clone(),
            active,
            standby,
            generation: request.envelope.generation,
        };
        decision.validate()?;
        Ok(decision)
    }
}

pub fn compare_hosts(a: &HostRecord, b: &HostRecord) -> std::cmp::Ordering {
    rank_of(a)
        .group_rtt_ms
        .cmp(&rank_of(b).group_rtt_ms)
        .then(rank_of(b).remaining_rooms.cmp(&rank_of(a).remaining_rooms))
        .then(rank_of(b).remaining_cpu.cmp(&rank_of(a).remaining_cpu))
        .then(a.id.as_uuid().cmp(&b.id.as_uuid()))
}

fn rank_of(host: &HostRecord) -> Rank {
    Rank {
        group_rtt_ms: host.group_rtt_ms,
        remaining_rooms: host.quotas.rooms.saturating_sub(host.usage.rooms),
        remaining_cpu: host.quotas.cpu_millis.saturating_sub(host.usage.cpu_millis),
        host: host.id,
    }
}

fn can_accept(host: &HostRecord, demand: &ResourceQuotas) -> bool {
    let next_cpu = host.usage.cpu_millis.saturating_add(demand.cpu_millis);
    let next_mem = host.usage.memory_bytes.saturating_add(demand.memory_bytes);
    let next_bw = host.usage.bandwidth_bps.saturating_add(demand.bandwidth_bps);
    let next_rooms = host.usage.rooms.saturating_add(1);
    host.eligible
        && next_cpu <= host.quotas.cpu_millis
        && next_mem <= host.quotas.memory_bytes
        && next_bw <= host.quotas.bandwidth_bps
        && next_rooms <= host.quotas.rooms
}

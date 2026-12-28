//! Network endpoints and guest execution have separate thread budgets.
//! Lobby, leases, persistence and match orchestration stay on the service runtime.
use anyhow::{Result, ensure};
use multiplayer_server::affinity;
use std::{env, thread};
use uuid::Uuid;

pub(super) struct Layout {
    pub simulations: usize,
    pub simulation_cpus: Vec<usize>,
    pub network_cpus: Vec<usize>,
}

impl Layout {
    pub fn read(endpoints: usize) -> Result<Self> {
        let default = thread::available_parallelism()
            .map_or(1, usize::from)
            .clamp(1, 4);
        let simulations = env::var("MAURI_SIM_THREADS")
            .ok()
            .map(|s| s.parse())
            .transpose()?
            .unwrap_or(default);
        let pin = match env::var("MAURI_PIN_THREADS").as_deref() {
            Ok("1") => true,
            Ok("0") | Err(env::VarError::NotPresent) => false,
            _ => anyhow::bail!("MAURI_PIN_THREADS must be 0 or 1"),
        };
        Self::allocate(
            simulations,
            endpoints,
            if pin {
                Some(affinity::allowed()?)
            } else {
                None
            },
        )
    }

    fn allocate(simulations: usize, endpoints: usize, allowed: Option<Vec<usize>>) -> Result<Self> {
        ensure!(
            (1..=64).contains(&simulations),
            "MAURI_SIM_THREADS must be 1..64"
        );
        let (mut simulation_cpus, mut network_cpus) = (Vec::new(), Vec::new());
        if let Some(cpus) = allowed {
            ensure!(
                cpus.len() >= simulations + endpoints,
                "MAURI_PIN_THREADS requires Linux and a distinct allowed CPU for every simulation thread and WT endpoint"
            );
            simulation_cpus.extend_from_slice(&cpus[..simulations]);
            network_cpus.extend_from_slice(&cpus[simulations..simulations + endpoints]);
        }
        Ok(Self {
            simulations,
            simulation_cpus,
            network_cpus,
        })
    }
}

// Use separate UUID halves so that network and simulation hotspots need not coincide.
pub(super) fn endpoint(id: Uuid, count: usize) -> usize {
    (id.as_u64_pair().0 % count as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn disjoint_and_cpuset_aware() {
        let layout = Layout::allocate(2, 2, Some(vec![2, 5, 9, 15])).unwrap();
        assert_eq!(layout.simulation_cpus, [2, 5]);
        assert_eq!(layout.network_cpus, [9, 15]);
        assert!(Layout::allocate(2, 2, Some(vec![0, 1, 2])).is_err());
        assert!(Layout::allocate(0, 1, None).is_err());
        assert!(Layout::allocate(65, 2, None).is_err());
        assert!(
            Layout::allocate(3, 2, None)
                .unwrap()
                .network_cpus
                .is_empty()
        );
    }
    #[test]
    fn stable_match_endpoint() {
        for n in 0..32 {
            let id = Uuid::from_u64_pair(n, 10);
            assert_eq!(endpoint(id, 4), n as usize % 4);
            assert_eq!(endpoint(id, 1), 0);
        }
    }
}

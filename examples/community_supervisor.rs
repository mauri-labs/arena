//! Local regional master bridge for the isolated Community Host executable.
//! The master includes this module and owns all child handles.

#![allow(dead_code)]

use mauri_match_service::regional::{
    ArenaTier, FileScopedStore, HostId, HostRecord, JournalCheckpoint, OwnerLease, RegionalError,
    ResourceQuotas, ResourceUsage, RoomId, RoomPhase, RoomSnapshot, ScopedStore, now_unix_ms,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{mpsc, oneshot, watch},
    time::{Instant, sleep_until},
};

const JSON: u8 = 1;
const WASM: u8 = 2;
const CHECKPOINT: u8 = 3;
const MAX_FRAME: usize = 65_536;
const MAX_WASM: usize = 8 * 1024 * 1024;
// The pinned WASM host permits two 8 MiB memories per instance. Restore can
// hold the old and new stores until the new state has been accepted.
const WASM_RESTORE_MEMORY: u64 = 32 * 1024 * 1024;
const MAX_PROCESS_MS: u64 = 3_600_000;

/// Issued by the trusted master after placement commits its reservations,
/// room and lease. The digest is supplied by a trusted local release.
pub struct Allocation {
    pub snapshot: RoomSnapshot,
    pub lease: OwnerLease,
    pub reservation: ResourceQuotas,
    pub consent_expiry_unix_ms: u64,
    pub wasm: Vec<u8>,
    pub digest: [u8; 32],
}

pub enum Request {
    Init {
        config: Value,
    },
    Advance {
        now_ms: u64,
        dt_us: u32,
        events: Value,
    },
    View {
        seat: u32,
    },
    Checkpoint,
    Restore {
        checkpoint: Vec<u8>,
    },
}

pub struct Reply {
    pub value: Value,
    pub checkpoint: Option<Vec<u8>>,
}

/// A bounded checkpoint produced by the drained owner. The master persists
/// the metadata before changing the durable lease and passes this receipt to
/// the replacement once the new room snapshot is committed.
pub struct SavedCheckpoint {
    pub record: JournalCheckpoint,
    owner: HostId,
    wasm_digest: [u8; 32],
    bytes: Vec<u8>,
}

struct Work {
    request: Request,
    drain: bool,
    result: oneshot::Sender<Result<Reply, RegionalError>>,
}

/// One child per room. The master must keep one handle per room and serialize
/// changes to its authority. Deadline, process exit and revocation are events.
pub struct Worker {
    snapshot: RoomSnapshot,
    wasm_digest: [u8; 32],
    deadline: Deadline,
    requests: mpsc::Sender<Work>,
    stop: watch::Sender<Option<RegionalError>>,
    exit: watch::Receiver<Option<RegionalError>>,
}

impl Worker {
    pub async fn start(
        binary: &Path,
        store: &FileScopedStore,
        allocation: Allocation,
    ) -> Result<Self, RegionalError> {
        if !binary.is_absolute() {
            return Err(RegionalError::ConfigInvalid);
        }
        let host = verify_allocation(store, &allocation).await?;
        let (requests, work) = mpsc::channel(1);
        let (stop, invalidation) = watch::channel(None);
        let (done, exit) = watch::channel(None);
        let (admitted, ready) = oneshot::channel();
        let deadline = Deadline::for_allocation(&allocation);
        let worker = Self {
            snapshot: allocation.snapshot.clone(),
            wasm_digest: allocation.digest,
            deadline: deadline.clone(),
            requests,
            stop,
            exit,
        };
        // Cancellation while waiting for admission drops the handle and
        // invalidates the child, even if the initial WASM compile is blocked.
        let dir = tempfile::tempdir().map_err(|_| RegionalError::ConfigInvalid)?;
        let mut child = Command::new(binary)
            .kill_on_drop(true)
            .env_clear()
            .current_dir(dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| RegionalError::ConfigInvalid)?;
        let mut pipes = Pipes::take(&mut child)?;
        tokio::spawn(async move {
            let _dir = dir;
            let mut invalidation = invalidation;
            let reason = tokio::select! {
                biased;
                reason = read_stop(&mut invalidation) => reason,
                _ = sleep_until(deadline.at) => deadline.reason.clone(),
                error = run(&mut pipes, allocation, host, work, admitted) => error,
                _ = child.wait() => deadline.elapsed().unwrap_or(RegionalError::BusUnavailable),
            };
            if child.kill().await.is_err() {
                let _ = child.wait().await;
            }
            done.send_replace(Some(reason));
        });
        if ready.await.is_err() {
            return Err(worker.stopped().await);
        }
        worker.require_running()?;
        Ok(worker)
    }

    pub async fn call(
        &self,
        room: RoomId,
        generation: u64,
        request: Request,
    ) -> Result<Reply, RegionalError> {
        if room != self.snapshot.room {
            return Err(RegionalError::CrossRoomSubject);
        }
        if generation != self.snapshot.envelope.generation {
            return Err(RegionalError::GenerationFence);
        }
        if matches!(request, Request::Restore { .. }) {
            return Err(RegionalError::MissingCheckpoint);
        }
        self.submit(request, false).await
    }

    /// Save and drain in the same child command, then wait for process exit.
    /// No simulation command can run between this save and the fence.
    pub async fn handoff_checkpoint(&self, cursor: u64) -> Result<SavedCheckpoint, RegionalError> {
        if cursor < self.snapshot.journal_cursor {
            return Err(RegionalError::StaleEnvelope);
        }
        let reply = self.submit(Request::Checkpoint, true).await?;
        let reason = self.stopped().await;
        if reason != RegionalError::GenerationFence {
            return Err(reason);
        }
        let bytes = reply.checkpoint.ok_or(RegionalError::MissingCheckpoint)?;
        Ok(SavedCheckpoint {
            record: JournalCheckpoint {
                room: self.snapshot.room,
                envelope: self.snapshot.envelope.clone(),
                cursor,
                digest_hex: hex::encode(Sha256::digest(&bytes)),
            },
            owner: self.snapshot.owner,
            wasm_digest: self.wasm_digest,
            bytes,
        })
    }

    pub async fn restore_handoff(
        &self,
        store: &FileScopedStore,
        checkpoint: SavedCheckpoint,
    ) -> Result<Reply, RegionalError> {
        let snapshot = &self.snapshot;
        let source = &checkpoint.record.envelope;
        if checkpoint.record.room != snapshot.room || source.scope != snapshot.envelope.scope {
            return Err(RegionalError::CrossRoomSubject);
        }
        if source.issuer != snapshot.envelope.issuer
            || source.run != snapshot.envelope.run
            || source.generation.checked_add(1) != Some(snapshot.envelope.generation)
            || checkpoint.owner != snapshot.standby
        {
            return Err(RegionalError::GenerationFence);
        }
        if checkpoint.wasm_digest != self.wasm_digest
            || checkpoint.record.cursor != snapshot.journal_cursor
            || checkpoint.record.digest_hex != hex::encode(Sha256::digest(&checkpoint.bytes))
            || store.load_checkpoint(snapshot.room).await?.as_ref() != Some(&checkpoint.record)
        {
            return Err(RegionalError::MissingCheckpoint);
        }
        self.submit(
            Request::Restore {
                checkpoint: checkpoint.bytes,
            },
            false,
        )
        .await
    }

    async fn submit(&self, request: Request, drain: bool) -> Result<Reply, RegionalError> {
        self.require_running()?;
        let (result, incoming) = oneshot::channel();
        match self.requests.try_send(Work {
            request,
            drain,
            result,
        }) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => return Err(RegionalError::QuotaExceeded),
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(self.stopped().await),
        }
        match incoming.await {
            Ok(reply) => {
                if !drain {
                    self.require_running()?;
                }
                reply
            }
            Err(_) => Err(self.stopped().await),
        }
    }

    /// Signal immediately and wait until the OS process has been reaped.
    pub async fn stop(&self, reason: RegionalError) -> RegionalError {
        self.invalidate(reason);
        self.stopped().await
    }

    pub fn invalidate(&self, reason: RegionalError) {
        self.stop.send_if_modified(|previous| {
            if previous.is_some() {
                return false;
            }
            *previous = Some(reason);
            true
        });
    }

    pub async fn stopped(&self) -> RegionalError {
        read_stop(&mut self.exit.clone()).await
    }

    fn require_running(&self) -> Result<(), RegionalError> {
        self.stop
            .borrow()
            .clone()
            .or_else(|| self.exit.borrow().clone())
            .or_else(|| self.deadline.elapsed())
            .map_or(Ok(()), Err)
    }
}

async fn read_stop(exit: &mut watch::Receiver<Option<RegionalError>>) -> RegionalError {
    exit.wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|reason| reason.clone())
        .unwrap_or(RegionalError::BusUnavailable)
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.invalidate(RegionalError::BusUnavailable);
    }
}

async fn verify_allocation(
    store: &FileScopedStore,
    allocation: &Allocation,
) -> Result<HostRecord, RegionalError> {
    let now = now_unix_ms();
    let snapshot = &allocation.snapshot;
    let lease = &allocation.lease;
    snapshot.validate(now)?;
    lease.require_owner(snapshot.owner, snapshot.envelope.generation, now)?;
    if lease.room != snapshot.room {
        return Err(RegionalError::WrongRoom);
    }
    if snapshot.tier != ArenaTier::Community {
        return Err(RegionalError::UntrustedResult);
    }
    if snapshot.phase != RoomPhase::Active {
        return Err(RegionalError::LeaseExpired);
    }
    if allocation.consent_expiry_unix_ms <= now {
        return Err(RegionalError::ExpiredGrant);
    }
    if store
        .load_room(&snapshot.envelope.scope, snapshot.room)
        .await?
        .as_ref()
        != Some(snapshot)
    {
        return Err(RegionalError::StaleEnvelope);
    }
    if store.load_lease(snapshot.room).await?.as_ref() != Some(lease) {
        return Err(RegionalError::GenerationFence);
    }
    let mut host = store
        .load_host(snapshot.owner)
        .await?
        .ok_or(RegionalError::NotOwner)?;
    let entry = host
        .consent
        .as_ref()
        .ok_or(RegionalError::ConsentRequired)?;
    let consent = store
        .load_consent_record(entry.id.as_str())?
        .ok_or(RegionalError::ConsentRequired)?;
    consent.require_active(snapshot.owner, &snapshot.envelope.scope)?;
    if !host.eligible || host.tier != ArenaTier::Community || consent.granted_unix_ms > now {
        return Err(RegionalError::ConsentRequired);
    }
    if host.latency_group != snapshot.latency_group {
        return Err(RegionalError::WrongLatencyGroup);
    }
    host.consent = Some(consent);
    host.validate()?;

    let quota = &allocation.reservation;
    quota.validate()?;
    let durable_quota = store
        .load_quota_record(host.id)?
        .ok_or(RegionalError::InvalidQuota)?;
    if durable_quota.quotas != host.quotas || durable_quota.usage != host.usage {
        return Err(RegionalError::StoreConflict);
    }
    host.quotas.allows(&host.usage, 0)?;
    let memory_required =
        WASM_RESTORE_MEMORY + 2 * allocation.wasm.len() as u64 + 4 * MAX_FRAME as u64;
    if quota.rooms != 1
        || host.usage.rooms == 0
        || quota.cpu_millis > host.usage.cpu_millis
        || quota.memory_bytes > host.usage.memory_bytes
        || quota.bandwidth_bps > host.usage.bandwidth_bps
        || allocation.wasm.is_empty()
        || allocation.wasm.len() > MAX_WASM
        || memory_required > quota.memory_bytes
    {
        return Err(RegionalError::QuotaExceeded);
    }
    if Sha256::digest(&allocation.wasm)[..] != allocation.digest {
        return Err(RegionalError::MalformedEnvelope);
    }
    // Placement usage already includes this reservation and any other rooms.
    host.quotas = *quota;
    host.usage = ResourceUsage::default();
    host.endpoint = "local-stdin".to_owned();
    Ok(host)
}

#[derive(Clone)]
struct Deadline {
    at: Instant,
    reason: RegionalError,
}

impl Deadline {
    fn elapsed(&self) -> Option<RegionalError> {
        (Instant::now() >= self.at).then(|| self.reason.clone())
    }

    fn for_allocation(allocation: &Allocation) -> Self {
        let now = now_unix_ms();
        let expiry = allocation
            .snapshot
            .envelope
            .expiry_unix_ms
            .min(allocation.consent_expiry_unix_ms);
        let process_limit = u64::from(allocation.reservation.cpu_millis).min(MAX_PROCESS_MS);
        let lease = allocation.lease.expires_unix_ms.saturating_sub(now);
        let grant = expiry.saturating_sub(now);
        let (ms, reason) = if grant <= lease && grant <= process_limit {
            (grant, RegionalError::ExpiredGrant)
        } else if lease <= process_limit {
            (lease, RegionalError::LeaseExpired)
        } else {
            (process_limit, RegionalError::QuotaExceeded)
        };
        Self {
            at: Instant::now() + Duration::from_millis(ms),
            reason,
        }
    }
}

async fn run(
    pipes: &mut Pipes,
    allocation: Allocation,
    host: HostRecord,
    mut work: mpsc::Receiver<Work>,
    admitted: oneshot::Sender<()>,
) -> RegionalError {
    let room = allocation.snapshot.room;
    let generation = allocation.lease.generation;
    if let Err(err) = pipes.allocate(allocation, host).await {
        return err;
    }
    if admitted.send(()).is_err() {
        return RegionalError::BusUnavailable;
    }
    let mut seq = 0_u64;
    while let Some(item) = work.recv().await {
        seq += 1;
        match pipes.call(room, generation, seq, item.request).await {
            Ok(reply) => {
                let _ = item.result.send(Ok(reply));
                if item.drain {
                    return RegionalError::GenerationFence;
                }
            }
            Err(reason) => {
                return reason;
            }
        }
    }
    RegionalError::BusUnavailable
}

struct Pipes {
    input: ChildStdin,
    output: ChildStdout,
}

impl Pipes {
    fn take(child: &mut Child) -> Result<Self, RegionalError> {
        let input = child.stdin.take().ok_or(RegionalError::ConfigInvalid)?;
        let output = child.stdout.take().ok_or(RegionalError::ConfigInvalid)?;
        Ok(Self { input, output })
    }

    async fn allocate(
        &mut self,
        allocation: Allocation,
        host: HostRecord,
    ) -> Result<(), RegionalError> {
        let capacity = allocation.reservation;
        self.send_json(json!({
            "op": "allocate",
            "protocol": 1,
            "host": host,
            "snapshot": allocation.snapshot,
            "lease": allocation.lease,
            "consent_expiry_unix_ms": allocation.consent_expiry_unix_ms,
            "wasm_len": allocation.wasm.len(),
            "digest_hex": hex::encode(allocation.digest),
            "rights": ["init", "advance", "view", "checkpoint", "restore"],
            "policy": {
                "max_input_bytes": MAX_FRAME,
                "max_output_bytes": MAX_FRAME,
                "max_queue": 2,
                "max_rooms": 1,
                "max_process_ms": u64::from(capacity.cpu_millis).min(MAX_PROCESS_MS),
                "max_memory_bytes": capacity.memory_bytes,
                "max_bandwidth_bps": capacity.bandwidth_bps,
                "max_wasm_bytes": allocation.wasm.len(),
            }
        }))
        .await?;
        self.send(WASM, &allocation.wasm, MAX_WASM).await?;
        let response = self.receive_json().await?;
        if response["op"] != "allocated"
            || response["room"] != json!(allocation.snapshot.room)
            || response["generation"] != allocation.lease.generation
            || response["scope"] != json!(allocation.snapshot.envelope.scope)
            || response["host"] != json!(allocation.lease.owner)
        {
            return Err(RegionalError::GenerationFence);
        }
        Ok(())
    }

    async fn call(
        &mut self,
        room: RoomId,
        generation: u64,
        seq: u64,
        request: Request,
    ) -> Result<Reply, RegionalError> {
        let (op, mut envelope, restore) = match request {
            Request::Init { config } => ("init", json!({"config": config}), None),
            Request::Advance {
                now_ms,
                dt_us,
                events,
            } => (
                "advance",
                json!({"now_ms": now_ms, "dt_us": dt_us, "events": events}),
                None,
            ),
            Request::View { seat } => ("view", json!({"seat": seat}), None),
            Request::Checkpoint => ("checkpoint", json!({}), None),
            Request::Restore { checkpoint } => {
                if checkpoint.is_empty() || checkpoint.len() > MAX_FRAME {
                    return Err(RegionalError::MissingCheckpoint);
                }
                (
                    "restore",
                    json!({"checkpoint_len": checkpoint.len()}),
                    Some(checkpoint),
                )
            }
        };
        envelope["op"] = json!(op);
        envelope["right"] = json!(op);
        envelope["seq"] = json!(seq);
        envelope["room"] = json!(room);
        envelope["generation"] = json!(generation);
        self.send_json(envelope).await?;
        if let Some(bytes) = restore {
            self.send(CHECKPOINT, &bytes, MAX_FRAME).await?;
        }
        let value = self.receive_json().await?;
        if value["op"] != "ok" || value["seq"] != seq {
            return Err(RegionalError::GenerationFence);
        }
        let checkpoint = if op == "checkpoint" {
            let bytes = self.receive(CHECKPOINT).await?;
            if bytes.is_empty()
                || value["checkpoint_len"] != bytes.len()
                || value["digest_hex"] != hex::encode(Sha256::digest(&bytes))
            {
                return Err(RegionalError::MissingCheckpoint);
            }
            Some(bytes)
        } else {
            None
        };
        Ok(Reply { value, checkpoint })
    }

    async fn send_json(&mut self, value: Value) -> Result<(), RegionalError> {
        use std::io::{Error, Write};
        struct Bounded(Vec<u8>);
        impl Write for Bounded {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                if self.0.len() + data.len() > MAX_FRAME {
                    return Err(Error::other("quota_exceeded"));
                }
                self.0.extend_from_slice(data);
                Ok(data.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut buffer = Bounded(Vec::new());
        serde_json::to_writer(&mut buffer, &value).map_err(|_| RegionalError::QuotaExceeded)?;
        self.send(JSON, &buffer.0, MAX_FRAME).await
    }

    async fn send(&mut self, kind: u8, bytes: &[u8], cap: usize) -> Result<(), RegionalError> {
        if bytes.len() > cap {
            return Err(RegionalError::QuotaExceeded);
        }
        self.input
            .write_u32((bytes.len() + 1) as u32)
            .await
            .map_err(closed)?;
        self.input.write_u8(kind).await.map_err(closed)?;
        self.input.write_all(bytes).await.map_err(closed)?;
        self.input.flush().await.map_err(closed)
    }

    async fn receive_json(&mut self) -> Result<Value, RegionalError> {
        let value: Value = serde_json::from_slice(&self.receive(JSON).await?)
            .map_err(|_| RegionalError::MalformedEnvelope)?;
        if value["op"] == "dropped" {
            return Err(match value["reason"].as_str() {
                Some("consent_revoked") => RegionalError::ConsentRevoked,
                Some("expired_grant") => RegionalError::ExpiredGrant,
                Some("lease_expired") => RegionalError::LeaseExpired,
                Some("quota_exceeded") => RegionalError::QuotaExceeded,
                Some("missing_checkpoint") => RegionalError::MissingCheckpoint,
                _ => RegionalError::BusUnavailable,
            });
        }
        Ok(value)
    }

    async fn receive(&mut self, expected_kind: u8) -> Result<Vec<u8>, RegionalError> {
        let len = self.output.read_u32().await.map_err(closed)? as usize;
        if len == 0 || len > MAX_FRAME + 1 {
            return Err(RegionalError::QuotaExceeded);
        }
        let kind = self.output.read_u8().await.map_err(closed)?;
        if kind != expected_kind {
            return Err(RegionalError::MalformedEnvelope);
        }
        let mut body = vec![0; len - 1];
        self.output.read_exact(&mut body).await.map_err(closed)?;
        Ok(body)
    }
}

fn closed(_: std::io::Error) -> RegionalError {
    RegionalError::BusUnavailable
}

fn main() {}

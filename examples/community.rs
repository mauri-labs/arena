//! Voluntary per-room community worker. One process owns exactly one room.
//! Control is bounded stdin/stdout framing only. No HTTP, network, files,
//! operator credentials, ambient imports, other rooms, or ratings.

use mauri_match_service::regional::{
    now_unix_ms, ArenaTier, CommunityConsent, HostRecord, OwnerLease, RoomId, RoomPhase,
    RoomSnapshot, MAX_ROOMS,
};
use multiplayer_wasm_host::{Compiled, Instance, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    io,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    sync::mpsc,
    time::sleep_until,
};

const KIND_JSON: u8 = 1;
const KIND_WASM: u8 = 2;
const KIND_CHECKPOINT: u8 = 3;
const HARD_FRAME: usize = 32 * 1024 * 1024;
const HARD_CONTROL: usize = 65_536;
const HARD_QUEUE: usize = 32;
const HARD_PROCESS_MS: u64 = 3_600_000;
const PROTOCOL: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Policy {
    max_input_bytes: usize,
    max_output_bytes: usize,
    max_queue: usize,
    max_rooms: usize,
    max_process_ms: u64,
    max_memory_bytes: u64,
    max_bandwidth_bps: u64,
    max_wasm_bytes: usize,
}

impl Policy {
    fn validate(&self, host: &HostRecord) -> Result<(), &'static str> {
        if self.max_input_bytes == 0
            || self.max_input_bytes > HARD_FRAME
            || self.max_output_bytes == 0
            || self.max_output_bytes > HARD_FRAME
            || self.max_queue == 0
            || self.max_queue > HARD_QUEUE
            || self.max_rooms != 1
            || self.max_process_ms == 0
            || self.max_process_ms > HARD_PROCESS_MS
            || self.max_memory_bytes == 0
            || self.max_bandwidth_bps == 0
            || self.max_wasm_bytes == 0
            || self.max_wasm_bytes > HARD_FRAME
        {
            return Err("invalid_quota");
        }
        if self.max_memory_bytes > host.quotas.memory_bytes
            || self.max_bandwidth_bps > host.quotas.bandwidth_bps
            || u32::try_from(self.max_process_ms).unwrap_or(u32::MAX) > host.quotas.cpu_millis
        {
            return Err("quota_exceeded");
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
struct Allocate {
    op: String,
    protocol: u32,
    host: HostRecord,
    snapshot: RoomSnapshot,
    lease: OwnerLease,
    consent_expiry_unix_ms: u64,
    digest_hex: String,
    wasm_len: usize,
    rights: Vec<String>,
    policy: Policy,
}

#[derive(Debug, Deserialize)]
struct Command {
    op: String,
    seq: u64,
    room: RoomId,
    generation: u64,
    right: String,
    #[serde(default)]
    config: Option<Value>,
    #[serde(default)]
    now_ms: Option<u64>,
    #[serde(default)]
    dt_us: Option<u32>,
    #[serde(default)]
    events: Option<Value>,
    #[serde(default)]
    seat: Option<u32>,
    #[serde(default)]
    checkpoint_len: Option<usize>,
    #[serde(default)]
    policy: Option<Value>,
}

#[derive(Debug)]
struct Frame {
    kind: u8,
    body: Vec<u8>,
}

struct Bound {
    host: HostRecord,
    snapshot: RoomSnapshot,
    lease: OwnerLease,
    consent: CommunityConsent,
    consent_expiry_unix_ms: u64,
    rights: Vec<String>,
    policy: Policy,
    digest_hex: String,
    wasm_len: usize,
    seq: u64,
    started: Instant,
    bytes_in: u64,
    bytes_out: u64,
    tokens: f64,
    last_token: Instant,
    compiled: Option<Compiled>,
    instance: Option<Instance>,
    inited: bool,
    init_config: Option<Value>,
}

enum Incoming {
    Frame(Frame),
    Closed,
    Overrun,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(reason) = run().await {
        let _ = write_json_stdout(&json!({"op":"dropped","reason": reason})).await;
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let mut stdin = BufReader::new(tokio::io::stdin());
    let first = read_frame(&mut stdin, HARD_CONTROL + 1)
        .await
        .map_err(frame_io)?
        .ok_or_else(|| "closed_parent".to_string())?;
    if first.kind != KIND_JSON {
        return Err("malformed_envelope".into());
    }
    let allocate: Allocate =
        serde_json::from_slice(&first.body).map_err(|_| "malformed_envelope".to_string())?;
    let mut bound = admit(allocate, first.body.len() as u64)?;
    bound.charge_in(first.body.len() as u64 + 5)?;

    let wasm = read_frame(&mut stdin, bound.policy.max_wasm_bytes + 1)
        .await
        .map_err(frame_io)?
        .ok_or_else(|| "closed_parent".to_string())?;
    bound.charge_in(wasm.body.len() as u64 + 5)?;
    if wasm.kind != KIND_WASM {
        return Err("malformed_envelope".into());
    }
    compile_wasm(&mut bound, &wasm.body)?;
    let allocated = json!({
        "op": "allocated",
        "room": bound.snapshot.room,
        "generation": bound.lease.generation,
        "scope": bound.snapshot.envelope.scope,
        "host": bound.host.id,
    });
    let allocated_len = serde_json::to_vec(&allocated)
        .map(|body| body.len() as u64 + 5)
        .unwrap_or(128);
    write_json_stdout(&allocated)
        .await
        .map_err(|_| "closed_parent".to_string())?;
    bound.charge_out(allocated_len)?;

    let (tx, mut rx) = mpsc::channel::<Incoming>(bound.policy.max_queue);
    let max_in = bound.frame_limit();
    tokio::spawn(async move {
        loop {
            match read_frame(&mut stdin, max_in).await {
                Ok(Some(frame)) => {
                    if tx.try_send(Incoming::Frame(frame)).is_err() {
                        let _ = tx.try_send(Incoming::Overrun);
                        break;
                    }
                }
                Ok(None) => {
                    let _ = tx.send(Incoming::Closed).await;
                    break;
                }
                Err(_) => {
                    let _ = tx.send(Incoming::Overrun).await;
                    break;
                }
            }
        }
    });

    loop {
        bound.enforce_live()?;
        let lease_at = deadline_instant(bound.lease.expires_unix_ms);
        let consent_at = deadline_instant(bound.consent_expiry_unix_ms);
        let envelope_at = deadline_instant(bound.snapshot.envelope.expiry_unix_ms);
        let process_at = bound.started + Duration::from_millis(bound.policy.max_process_ms);
        tokio::select! {
            biased;
            _ = sleep_until(lease_at.into()) => {
                return Err("lease_expired".into());
            }
            _ = sleep_until(consent_at.into()) => {
                return Err("expired_grant".into());
            }
            _ = sleep_until(envelope_at.into()) => {
                return Err("expired_grant".into());
            }
            _ = sleep_until(process_at.into()) => {
                return Err("quota_exceeded".into());
            }
            incoming = rx.recv() => {
                match incoming {
                    None | Some(Incoming::Closed) => return Ok(()),
                    Some(Incoming::Overrun) => return Err("quota_exceeded".into()),
                    Some(Incoming::Frame(frame)) => {
                        bound.charge_in(frame.body.len() as u64 + 5)?;
                        handle_frame(&mut bound, frame, &mut rx).await?;
                    }
                }
            }
        }
    }
}

fn admit(allocate: Allocate, _frame_len: u64) -> Result<Bound, String> {
    if allocate.op != "allocate" || allocate.protocol != PROTOCOL {
        return Err("malformed_envelope".into());
    }
    let now = now_unix_ms();
    allocate.host.validate().map_err(|e| e.code().to_string())?;
    if allocate.host.tier != ArenaTier::Community || !allocate.host.eligible {
        return Err("consent_required".into());
    }
    let consent = allocate
        .host
        .consent
        .clone()
        .ok_or_else(|| "consent_required".to_string())?;
    consent
        .require_active(allocate.host.id, &allocate.snapshot.envelope.scope)
        .map_err(|e| e.code().to_string())?;
    if allocate.consent_expiry_unix_ms == 0 || now >= allocate.consent_expiry_unix_ms {
        return Err("expired_grant".into());
    }
    if consent.granted_unix_ms > now {
        return Err("consent_required".into());
    }
    allocate
        .snapshot
        .validate(now)
        .map_err(|e| e.code().to_string())?;
    allocate
        .lease
        .require_owner(allocate.host.id, allocate.snapshot.envelope.generation, now)
        .map_err(|e| e.code().to_string())?;
    if allocate.snapshot.tier != ArenaTier::Community {
        return Err("untrusted_result".into());
    }
    if matches!(
        allocate.snapshot.phase,
        RoomPhase::Closed | RoomPhase::Frozen
    ) {
        return Err("lease_expired".into());
    }
    if allocate.snapshot.owner != allocate.host.id
        || allocate.lease.owner != allocate.host.id
        || allocate.snapshot.room != allocate.lease.room
        || allocate.snapshot.envelope.generation != allocate.lease.generation
        || allocate.snapshot.envelope.scope != consent.scope
    {
        return Err("generation_fence".into());
    }
    allocate
        .host
        .quotas
        .allows(&allocate.host.usage, 1)
        .map_err(|e| e.code().to_string())?;
    if usize::from(allocate.host.quotas.rooms) > MAX_ROOMS {
        return Err("room_limit".into());
    }
    allocate
        .policy
        .validate(&allocate.host)
        .map_err(|s| s.to_string())?;
    if allocate.wasm_len == 0 || allocate.wasm_len > allocate.policy.max_wasm_bytes {
        return Err("quota_exceeded".into());
    }
    if allocate.wasm_len as u64 > allocate.policy.max_memory_bytes {
        return Err("quota_exceeded".into());
    }
    if allocate.digest_hex.len() != 64
        || !allocate.digest_hex.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err("malformed_envelope".into());
    }
    if allocate.rights.is_empty() {
        return Err("unknown_capability".into());
    }
    for right in &allocate.rights {
        if !matches!(
            right.as_str(),
            "init" | "advance" | "view" | "checkpoint" | "restore"
        ) {
            return Err("unknown_capability".into());
        }
    }
    let burst = allocate
        .policy
        .max_input_bytes
        .saturating_add(allocate.wasm_len)
        .saturating_add(allocate.policy.max_output_bytes) as f64;
    Ok(Bound {
        host: allocate.host,
        snapshot: allocate.snapshot,
        lease: allocate.lease,
        consent,
        consent_expiry_unix_ms: allocate.consent_expiry_unix_ms,
        rights: allocate.rights,
        policy: allocate.policy,
        digest_hex: allocate.digest_hex.to_ascii_lowercase(),
        wasm_len: allocate.wasm_len,
        seq: 0,
        started: Instant::now(),
        bytes_in: 0,
        bytes_out: 0,
        tokens: burst,
        last_token: Instant::now(),
        compiled: None,
        instance: None,
        inited: false,
        init_config: None,
    })
}

fn compile_wasm(bound: &mut Bound, bytes: &[u8]) -> Result<(), String> {
    if bytes.len() != bound.wasm_len || bytes.len() > bound.policy.max_wasm_bytes {
        return Err("quota_exceeded".into());
    }
    let digest = hex::encode(Sha256::digest(bytes));
    if digest
        .as_bytes()
        .ct_eq(bound.digest_hex.as_bytes())
        .unwrap_u8()
        != 1
    {
        return Err("malformed_envelope".into());
    }
    bound.enforce_memory(bytes.len() as u64)?;
    let runtime = Runtime::new().map_err(|e| e.to_string())?;
    let compiled = runtime.compile(bytes).map_err(|e| e.to_string())?;
    let instance = compiled.instantiate().map_err(|e| e.to_string())?;
    bound.compiled = Some(compiled);
    bound.instance = Some(instance);
    Ok(())
}

async fn handle_frame(
    bound: &mut Bound,
    frame: Frame,
    rx: &mut mpsc::Receiver<Incoming>,
) -> Result<(), String> {
    bound.enforce_live()?;
    if frame.kind != KIND_JSON {
        return Err("malformed_envelope".into());
    }
    if frame.body.len() > bound.policy.max_input_bytes.min(HARD_CONTROL) {
        return Err("quota_exceeded".into());
    }
    let value: Value =
        serde_json::from_slice(&frame.body).map_err(|_| "malformed_envelope".to_string())?;
    if value.get("policy").is_some() && value.get("op").and_then(Value::as_str) != Some("allocate")
    {
        return Err("stale_envelope".into());
    }
    let op = value
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| "malformed_envelope".to_string())?
        .to_string();
    if op == "allocate" {
        return Err("room_limit".into());
    }
    if matches!(op.as_str(), "submit_result" | "ratings" | "rate") {
        return Err("untrusted_result".into());
    }
    let command: Command =
        serde_json::from_value(value).map_err(|_| "malformed_envelope".to_string())?;
    match command.op.as_str() {
        "revoke" | "drop" => {
            bound.bind_command(&command, command.op.as_str())?;
            if command.op == "revoke" {
                let now = now_unix_ms();
                bound
                    .consent
                    .revoke(now)
                    .map_err(|e| e.code().to_string())?;
                bound.host.consent = Some(bound.consent.clone());
                bound.host.eligible = false;
                return Err("consent_revoked".into());
            }
            return Err("closed_parent".into());
        }
        "init" | "advance" | "view" | "checkpoint" | "restore" => {}
        _ => return Err("unknown_capability".into()),
    }
    bound.bind_command(&command, &command.op)?;
    match command.op.as_str() {
        "init" => {
            let config = command
                .config
                .ok_or_else(|| "malformed_envelope".to_string())?;
            let instance = bound
                .instance
                .as_mut()
                .ok_or_else(|| "malformed_envelope".to_string())?;
            instance.init(&config).map_err(|e| e.to_string())?;
            bound.init_config = Some(config);
            bound.inited = true;
            reply_ok(bound, command.seq, json!({})).await?;
        }
        "advance" => {
            if !bound.inited {
                return Err("malformed_envelope".into());
            }
            let now_ms = command
                .now_ms
                .ok_or_else(|| "malformed_envelope".to_string())?;
            let dt_us = command.dt_us.unwrap_or(0);
            let events = command.events.unwrap_or_else(|| json!([]));
            let encoded = serde_json::to_vec(&events).map_err(|e| e.to_string())?;
            if encoded.len() > bound.policy.max_input_bytes {
                return Err("quota_exceeded".into());
            }
            let instance = bound
                .instance
                .as_mut()
                .ok_or_else(|| "malformed_envelope".to_string())?;
            let result = instance
                .advance(now_ms, dt_us, &events)
                .map_err(|e| e.to_string())?;
            reply_ok(bound, command.seq, json!({"result": result})).await?;
        }
        "view" => {
            if !bound.inited {
                return Err("malformed_envelope".into());
            }
            let seat = command.seat.unwrap_or(0);
            let instance = bound
                .instance
                .as_mut()
                .ok_or_else(|| "malformed_envelope".to_string())?;
            let view = instance.view(seat).map_err(|e| e.to_string())?;
            reply_ok(bound, command.seq, json!({"view": view})).await?;
        }
        "checkpoint" => {
            if !bound.inited {
                return Err("malformed_envelope".into());
            }
            let instance = bound
                .instance
                .as_mut()
                .ok_or_else(|| "malformed_envelope".to_string())?;
            let bytes = instance.save().map_err(|e| e.to_string())?;
            if bytes.len() > bound.policy.max_output_bytes {
                return Err("quota_exceeded".into());
            }
            bound.enforce_memory(bytes.len() as u64)?;
            reply_ok(
                bound,
                command.seq,
                json!({"checkpoint_len": bytes.len(), "digest_hex": hex::encode(Sha256::digest(&bytes))}),
            )
            .await?;
            write_frame_stdout(KIND_CHECKPOINT, &bytes)
                .await
                .map_err(|_| "closed_parent".to_string())?;
            bound.charge_out(bytes.len() as u64 + 5)?;
        }
        "restore" => {
            if command.policy.is_some() {
                return Err("stale_envelope".into());
            }
            let expect = command
                .checkpoint_len
                .ok_or_else(|| "malformed_envelope".to_string())?;
            if expect == 0 || expect > bound.policy.max_input_bytes {
                return Err("quota_exceeded".into());
            }
            let lease_at = deadline_instant(bound.lease.expires_unix_ms);
            let consent_at = deadline_instant(bound.consent_expiry_unix_ms);
            let envelope_at = deadline_instant(bound.snapshot.envelope.expiry_unix_ms);
            let next = tokio::select! {
                biased;
                _ = sleep_until(lease_at.into()) => {
                    return Err("lease_expired".into());
                }
                _ = sleep_until(consent_at.into()) => {
                    return Err("expired_grant".into());
                }
                _ = sleep_until(envelope_at.into()) => {
                    return Err("expired_grant".into());
                }
                incoming = rx.recv() => {
                    incoming.ok_or_else(|| "closed_parent".to_string())?
                }
            };
            let frame = match next {
                Incoming::Frame(frame) => frame,
                Incoming::Closed => return Err("closed_parent".into()),
                Incoming::Overrun => return Err("quota_exceeded".into()),
            };
            bound.charge_in(frame.body.len() as u64 + 5)?;
            if frame.kind != KIND_CHECKPOINT || frame.body.len() != expect {
                return Err("missing_checkpoint".into());
            }
            bound.enforce_memory(frame.body.len() as u64)?;
            let compiled = bound
                .compiled
                .as_ref()
                .ok_or_else(|| "malformed_envelope".to_string())?;
            let mut fresh = compiled.instantiate().map_err(|e| e.to_string())?;
            if let Some(config) = bound.init_config.clone() {
                fresh.init(&config).map_err(|e| e.to_string())?;
            }
            fresh.restore(&frame.body).map_err(|e| e.to_string())?;
            bound.instance = Some(fresh);
            bound.inited = true;
            reply_ok(bound, command.seq, json!({})).await?;
        }
        _ => return Err("unknown_capability".into()),
    }
    Ok(())
}

impl Bound {
    fn frame_limit(&self) -> usize {
        self.policy
            .max_input_bytes
            .max(self.policy.max_wasm_bytes)
            .min(HARD_FRAME)
            + 1
    }

    fn bind_command(&mut self, command: &Command, needed: &str) -> Result<(), String> {
        if command.room != self.snapshot.room {
            return Err("cross_room_subject".into());
        }
        if command.generation != self.lease.generation {
            return Err("generation_fence".into());
        }
        let right = if needed == "revoke" || needed == "drop" {
            needed
        } else {
            command.right.as_str()
        };
        if needed != "revoke" && needed != "drop" {
            if command.right != command.op {
                return Err("unknown_capability".into());
            }
            if !self.rights.iter().any(|r| r == right) {
                return Err("unknown_capability".into());
            }
        }
        if command.seq != self.seq + 1 {
            return Err("stale_envelope".into());
        }
        self.seq = command.seq;
        Ok(())
    }

    fn enforce_live(&mut self) -> Result<(), String> {
        let now = now_unix_ms();
        self.lease
            .require_owner(self.host.id, self.snapshot.envelope.generation, now)
            .map_err(|e| e.code().to_string())?;
        self.consent
            .require_active(self.host.id, &self.snapshot.envelope.scope)
            .map_err(|e| e.code().to_string())?;
        if now >= self.consent_expiry_unix_ms {
            return Err("expired_grant".into());
        }
        self.snapshot
            .validate(now)
            .map_err(|e| e.code().to_string())?;
        if self.started.elapsed() > Duration::from_millis(self.policy.max_process_ms) {
            return Err("quota_exceeded".into());
        }
        self.refill_tokens();
        Ok(())
    }

    fn enforce_memory(&self, extra: u64) -> Result<(), String> {
        let used = self.wasm_len as u64 + extra + self.bytes_in.min(self.policy.max_memory_bytes);
        if extra > self.policy.max_memory_bytes
            || self.wasm_len as u64 + extra > self.policy.max_memory_bytes
            || used > self.policy.max_memory_bytes.saturating_mul(2)
        {
            return Err("quota_exceeded".into());
        }
        Ok(())
    }

    fn refill_tokens(&mut self) {
        let elapsed = self.last_token.elapsed().as_secs_f64();
        self.last_token = Instant::now();
        let burst = self
            .policy
            .max_input_bytes
            .saturating_add(self.wasm_len)
            .saturating_add(self.policy.max_output_bytes) as f64;
        self.tokens = (self.tokens + elapsed * (self.policy.max_bandwidth_bps as f64) / 8.0).min(burst);
    }

    fn charge_in(&mut self, n: u64) -> Result<(), String> {
        self.refill_tokens();
        self.bytes_in = self.bytes_in.saturating_add(n);
        if (n as f64) > self.tokens {
            return Err("quota_exceeded".into());
        }
        self.tokens -= n as f64;
        Ok(())
    }

    fn charge_out(&mut self, n: u64) -> Result<(), String> {
        self.refill_tokens();
        self.bytes_out = self.bytes_out.saturating_add(n);
        if n as usize > self.policy.max_output_bytes && n > 256 {
            return Err("quota_exceeded".into());
        }
        if (n as f64) > self.tokens {
            return Err("quota_exceeded".into());
        }
        self.tokens -= n as f64;
        Ok(())
    }
}

async fn reply_ok(bound: &mut Bound, seq: u64, extra: Value) -> Result<(), String> {
    let mut body = json!({"op":"ok","seq": seq});
    if let Some(map) = extra.as_object() {
        for (k, v) in map {
            body[k] = v.clone();
        }
    }
    let encoded = serde_json::to_vec(&body).map_err(|e| e.to_string())?;
    if encoded.len() > bound.policy.max_output_bytes {
        return Err("quota_exceeded".into());
    }
    write_frame_stdout(KIND_JSON, &encoded)
        .await
        .map_err(|_| "closed_parent".to_string())?;
    bound.charge_out(encoded.len() as u64 + 5)?;
    Ok(())
}

fn deadline_instant(unix_ms: u64) -> Instant {
    let now = now_unix_ms();
    if unix_ms <= now {
        Instant::now()
    } else {
        Instant::now() + Duration::from_millis(unix_ms - now)
    }
}

fn frame_io(err: io::Error) -> String {
    if err.kind() == io::ErrorKind::InvalidData {
        "quota_exceeded".into()
    } else {
        "closed_parent".into()
    }
}

async fn read_frame<R: AsyncReadExt + Unpin>(
    reader: &mut R,
    max_body: usize,
) -> io::Result<Option<Frame>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > max_body || len > HARD_FRAME + 1 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "quota_exceeded"));
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;
    let kind = payload[0];
    let body = payload[1..].to_vec();
    Ok(Some(Frame { kind, body }))
}

async fn write_json_stdout(value: &Value) -> io::Result<()> {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{\"op\":\"dropped\"}".to_vec());
    write_frame_stdout(KIND_JSON, &body).await
}

async fn write_frame_stdout(kind: u8, body: &[u8]) -> io::Result<()> {
    let mut stdout = tokio::io::stdout();
    let len = (body.len() + 1) as u32;
    stdout.write_all(&len.to_be_bytes()).await?;
    stdout.write_all(&[kind]).await?;
    stdout.write_all(body).await?;
    stdout.flush().await
}

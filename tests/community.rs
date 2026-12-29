//! Child-process checks for the voluntary community worker example.
//! The worker runs with a cleared environment and a temporary directory.

use mauri_match_service::regional::{
    now_unix_ms, ArenaTier, CommunityConsent, ConsentId, HostId, HostRecord, IssuerId,
    LatencyGroupId, OwnerLease, ResourceQuotas, ResourceUsage, RoomId, RoomPhase, RoomSnapshot,
    RunId, ScopeId, ScopedEnvelope,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Read, Write},
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::OnceLock,
    thread,
    time::Duration,
};
use uuid::Uuid;

const KIND_JSON: u8 = 1;
const KIND_WASM: u8 = 2;
const KIND_CHECKPOINT: u8 = 3;

fn example_name() -> &'static str {
    if cfg!(windows) {
        "community.exe"
    } else {
        "community"
    }
}

fn existing_bin(path: PathBuf) -> Option<PathBuf> {
    path.is_file().then_some(path)
}

fn fresh_bin(path: PathBuf) -> Option<PathBuf> {
    let bin = existing_bin(path)?;
    let src = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/community.rs");
    let bin_mtime = fs::metadata(&bin).and_then(|m| m.modified()).ok()?;
    let src_mtime = fs::metadata(&src).and_then(|m| m.modified()).ok()?;
    (bin_mtime >= src_mtime).then_some(bin)
}

fn nearby_example() -> Option<PathBuf> {
    let name = example_name();
    let mut candidates = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            if dir.file_name().and_then(|n| n.to_str()) == Some("deps") {
                if let Some(profile) = dir.parent() {
                    candidates.push(profile.join("examples").join(name));
                }
            }
            candidates.push(dir.join("examples").join(name));
            candidates.push(dir.join(name));
        }
    }
    if let Some(target) = std::env::var_os("CARGO_TARGET_DIR") {
        let target = PathBuf::from(target);
        candidates.push(target.join("debug").join("examples").join(name));
        candidates.push(target.join("examples").join(name));
    }
    candidates.push(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target/debug/examples")
            .join(name),
    );
    candidates.into_iter().find_map(fresh_bin)
}

fn build_example() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let target_dir = std::env::var_os("CARGO_TARGET_TMPDIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join("community-worker-target");
    let status = Command::new(env!("CARGO"))
        .args(["build", "--locked", "--example", "community", "--target-dir"])
        .arg(&target_dir)
        .current_dir(&manifest)
        .env_remove("CARGO_TARGET_DIR")
        .status()
        .expect("build community example");
    assert!(status.success(), "community example build failed");
    let bin = target_dir.join("debug").join("examples").join(example_name());
    existing_bin(bin.clone()).unwrap_or_else(|| {
        panic!("community example missing after build: {}", bin.display());
    })
}

fn example_bin() -> PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        if let Ok(path) = std::env::var("CARGO_BIN_EXE_community") {
            if let Some(bin) = existing_bin(PathBuf::from(path)) {
                return bin;
            }
        }
        nearby_example().unwrap_or_else(build_example)
    })
    .clone()
}

fn rules_wasm_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("examples/tic-tac-toe/target/wasm32-wasip2/release/tic_tac_toe.wasm")
}

fn build_rules_wasm() {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let status = Command::new(env!("CARGO"))
        .args([
            "build",
            "--locked",
            "--release",
            "--target",
            "wasm32-wasip2",
            "--manifest-path",
            "examples/tic-tac-toe/Cargo.toml",
            "--target-dir",
            "examples/tic-tac-toe/target",
        ])
        .current_dir(&manifest)
        .status()
        .expect("build tic-tac-toe wasip2 component");
    assert!(status.success(), "tic-tac-toe wasip2 component build failed");
}

fn rules_wasm() -> Vec<u8> {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| {
        let path = rules_wasm_path();
        if !path.is_file() {
            build_rules_wasm();
        }
        fs::read(&path).expect("tic-tac-toe wasip2 component")
    })
    .clone()
}

/// Wasmtime init is ~1.5s in debug and slower with nine concurrent workers.
const IDLE_EXPIRY_MS: u64 = 15_000;

fn room() -> RoomId {
    RoomId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440000))
}

fn other_room() -> RoomId {
    RoomId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440099))
}

fn host_id() -> HostId {
    HostId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440001))
}

fn standby_id() -> HostId {
    HostId::new(Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440002))
}

fn scope() -> ScopeId {
    ScopeId::parse("scope-a").unwrap()
}

fn quotas() -> ResourceQuotas {
    ResourceQuotas {
        cpu_millis: 30_000,
        memory_bytes: 64 * 1024 * 1024,
        bandwidth_bps: 64_000_000,
        rooms: 1,
    }
}

fn host(now: u64) -> HostRecord {
    let consent = CommunityConsent::issue(
        ConsentId::parse("consent-a").unwrap(),
        host_id(),
        scope(),
        now.saturating_sub(1).max(1),
    )
    .unwrap();
    HostRecord {
        id: host_id(),
        tier: ArenaTier::Community,
        latency_group: LatencyGroupId::parse("lat-a").unwrap(),
        endpoint: "local-stdin".into(),
        quotas: quotas(),
        usage: ResourceUsage::default(),
        eligible: true,
        consent: Some(consent),
        group_rtt_ms: 1,
    }
}

fn snapshot(now: u64, generation: u64, expiry: u64) -> RoomSnapshot {
    RoomSnapshot {
        room: room(),
        tier: ArenaTier::Community,
        phase: RoomPhase::Active,
        envelope: ScopedEnvelope {
            issuer: IssuerId::parse("issuer-a").unwrap(),
            scope: scope(),
            run: RunId::parse("run-a").unwrap(),
            revision: 1,
            generation,
            expiry_unix_ms: expiry.max(now + 1),
        },
        owner: host_id(),
        standby: standby_id(),
        latency_group: LatencyGroupId::parse("lat-a").unwrap(),
        journal_cursor: 0,
    }
}

fn lease(generation: u64, expiry: u64) -> OwnerLease {
    OwnerLease {
        room: room(),
        owner: host_id(),
        generation,
        expires_unix_ms: expiry,
    }
}

fn policy() -> Value {
    json!({
        "max_input_bytes": 65536,
        "max_output_bytes": 65536,
        "max_queue": 8,
        "max_rooms": 1,
        "max_process_ms": 20000,
        "max_memory_bytes": 64 * 1024 * 1024,
        "max_bandwidth_bps": 32_000_000,
        "max_wasm_bytes": 32 * 1024 * 1024
    })
}

struct Worker {
    child: Option<Child>,
    pid: u32,
    stdin: Option<ChildStdin>,
    stdout: ChildStdout,
    _dir: tempfile::TempDir,
}

impl Worker {
    fn spawn() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let bin = example_bin();
        assert!(
            bin.is_file(),
            "missing community example at {}",
            bin.display()
        );
        let mut child = Command::new(&bin)
            .env_clear()
            .current_dir(dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|err| panic!("spawn community example {}: {err}", bin.display()));
        let pid = child.id();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        if let Some(mut stderr) = child.stderr.take() {
            thread::spawn(move || {
                let mut buf = Vec::new();
                let _ = stderr.read_to_end(&mut buf);
            });
        }
        Self {
            child: Some(child),
            pid,
            stdin: Some(stdin),
            stdout,
            _dir: dir,
        }
    }

    fn send_json(&mut self, value: &Value) {
        let body = serde_json::to_vec(value).unwrap();
        self.send_frame(KIND_JSON, &body);
    }

    fn send_frame(&mut self, kind: u8, body: &[u8]) {
        let len = (body.len() + 1) as u32;
        let stdin = self.stdin.as_mut().expect("stdin");
        stdin.write_all(&len.to_be_bytes()).unwrap();
        stdin.write_all(&[kind]).unwrap();
        stdin.write_all(body).unwrap();
        stdin.flush().unwrap();
    }

    fn send_raw_len(&mut self, len: u32) {
        let stdin = self.stdin.as_mut().expect("stdin");
        stdin.write_all(&len.to_be_bytes()).unwrap();
        stdin.flush().unwrap();
    }

    fn close_stdin(&mut self) {
        self.stdin.take();
    }

    fn read_frame(&mut self) -> (u8, Vec<u8>) {
        let mut len_buf = [0u8; 4];
        self.stdout.read_exact(&mut len_buf).expect("frame length");
        let len = u32::from_be_bytes(len_buf) as usize;
        let mut payload = vec![0u8; len];
        self.stdout.read_exact(&mut payload).expect("frame body");
        (payload[0], payload[1..].to_vec())
    }

    fn read_json(&mut self) -> Value {
        let (kind, body) = self.read_frame();
        assert_eq!(kind, KIND_JSON);
        serde_json::from_slice(&body).unwrap()
    }

    fn wait_exit(&mut self, timeout: Duration) -> std::process::ExitStatus {
        let mut child = self.child.take().expect("community worker child");
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        thread::spawn(move || {
            let waited = child.wait();
            let _ = tx.send((child, waited));
        });
        match rx.recv_timeout(timeout) {
            Ok((child, Ok(status))) => {
                self.child = Some(child);
                status
            }
            Ok((_, Err(err))) => panic!("community worker wait failed: {err}"),
            Err(_) => {
                self.close_stdin();
                let _ = Command::new("kill")
                    .args(["-9", &self.pid.to_string()])
                    .status();
                panic!("community worker timed out");
            }
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stdin.take();
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        } else {
            let _ = Command::new("kill")
                .args(["-9", &self.pid.to_string()])
                .status();
        }
    }
}

fn allocate_msg(now: u64, wasm: &[u8], lease_expiry: u64, consent_expiry: u64, policy: Value) -> Value {
    json!({
        "op": "allocate",
        "protocol": 1,
        "host": host(now),
        "snapshot": snapshot(now, 1, lease_expiry.max(now + 60_000)),
        "lease": lease(1, lease_expiry),
        "consent_expiry_unix_ms": consent_expiry,
        "digest_hex": hex::encode(Sha256::digest(wasm)),
        "wasm_len": wasm.len(),
        "rights": ["init", "advance", "view", "checkpoint", "restore"],
        "policy": policy
    })
}

fn boot(worker: &mut Worker, wasm: &[u8], allocate: Value) -> Value {
    worker.send_json(&allocate);
    worker.send_frame(KIND_WASM, wasm);
    worker.read_json()
}

fn cmd(op: &str, seq: u64, room: RoomId, generation: u64) -> Value {
    json!({
        "op": op,
        "seq": seq,
        "room": room,
        "generation": generation,
        "right": op
    })
}

fn init_and_sit(worker: &mut Worker) {
    let mut init = cmd("init", 1, room(), 1);
    init["config"] = json!({"matchId":"community-1","players":2,"seed":1});
    worker.send_json(&init);
    assert_eq!(worker.read_json()["op"], "ok");
    let mut presence = cmd("advance", 2, room(), 1);
    presence["now_ms"] = json!(1);
    presence["dt_us"] = json!(0);
    presence["events"] = json!([
        {"type":"presence","seat":0,"online":true},
        {"type":"presence","seat":1,"online":true}
    ]);
    worker.send_json(&presence);
    assert_eq!(worker.read_json()["op"], "ok");
}

#[test]
fn successful_simulation_checkpoint_and_restore() {
    let wasm = rules_wasm();
    let now = now_unix_ms();
    let mut worker = Worker::spawn();
    let allocated = boot(
        &mut worker,
        &wasm,
        allocate_msg(now, &wasm, now + 30_000, now + 30_000, policy()),
    );
    assert_eq!(allocated["op"], "allocated");
    assert_eq!(allocated["generation"], 1);
    init_and_sit(&mut worker);

    let mut view = cmd("view", 3, room(), 1);
    view["seat"] = json!(0);
    worker.send_json(&view);
    let live = worker.read_json();
    assert_eq!(live["view"]["phase"], "live");
    let turn = live["view"]["turn"].as_u64().unwrap();

    let mut mv = cmd("advance", 4, room(), 1);
    mv["now_ms"] = json!(2);
    mv["dt_us"] = json!(0);
    mv["events"] = json!([{"type":"input","seat": turn, "payload":{"choice":0,"round":0}}]);
    worker.send_json(&mv);
    assert_eq!(worker.read_json()["op"], "ok");

    worker.send_json(&cmd("checkpoint", 5, room(), 1));
    let saved = worker.read_json();
    assert_eq!(saved["op"], "ok");
    let (kind, checkpoint) = worker.read_frame();
    assert_eq!(kind, KIND_CHECKPOINT);
    assert_eq!(checkpoint.len() as u64, saved["checkpoint_len"].as_u64().unwrap());

    let mut view_after = cmd("view", 6, room(), 1);
    view_after["seat"] = json!(0);
    worker.send_json(&view_after);
    let after_move = worker.read_json();
    assert_eq!(after_move["view"]["board"][0], 1);

    let mut mv2 = cmd("advance", 7, room(), 1);
    mv2["now_ms"] = json!(3);
    mv2["events"] = json!([{"type":"input","seat": 1 - turn, "payload":{"choice":1,"round":1}}]);
    worker.send_json(&mv2);
    assert_eq!(worker.read_json()["op"], "ok");

    let mut restore = cmd("restore", 8, room(), 1);
    restore["checkpoint_len"] = json!(checkpoint.len());
    worker.send_json(&restore);
    worker.send_frame(KIND_CHECKPOINT, &checkpoint);
    assert_eq!(worker.read_json()["op"], "ok");

    let mut view_restored = cmd("view", 9, room(), 1);
    view_restored["seat"] = json!(0);
    worker.send_json(&view_restored);
    let restored = worker.read_json();
    assert_eq!(restored["view"]["board"], after_move["view"]["board"]);

    let mut policy_restore = cmd("restore", 10, room(), 1);
    policy_restore["checkpoint_len"] = json!(checkpoint.len());
    policy_restore["policy"] = policy();
    worker.send_json(&policy_restore);
    let dropped = worker.read_json();
    assert_eq!(dropped["op"], "dropped");
    assert_eq!(dropped["reason"], "stale_envelope");
}

#[test]
fn cross_room_command_drops() {
    let wasm = rules_wasm();
    let now = now_unix_ms();
    let mut worker = Worker::spawn();
    let allocated = boot(
        &mut worker,
        &wasm,
        allocate_msg(now, &wasm, now + 30_000, now + 30_000, policy()),
    );
    assert_eq!(allocated["op"], "allocated");
    init_and_sit(&mut worker);
    let mut view = cmd("view", 3, other_room(), 1);
    view["seat"] = json!(0);
    worker.send_json(&view);
    let dropped = worker.read_json();
    assert_eq!(dropped["op"], "dropped");
    assert_eq!(dropped["reason"], "cross_room_subject");
}

#[test]
fn idle_lease_expiry_drops_without_commands() {
    let wasm = rules_wasm();
    let now = now_unix_ms();
    let mut worker = Worker::spawn();
    let allocated = boot(
        &mut worker,
        &wasm,
        allocate_msg(now, &wasm, now + IDLE_EXPIRY_MS, now + 30_000, policy()),
    );
    assert_eq!(allocated["op"], "allocated");
    let dropped = worker.read_json();
    assert_eq!(dropped["op"], "dropped");
    assert_eq!(dropped["reason"], "lease_expired");
    let status = worker.wait_exit(Duration::from_secs(2));
    assert!(!status.success());
}

#[test]
fn idle_consent_expiry_drops_without_commands() {
    let wasm = rules_wasm();
    let now = now_unix_ms();
    let mut worker = Worker::spawn();
    let allocated = boot(
        &mut worker,
        &wasm,
        allocate_msg(now, &wasm, now + 30_000, now + IDLE_EXPIRY_MS, policy()),
    );
    assert_eq!(allocated["op"], "allocated");
    let dropped = worker.read_json();
    assert_eq!(dropped["op"], "dropped");
    assert_eq!(dropped["reason"], "expired_grant");
}

#[test]
fn expired_consent_is_rejected_at_allocate() {
    let wasm = rules_wasm();
    let now = now_unix_ms();
    let mut worker = Worker::spawn();
    worker.send_json(&allocate_msg(now, &wasm, now + 30_000, now.saturating_sub(1).max(1), policy()));
    let dropped = worker.read_json();
    assert_eq!(dropped["op"], "dropped");
    assert_eq!(dropped["reason"], "expired_grant");
}

#[test]
fn revocation_drops_immediately() {
    let wasm = rules_wasm();
    let now = now_unix_ms();
    let mut worker = Worker::spawn();
    assert_eq!(
        boot(
            &mut worker,
            &wasm,
            allocate_msg(now, &wasm, now + 30_000, now + 30_000, policy()),
        )["op"],
        "allocated"
    );
    init_and_sit(&mut worker);
    worker.send_json(&cmd("revoke", 3, room(), 1));
    let dropped = worker.read_json();
    assert_eq!(dropped["op"], "dropped");
    assert_eq!(dropped["reason"], "consent_revoked");
}

#[test]
fn limits_digest_queue_and_oversize_drop() {
    let wasm = rules_wasm();
    let now = now_unix_ms();

    let mut digest = Worker::spawn();
    let mut bad = allocate_msg(now, &wasm, now + 30_000, now + 30_000, policy());
    bad["digest_hex"] = json!("00".repeat(32));
    digest.send_json(&bad);
    digest.send_frame(KIND_WASM, &wasm);
    let dropped = digest.read_json();
    assert_eq!(dropped["reason"], "malformed_envelope");

    let mut queue = Worker::spawn();
    let mut tight = policy();
    tight["max_queue"] = json!(0);
    queue.send_json(&allocate_msg(now, &wasm, now + 30_000, now + 30_000, tight));
    let dropped = queue.read_json();
    assert_eq!(dropped["reason"], "invalid_quota");

    let mut memory = Worker::spawn();
    let mut tiny = policy();
    tiny["max_memory_bytes"] = json!(16);
    memory.send_json(&allocate_msg(now, &wasm, now + 30_000, now + 30_000, tiny));
    let dropped = memory.read_json();
    assert_eq!(dropped["reason"], "quota_exceeded");

    let mut oversize = Worker::spawn();
    oversize.send_raw_len(64 * 1024 * 1024);
    let dropped = oversize.read_json();
    assert_eq!(dropped["op"], "dropped");

    let mut rooms = Worker::spawn();
    assert_eq!(
        boot(
            &mut rooms,
            &wasm,
            allocate_msg(now, &wasm, now + 30_000, now + 30_000, policy()),
        )["op"],
        "allocated"
    );
    rooms.send_json(&allocate_msg(now, &wasm, now + 30_000, now + 30_000, policy()));
    let dropped = rooms.read_json();
    assert_eq!(dropped["reason"], "room_limit");

    let mut missing = Worker::spawn();
    let mut no_consent = allocate_msg(now, &wasm, now + 30_000, now + 30_000, policy());
    no_consent["host"]["consent"] = Value::Null;
    missing.send_json(&no_consent);
    let dropped = missing.read_json();
    assert_eq!(dropped["reason"], "consent_required");
}

#[test]
fn closed_parent_exits() {
    let wasm = rules_wasm();
    let now = now_unix_ms();
    let mut worker = Worker::spawn();
    assert_eq!(
        boot(
            &mut worker,
            &wasm,
            allocate_msg(now, &wasm, now + 30_000, now + 30_000, policy()),
        )["op"],
        "allocated"
    );
    worker.close_stdin();
    let status = worker.wait_exit(Duration::from_secs(3));
    assert!(status.success());
}

#[test]
fn ratings_are_rejected() {
    let wasm = rules_wasm();
    let now = now_unix_ms();
    let mut worker = Worker::spawn();
    assert_eq!(
        boot(
            &mut worker,
            &wasm,
            allocate_msg(now, &wasm, now + 30_000, now + 30_000, policy()),
        )["op"],
        "allocated"
    );
    worker.send_json(&cmd("submit_result", 1, room(), 1));
    let dropped = worker.read_json();
    assert_eq!(dropped["reason"], "untrusted_result");
}

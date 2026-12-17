//! Optional ranked seat presence reporter for an operator-configured RTC endpoint.
use serde_json::json;
use std::{
    net::IpAddr,
    str::FromStr,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;
use uuid::Uuid;

const MAX_SAFE_SEQ: i64 = 9_007_199_254_740_991;
const MAX_SEATS: usize = 32;
const HEARTBEAT: Duration = Duration::from_secs(2);
const TIMEOUT: Duration = Duration::from_millis(800);
const MSGPACK: &str = "application/msgpack";

pub(super) struct Reporter {
    seats: watch::Sender<Vec<i32>>,
}

impl Reporter {
    pub(super) fn start(
        handle: &tokio::runtime::Handle,
        id: Uuid,
        lease: super::Lease,
    ) -> Option<Self> {
        let endpoint = std::env::var("RTC_ARENA_ENDPOINT").ok()?;
        let token = std::env::var("RTC_ARENA_TOKEN").ok()?;
        if token.len() < 32 {
            return None;
        }
        let url = endpoint_url(&endpoint)?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(TIMEOUT)
            .build()
            .ok()?;
        let (seats, rx) = watch::channel(Vec::new());
        handle.spawn(run(id, lease, client, url, token, rx));
        Some(Self { seats })
    }

    pub(super) fn update(&self, peers: &super::Peers) {
        let next: Vec<i32> = peers
            .iter()
            .enumerate()
            .filter(|(_, peer)| peer.as_ref().is_some_and(|p| !p.tx.is_closed()))
            .map(|(seat, _)| seat as i32)
            .take(MAX_SEATS)
            .collect();
        self.seats.send_if_modified(|current| {
            if *current == next {
                false
            } else {
                *current = next;
                true
            }
        });
    }
}

fn endpoint_url(raw: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(raw).ok()?;
    if !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let loopback = match url.host_str() {
        Some(host) => IpAddr::from_str(host.trim_matches(['[', ']']))
            .map(|ip| ip.is_loopback())
            .unwrap_or(false),
        None => false,
    };
    match url.scheme() {
        "https" => Some(url),
        "http" if loopback => Some(url),
        _ => None,
    }
}

fn next_seq(at: SystemTime, last: &mut i64) -> Option<i64> {
    let micros = at.duration_since(UNIX_EPOCH).ok()?.as_micros();
    if micros > MAX_SAFE_SEQ as u128 {
        return None;
    }
    let mut seq = micros as i64;
    if seq <= *last {
        seq = last.saturating_add(1);
    }
    if seq > MAX_SAFE_SEQ {
        return None;
    }
    *last = seq;
    Some(seq)
}

fn lease_until(deadline: Instant) -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    now.saturating_add(deadline.saturating_duration_since(Instant::now()).as_secs())
}

fn encode_snapshot(
    id: Uuid,
    seq: i64,
    seats: &[i32],
    heartbeat_at: u64,
    lease_until: u64,
) -> Option<Vec<u8>> {
    // matchId as text: rmp_serde would otherwise emit compact binary UUID.
    rmp_serde::to_vec_named(&json!({
        "matchId": id.to_string(),
        "seq": seq,
        "seats": seats,
        "heartbeatAt": heartbeat_at,
        "leaseUntil": lease_until,
    }))
    .ok()
}

async fn post(
    client: &reqwest::Client,
    url: &reqwest::Url,
    token: &str,
    id: Uuid,
    seq: i64,
    seats: &[i32],
    lease_until: u64,
) {
    let heartbeat_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let Some(body) = encode_snapshot(id, seq, seats, heartbeat_at, lease_until) else {
        return;
    };
    let _ = client
        .post(url.clone())
        .bearer_auth(token)
        .header(reqwest::header::CONTENT_TYPE, MSGPACK)
        .body(body)
        .send()
        .await;
}

async fn run(
    id: Uuid,
    lease: super::Lease,
    client: reqwest::Client,
    url: reqwest::Url,
    token: String,
    mut rx: watch::Receiver<Vec<i32>>,
) {
    let mut last_seq = 0i64;
    let mut last_owned = None;
    let mut last_lease_until = 0u64;
    loop {
        let Some(deadline) = lease.deadline() else {
            break;
        };
        let captured = SystemTime::now();
        last_lease_until = lease_until(deadline);
        let seats = rx.borrow().clone();
        // Never advertise occupied seats after ownership is gone.
        if lease.deadline().is_none() {
            break;
        }
        last_owned = Some(captured);
        let Some(seq) = next_seq(captured, &mut last_seq) else {
            break;
        };
        post(&client, &url, &token, id, seq, &seats, last_lease_until).await;
        tokio::select! {
            result = rx.changed() => {
                if result.is_err() {
                    break;
                }
            }
            _ = tokio::time::sleep(HEARTBEAT) => {}
            _ = lease.until_lost() => break,
        }
    }
    // Never let a late shutdown of an old worker supersede its replacement.
    let Some(at) = last_owned else { return };
    let shutdown = SystemTime::now();
    let stamp = if lease.is_valid() { shutdown } else { at };
    if let Some(seq) = next_seq(stamp, &mut last_seq) {
        post(&client, &url, &token, id, seq, &[], last_lease_until).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_wire_is_named_msgpack_text_uuid_numeric_times() {
        let id = Uuid::nil();
        let seq = 1_760_000_000_123_456i64;
        let heartbeat_at = 1_760_000_000u64;
        let lease_until = 1_760_000_010u64;
        let body = encode_snapshot(id, seq, &[0, 1], heartbeat_at, lease_until).unwrap();
        let v: serde_json::Value = rmp_serde::from_slice(&body).unwrap();
        assert_eq!(
            v,
            json!({
                "matchId": "00000000-0000-0000-0000-000000000000",
                "seq": seq,
                "seats": [0, 1],
                "heartbeatAt": heartbeat_at,
                "leaseUntil": lease_until,
            })
        );
        assert!(v["seq"].is_i64() || v["seq"].is_u64());
        assert!(v["heartbeatAt"].is_u64() || v["heartbeatAt"].is_i64());
        assert!(v["leaseUntil"].is_u64() || v["leaseUntil"].is_i64());
        assert!(v["matchId"].is_string());
        let text = id.to_string();
        assert!(body.windows(text.len()).any(|w| w == text.as_bytes()));
        // Binary UUID is msgpack bin8 length 16 (0xc4 0x10 …).
        assert!(!body.windows(2).any(|w| w == [0xc4, 0x10]));
    }
}

//! Scoped NATS event bus. Exact room subjects only, subscribe flush before
//! snapshot, bounded payloads, fail closed on disconnect and owner or
//! envelope mismatch.

use super::{
    EventBus, HostId, IssuerId, OwnerLease, RegionalError, RoomId, ScopeId, ScopedEnvelope,
    Subject, Subscription, now_unix_ms,
};
use async_nats::connection::State;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};

/// Matches the parent module payload bound. Empty and oversized events fail closed.
const MAX_EVENT_PAYLOAD: usize = 65_536;
/// JSON wrapper is larger than the inner payload. Reject unbounded frames.
const MAX_FRAME_BYTES: usize = MAX_EVENT_PAYLOAD.saturating_mul(4);

/// Owner-authored bus frame. Receivers reject issuer, scope, room or owner mismatch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct BusFrame {
    envelope: ScopedEnvelope,
    owner: HostId,
    room: RoomId,
    payload: Vec<u8>,
}

/// NATS-backed [`EventBus`] bound to one issuer and scope.
#[derive(Clone)]
pub struct NatsBus {
    client: async_nats::Client,
    issuer: IssuerId,
    scope: ScopeId,
}

impl NatsBus {
    pub async fn connect(
        url: &str,
        issuer: IssuerId,
        scope: ScopeId,
    ) -> Result<Self, RegionalError> {
        if !(url.starts_with("nats://") || url.starts_with("tls://")) {
            return Err(RegionalError::ConfigInvalid);
        }
        let client = async_nats::connect(url)
            .await
            .map_err(|_| RegionalError::BusUnavailable)?;
        let bus = Self {
            client,
            issuer,
            scope,
        };
        bus.require_connected()?;
        Ok(bus)
    }

    fn require_connected(&self) -> Result<(), RegionalError> {
        if self.client.connection_state() != State::Connected {
            return Err(RegionalError::BusUnavailable);
        }
        Ok(())
    }

    fn bind_subject(&self, subject: &Subject) -> Result<String, RegionalError> {
        let rendered = subject.render();
        if rendered.contains('*') || rendered.contains('>') {
            return Err(RegionalError::WildcardSubject);
        }
        let parsed = Subject::parse(&rendered)?;
        if parsed != *subject {
            return Err(RegionalError::MalformedSubject);
        }
        subject.bind_room(subject.room, &self.scope)?;
        Ok(rendered)
    }

    fn check_publish(
        &self,
        lease: &OwnerLease,
        envelope: &ScopedEnvelope,
        subject: &Subject,
        payload: &[u8],
    ) -> Result<String, RegionalError> {
        let now = now_unix_ms();
        lease.validate(now)?;
        envelope.validate(now)?;
        if payload.is_empty() || payload.len() > MAX_EVENT_PAYLOAD {
            return Err(RegionalError::MalformedEnvelope);
        }
        if envelope.issuer != self.issuer {
            return Err(RegionalError::WrongIssuer);
        }
        if envelope.scope != self.scope {
            return Err(RegionalError::WrongScope);
        }
        if lease.room != subject.room {
            return Err(RegionalError::WrongRoom);
        }
        if envelope.generation != lease.generation {
            return Err(RegionalError::GenerationFence);
        }
        subject.bind_room(lease.room, &self.scope)?;
        self.bind_subject(subject)
    }
}

struct NatsSubscription {
    client: async_nats::Client,
    inner: async_nats::Subscriber,
    issuer: IssuerId,
    scope: ScopeId,
    subject: Subject,
    rendered: String,
}

impl NatsSubscription {
    fn require_connected(&self) -> Result<(), RegionalError> {
        if self.client.connection_state() != State::Connected {
            return Err(RegionalError::BusUnavailable);
        }
        Ok(())
    }

    fn decode(&self, message: async_nats::Message) -> Result<Vec<u8>, RegionalError> {
        if message.subject.to_string() != self.rendered {
            return Err(RegionalError::CrossRoomSubject);
        }
        if message.payload.len() > MAX_FRAME_BYTES {
            return Err(RegionalError::MalformedEnvelope);
        }
        let frame: BusFrame = serde_json::from_slice(&message.payload)
            .map_err(|_| RegionalError::MalformedEnvelope)?;
        let now = now_unix_ms();
        frame.envelope.validate(now)?;
        if frame.payload.is_empty() || frame.payload.len() > MAX_EVENT_PAYLOAD {
            return Err(RegionalError::MalformedEnvelope);
        }
        if frame.envelope.issuer != self.issuer {
            return Err(RegionalError::WrongIssuer);
        }
        if frame.envelope.scope != self.scope || frame.envelope.scope != self.subject.scope {
            return Err(RegionalError::WrongScope);
        }
        if frame.room != self.subject.room {
            return Err(RegionalError::WrongRoom);
        }
        self.subject.bind_room(frame.room, &self.scope)?;
        Ok(frame.payload)
    }
}

#[async_trait]
impl EventBus for NatsBus {
    async fn subscribe(&self, subject: &Subject) -> Result<Box<dyn Subscription>, RegionalError> {
        self.require_connected()?;
        let rendered = self.bind_subject(subject)?;
        let inner = self
            .client
            .subscribe(rendered.clone())
            .await
            .map_err(|_| RegionalError::BusUnavailable)?;
        // Server must acknowledge the exact subscription before any snapshot read.
        self.client
            .flush()
            .await
            .map_err(|_| RegionalError::BusUnavailable)?;
        self.require_connected()?;
        Ok(Box::new(NatsSubscription {
            client: self.client.clone(),
            inner,
            issuer: self.issuer.clone(),
            scope: self.scope.clone(),
            subject: subject.clone(),
            rendered,
        }))
    }

    async fn publish(
        &self,
        lease: &OwnerLease,
        envelope: &ScopedEnvelope,
        subject: &Subject,
        payload: &[u8],
    ) -> Result<(), RegionalError> {
        self.require_connected()?;
        let rendered = self.check_publish(lease, envelope, subject, payload)?;
        let frame = BusFrame {
            envelope: envelope.clone(),
            owner: lease.owner,
            room: lease.room,
            payload: payload.to_vec(),
        };
        let bytes = serde_json::to_vec(&frame).map_err(|_| RegionalError::MalformedEnvelope)?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(RegionalError::MalformedEnvelope);
        }
        self.client
            .publish(rendered, Bytes::from(bytes))
            .await
            .map_err(|_| RegionalError::BusUnavailable)?;
        self.client
            .flush()
            .await
            .map_err(|_| RegionalError::BusUnavailable)?;
        self.require_connected()
    }
}

#[async_trait]
impl Subscription for NatsSubscription {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, RegionalError> {
        self.require_connected()?;
        match self.inner.next().await {
            Some(message) => {
                self.require_connected()?;
                self.decode(message).map(Some)
            }
            None => Err(RegionalError::BusUnavailable),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::regional::{RunId, SubjectChannel};
    use std::{net::TcpListener, process::Stdio, time::Duration};
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::process::{Child, Command};
    use uuid::Uuid;

    struct TempNats {
        _child: Option<Child>,
        _dir: tempfile::TempDir,
        url: String,
    }

    fn opt_in() -> Option<String> {
        match std::env::var("REDLINE_TEST_NATS") {
            Ok(value) if !value.is_empty() && value != "0" => Some(value),
            _ => None,
        }
    }

    fn free_loopback_port() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").expect("loopback bind");
        listener.local_addr().expect("loopback addr").port()
    }

    async fn wait_ready(stderr: tokio::process::ChildStderr) {
        let mut lines = BufReader::new(stderr).lines();
        let ready = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) if line.contains("Server is ready") => return true,
                    Ok(Some(_)) => {}
                    _ => return false,
                }
            }
        })
        .await;
        assert_eq!(ready, Ok(true), "local nats-server did not become ready");
    }

    async fn isolated_nats(opt: &str) -> TempNats {
        if opt.starts_with("nats://") || opt.starts_with("tls://") {
            return TempNats {
                _child: None,
                _dir: tempfile::tempdir().expect("temp dir"),
                url: opt.to_string(),
            };
        }
        let dir = tempfile::tempdir().expect("temp dir");
        let port = free_loopback_port();
        let mut child = Command::new("nats-server")
            .arg("-a")
            .arg("127.0.0.1")
            .arg("-p")
            .arg(port.to_string())
            .arg("-sd")
            .arg(dir.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn isolated nats-server");
        let stderr = child.stderr.take().expect("nats stderr");
        wait_ready(stderr).await;
        TempNats {
            _child: Some(child),
            _dir: dir,
            url: format!("nats://127.0.0.1:{port}"),
        }
    }

    fn ids() -> (IssuerId, ScopeId, RunId, RoomId, HostId) {
        let nonce = Uuid::new_v4();
        (
            IssuerId::parse("issuer-a").unwrap(),
            ScopeId::parse(format!("scope-{}", nonce.simple())).unwrap(),
            RunId::parse("run-a").unwrap(),
            RoomId::new(nonce),
            HostId::parse("550e8400-e29b-41d4-a716-446655440001").unwrap(),
        )
    }

    fn envelope(issuer: IssuerId, scope: ScopeId, run: RunId) -> ScopedEnvelope {
        ScopedEnvelope {
            issuer,
            scope,
            run,
            revision: 1,
            generation: 1,
            expiry_unix_ms: now_unix_ms().saturating_add(60_000),
        }
    }

    fn lease(room: RoomId, owner: HostId) -> OwnerLease {
        OwnerLease {
            room,
            owner,
            generation: 1,
            expires_unix_ms: now_unix_ms().saturating_add(30_000),
        }
    }

    #[tokio::test]
    async fn nats_publish_receive_and_forbidden_wrong_issuer() {
        let Some(opt) = opt_in() else {
            return;
        };
        let nats = isolated_nats(&opt).await;
        let (issuer, scope, run, room, owner) = ids();
        let bus = NatsBus::connect(&nats.url, issuer.clone(), scope.clone())
            .await
            .expect("connect");
        let subject = Subject::build(&scope, room, SubjectChannel::Events).unwrap();
        let mut subscription = bus.subscribe(&subject).await.expect("subscribe flush");
        let env = envelope(issuer.clone(), scope.clone(), run);
        let own_lease = lease(room, owner);
        bus.publish(&own_lease, &env, &subject, b"room-event")
            .await
            .expect("owner publish");
        let received = tokio::time::timeout(Duration::from_secs(2), subscription.next())
            .await
            .expect("event deadline")
            .expect("subscription open")
            .expect("payload");
        assert_eq!(received, b"room-event");

        let mut foreign = env.clone();
        foreign.issuer = IssuerId::parse("issuer-b").unwrap();
        assert_eq!(
            bus.publish(&own_lease, &foreign, &subject, b"nope").await,
            Err(RegionalError::WrongIssuer)
        );
    }
}

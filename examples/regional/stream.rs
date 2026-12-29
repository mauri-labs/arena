//! Operator-authorized room SSE. Subscribe before snapshot, keep a bounded
//! subscription, and fail closed on lease expiry, disconnect, revoke, or
//! authority change. One-shot deadlines replace polling.

use super::{ApiError, AppState, operator_ok};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{
        IntoResponse, Response,
        sse::{Event, Sse},
    },
};
use mauri_match_service::regional::{
    HostId, OwnerLease, RegionalError, RoomId, RoomPhase, RoomSnapshot, ScopedStore, Subject,
    SubjectChannel, Subscription, now_unix_ms, open_room,
};
use serde_json::json;
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::Instant;

const MAX_EVENT_PAYLOAD: usize = 65_536;

struct LiveRoom {
    snapshot: RoomSnapshot,
    lease: OwnerLease,
}

struct StreamSession {
    state: Arc<AppState>,
    room: RoomId,
    subscription: Box<dyn Subscription>,
    last: RoomSnapshot,
    lease: OwnerLease,
    deadline: Instant,
    gap_resnapshot_used: bool,
    pending: Option<Event>,
    finished: bool,
    _permit: OwnedSemaphorePermit,
}

pub async fn room_events(
    State(state): State<Arc<AppState>>,
    Path(room): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    operator_ok(&state, &headers)?;
    let room = RoomId::parse(&room)?;
    let permit = state
        .streams
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError(StatusCode::TOO_MANY_REQUESTS, "quota_exceeded"))?;
    let live = open_live_room(&state, room).await?;
    let session = StreamSession {
        deadline: deadline_for(&live.lease, &live.snapshot),
        last: live.snapshot.clone(),
        lease: live.lease,
        pending: Some(sse_event("snapshot", &live.snapshot)?),
        state,
        room,
        subscription: live.subscription,
        gap_resnapshot_used: false,
        finished: false,
        _permit: permit,
    };
    let stream = futures_util::stream::unfold(session, |mut session| async move {
        if session.finished {
            return None;
        }
        if let Some(event) = session.pending.take() {
            return Some((Ok::<_, Infallible>(event), session));
        }
        loop {
            let event = tokio::select! {
                biased;
                incoming = session.subscription.next() => incoming,
                _ = tokio::time::sleep_until(session.deadline) => {
                    match session.on_deadline().await {
                        Ok(Some(event)) => return Some((Ok(event), session)),
                        Ok(None) => continue,
                        Err(err) => {
                            session.finished = true;
                            return Some((Ok(stale_event(err)), session));
                        }
                    }
                }
            };
            match event {
                Ok(Some(payload)) => match session.on_payload(&payload).await {
                    Ok(Some(event)) => return Some((Ok(event), session)),
                    Ok(None) => continue,
                    Err(err) => {
                        session.finished = true;
                        return Some((Ok(stale_event(err)), session));
                    }
                },
                Ok(None) | Err(_) => {
                    session.finished = true;
                    return Some((Ok(stale_event(RegionalError::BusUnavailable)), session));
                }
            }
        }
    });
    let mut response = Sse::new(stream).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}

struct OpenedRoom {
    subscription: Box<dyn Subscription>,
    snapshot: RoomSnapshot,
    lease: OwnerLease,
}

async fn open_live_room(state: &AppState, room: RoomId) -> Result<OpenedRoom, ApiError> {
    let subject = Subject::build(&state.config.scope, room, SubjectChannel::Events)?;
    let (subscription, snapshot) = open_room(
        &state.bus,
        state.store.as_ref(),
        &subject,
        &state.config.scope,
        room,
    )
    .await?;
    let snapshot = snapshot.ok_or(RegionalError::WrongRoom)?;
    let live = authorize_snapshot(state, room, snapshot).await?;
    Ok(OpenedRoom {
        subscription,
        snapshot: live.snapshot,
        lease: live.lease,
    })
}

async fn authorize_snapshot(
    state: &AppState,
    room: RoomId,
    snapshot: RoomSnapshot,
) -> Result<LiveRoom, RegionalError> {
    let now = now_unix_ms();
    if snapshot.room != room {
        return Err(RegionalError::WrongRoom);
    }
    if snapshot.envelope.scope != state.config.scope {
        return Err(RegionalError::WrongScope);
    }
    if snapshot.envelope.issuer != state.config.issuer {
        return Err(RegionalError::WrongIssuer);
    }
    snapshot.validate(now)?;
    require_host_authority(state, snapshot.owner)?;
    let lease = state
        .store
        .load_lease(room)
        .await?
        .ok_or(RegionalError::LeaseExpired)?;
    lease.validate(now)?;
    if lease.room != room {
        return Err(RegionalError::WrongRoom);
    }
    if lease.owner != snapshot.owner {
        return Err(RegionalError::NotOwner);
    }
    if lease.generation != snapshot.envelope.generation {
        return Err(RegionalError::GenerationFence);
    }
    if snapshot.phase == RoomPhase::Frozen || snapshot.phase == RoomPhase::Closed {
        return Err(RegionalError::LeaseExpired);
    }
    Ok(LiveRoom { snapshot, lease })
}

fn require_host_authority(state: &AppState, host: HostId) -> Result<(), RegionalError> {
    let record = state.registry.operator_record(host)?;
    record.validate()?;
    if record.tier.requires_community_consent() {
        let consent = record
            .consent
            .as_ref()
            .ok_or(RegionalError::ConsentRequired)?;
        consent.require_active(host, &state.config.scope)?;
    }
    Ok(())
}

fn deadline_for(lease: &OwnerLease, snapshot: &RoomSnapshot) -> Instant {
    let now = now_unix_ms();
    let until = lease
        .expires_unix_ms
        .min(snapshot.envelope.expiry_unix_ms)
        .saturating_sub(now);
    Instant::now() + Duration::from_millis(until)
}

fn sse_event(name: &str, snapshot: &RoomSnapshot) -> Result<Event, ApiError> {
    let data = serde_json::to_string(snapshot).map_err(|_| RegionalError::MalformedEnvelope)?;
    if data.len() > MAX_EVENT_PAYLOAD {
        return Err(RegionalError::MalformedEnvelope.into());
    }
    Ok(Event::default()
        .event(name)
        .id(format!(
            "{}-{}",
            snapshot.envelope.generation, snapshot.envelope.revision
        ))
        .data(data))
}

fn stale_event(err: RegionalError) -> Event {
    Event::default()
        .event("stale")
        .data(json!({ "error": err.code() }).to_string())
}

impl StreamSession {
    async fn on_deadline(&mut self) -> Result<Option<Event>, RegionalError> {
        let now = now_unix_ms();
        if now < self.lease.expires_unix_ms && now < self.last.envelope.expiry_unix_ms {
            let live = self.reload_authority().await?;
            if live.snapshot.envelope.generation == self.last.envelope.generation
                && live.snapshot.envelope.revision == self.last.envelope.revision
            {
                self.lease = live.lease;
                self.deadline = deadline_for(&self.lease, &self.last);
                if Instant::now() < self.deadline {
                    return Ok(None);
                }
            } else if live.snapshot.envelope.succeeds(&self.last.envelope).is_ok() {
                self.apply_live(live)?;
                return sse_event("update", &self.last)
                    .map(Some)
                    .map_err(|_| RegionalError::MalformedEnvelope);
            }
        }
        Err(RegionalError::LeaseExpired)
    }

    async fn on_payload(&mut self, payload: &[u8]) -> Result<Option<Event>, RegionalError> {
        if payload.is_empty() || payload.len() > MAX_EVENT_PAYLOAD {
            return Err(RegionalError::MalformedEnvelope);
        }
        let incoming: RoomSnapshot =
            serde_json::from_slice(payload).map_err(|_| RegionalError::MalformedEnvelope)?;
        self.validate_incoming(&incoming)?;
        if incoming.envelope.generation == self.last.envelope.generation
            && incoming.envelope.revision == self.last.envelope.revision
        {
            return Ok(None);
        }
        if incoming.envelope.generation == self.last.envelope.generation
            && incoming.envelope.revision < self.last.envelope.revision
        {
            return Ok(None);
        }
        if incoming.envelope.generation < self.last.envelope.generation {
            return Err(RegionalError::GenerationFence);
        }
        let gap = is_gap(&self.last, &incoming);
        if gap {
            if self.gap_resnapshot_used {
                return Err(RegionalError::StaleEnvelope);
            }
            self.gap_resnapshot_used = true;
            let live = self.reload_authority().await?;
            if live.snapshot.envelope.generation == self.last.envelope.generation
                && live.snapshot.envelope.revision == self.last.envelope.revision
            {
                return Err(RegionalError::StaleEnvelope);
            }
            if live.snapshot.envelope.succeeds(&self.last.envelope).is_err()
                && live.snapshot != self.last
            {
                return Err(RegionalError::StaleEnvelope);
            }
            self.apply_live(live)?;
            if incoming.envelope.succeeds(&self.last.envelope).is_ok() && !is_gap(&self.last, &incoming)
            {
                let live = authorize_snapshot(&self.state, self.room, incoming).await?;
                self.apply_live(live)?;
            } else if incoming.envelope.generation != self.last.envelope.generation
                || incoming.envelope.revision != self.last.envelope.revision
            {
                if incoming.envelope.generation > self.last.envelope.generation
                    || incoming.envelope.revision > self.last.envelope.revision
                {
                    return Err(RegionalError::StaleEnvelope);
                }
            }
            self.gap_resnapshot_used = false;
            return sse_event("update", &self.last)
                .map(Some)
                .map_err(|_| RegionalError::MalformedEnvelope);
        }
        incoming.envelope.succeeds(&self.last.envelope)?;
        let live = authorize_snapshot(&self.state, self.room, incoming).await?;
        self.apply_live(live)?;
        self.gap_resnapshot_used = false;
        sse_event("update", &self.last)
            .map(Some)
            .map_err(|_| RegionalError::MalformedEnvelope)
    }

    fn validate_incoming(&self, incoming: &RoomSnapshot) -> Result<(), RegionalError> {
        if incoming.room != self.room {
            return Err(RegionalError::WrongRoom);
        }
        if incoming.envelope.scope != self.state.config.scope {
            return Err(RegionalError::WrongScope);
        }
        if incoming.envelope.issuer != self.state.config.issuer {
            return Err(RegionalError::WrongIssuer);
        }
        incoming.envelope.validate(now_unix_ms())?;
        Ok(())
    }

    async fn reload_authority(&mut self) -> Result<LiveRoom, RegionalError> {
        let snapshot = self
            .state
            .store
            .load_room(&self.state.config.scope, self.room)
            .await?
            .ok_or(RegionalError::WrongRoom)?;
        authorize_snapshot(&self.state, self.room, snapshot).await
    }

    fn apply_live(&mut self, live: LiveRoom) -> Result<(), RegionalError> {
        if live.lease.generation != self.lease.generation || live.lease.owner != self.lease.owner {
            if live.lease.generation < self.lease.generation {
                return Err(RegionalError::GenerationFence);
            }
        }
        self.last = live.snapshot;
        self.lease = live.lease;
        self.deadline = deadline_for(&self.lease, &self.last);
        Ok(())
    }
}

fn is_gap(previous: &RoomSnapshot, incoming: &RoomSnapshot) -> bool {
    if incoming.envelope.generation > previous.envelope.generation.saturating_add(1) {
        return true;
    }
    incoming.envelope.generation == previous.envelope.generation
        && incoming.envelope.revision > previous.envelope.revision.saturating_add(1)
}

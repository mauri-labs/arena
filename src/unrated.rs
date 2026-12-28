//! Event-driven random matchmaking for volatile unrated rooms.
//! HTTP lobby requests wait on a one-shot admission, then close.
use crate::{distributed, grid};
use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{
        IntoResponse, Response,
        sse::{Event, Sse},
    },
    routing::post,
};
use serde_json::json;
use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Semaphore, oneshot};
use tokio::time::Instant;
use uuid::Uuid;

const MIN_SEATS: usize = 2;
const MAX_SEATS: usize = 8;
const WAIT: Duration = Duration::from_secs(90);
const MAX_WAITERS: usize = 256;

struct Waiter {
    id: Uuid,
    tx: oneshot::Sender<(Uuid, Uuid)>,
}

struct Leave {
    lobby: Lobby,
    count: usize,
    id: Uuid,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for Leave {
    fn drop(&mut self) {
        self.lobby.cancel(self.count, self.id);
    }
}

#[derive(Clone)]
struct Lobby {
    origin: HeaderValue,
    release: String,
    duel: distributed::Hub,
    grid: grid::Hub,
    queues: Arc<Mutex<HashMap<usize, VecDeque<Waiter>>>>,
    seats: Arc<Semaphore>,
}

impl Lobby {
    fn allowed(&self, headers: &HeaderMap) -> bool {
        headers.get("origin") == Some(&self.origin)
    }
    fn cancel(&self, count: usize, id: Uuid) {
        if let Some(queue) = self.queues.lock().unwrap().get_mut(&count) {
            queue.retain(|waiter| waiter.id != id);
        }
    }
    fn allocate(&self, count: usize) -> Result<(Uuid, Vec<Uuid>), StatusCode> {
        if count == 2 {
            let (id, tickets) = self.duel.allocate()?;
            Ok((id, Vec::from(tickets)))
        } else {
            self.grid.allocate(count)
        }
    }
    fn join(&self, count: usize) -> Result<(oneshot::Receiver<(Uuid, Uuid)>, Leave), StatusCode> {
        let permit = self
            .seats
            .clone()
            .try_acquire_owned()
            .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
        let id = Uuid::new_v4();
        let (tx, rx) = oneshot::channel();
        let leave = Leave {
            lobby: self.clone(),
            count,
            id,
            _permit: permit,
        };
        let mut queues = self.queues.lock().unwrap();
        let queue = queues.entry(count).or_default();
        queue.retain(|waiter| !waiter.tx.is_closed());
        if queue.len() + 1 < count {
            queue.push_back(Waiter { id, tx });
            return Ok((rx, leave));
        }
        let mut matched: Vec<Waiter> = queue.drain(..count - 1).collect();
        matched.retain(|waiter| !waiter.tx.is_closed());
        if matched.len() + 1 < count {
            queue.extend(matched);
            queue.push_back(Waiter { id, tx });
            return Ok((rx, leave));
        }
        let (room, tickets) = match self.allocate(count) {
            Ok(allocated) if allocated.1.len() == count => allocated,
            Ok(_) => {
                queue.extend(matched);
                return Err(StatusCode::INTERNAL_SERVER_ERROR);
            }
            Err(status) => {
                queue.extend(matched);
                return Err(status);
            }
        };
        matched.push(Waiter { id, tx });
        shuffle(&mut matched);
        for (waiter, ticket) in matched.into_iter().zip(tickets) {
            let _ = waiter.tx.send((room, ticket));
        }
        Ok((rx, leave))
    }
}

fn shuffle<T>(items: &mut [T]) {
    for i in (1..items.len()).rev() {
        let j = (Uuid::new_v4().as_u128() as usize) % (i + 1);
        items.swap(i, j);
    }
}

async fn join(
    State(lobby): State<Lobby>,
    headers: HeaderMap,
    Path((release, count)): Path<(String, usize)>,
) -> Result<Response, StatusCode> {
    if !lobby.allowed(&headers) || release != lobby.release {
        return Err(StatusCode::FORBIDDEN);
    }
    if !(MIN_SEATS..=MAX_SEATS).contains(&count) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let (rx, leave) = lobby.join(count)?;
    let origin = lobby.origin.clone();
    let deadline = Instant::now() + WAIT;
    let stream = futures_util::stream::unfold(Some((rx, leave, deadline)), |state| async move {
        let (mut rx, leave, deadline) = state?;
        let admission = tokio::select! {
            biased;
            result = &mut rx => result.ok(),
            _ = tokio::time::sleep_until(deadline) => None,
        };
        drop(leave);
        let event = admission.map(|(room, ticket)| {
            Ok::<_, Infallible>(
                Event::default().data(json!({"room": room, "ticket": ticket}).to_string()),
            )
        })?;
        Some((event, None))
    });
    let mut response = Sse::new(stream).into_response();
    let headers = response.headers_mut();
    headers.insert(axum::http::header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    headers.insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}

pub(crate) fn router(
    origin: &str,
    release: &str,
    duel: distributed::Hub,
    grid: grid::Hub,
) -> anyhow::Result<Router> {
    Ok(Router::new()
        .route("/unrated/{release}/{count}", post(join))
        .with_state(Lobby {
            origin: origin.parse()?,
            release: release.into(),
            duel,
            grid,
            queues: Default::default(),
            seats: Arc::new(Semaphore::new(MAX_WAITERS)),
        }))
}

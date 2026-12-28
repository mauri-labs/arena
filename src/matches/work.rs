//! Notifications are wakeups inside this service, never proof of ownership.
//! PostgreSQL delivers them only after commit. An interrupted subscription
//! fences existing writers and each new subscription precedes a fresh snapshot.
use super::{Inner, MAX_WORKERS, Service, control};
use serde_json::Value;
use sqlx::{
    PgPool,
    postgres::{PgListener, PgPoolOptions},
};
use std::{
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{Notify, watch},
    task::JoinSet,
};
use uuid::Uuid;

pub(super) struct Signals {
    pub(super) connected: watch::Sender<bool>,
    pub(super) slot: Arc<Notify>,
    recovery: Arc<Notify>,
    results: [Arc<Notify>; 2],
    broken: Arc<Notify>,
    tasks: Mutex<JoinSet<()>>,
}

impl Default for Signals {
    fn default() -> Self {
        Self {
            connected: watch::channel(true).0,
            slot: Default::default(),
            recovery: Default::default(),
            results: Default::default(),
            broken: Default::default(),
            tasks: Mutex::new(JoinSet::new()),
        }
    }
}

pub(super) async fn subscribe(pool: &PgPool) -> sqlx::Result<PgListener> {
    // Keep LISTEN out of the request pool, including single-slot configurations.
    let options = (*pool.connect_options())
        .clone()
        .application_name("arena-work-v1");
    let private = PgPoolOptions::new()
        .max_connections(1)
        .idle_timeout(None)
        .max_lifetime(None)
        .connect_lazy_with(options);
    let mut listener = PgListener::connect_with(&private).await?;
    listener.eager_reconnect(false);
    listener.listen("arena_work_v1").await?;
    Ok(listener)
}

pub(super) fn start(inner: &Arc<Inner>, listener: PgListener) {
    let mut tasks = inner.work.tasks.lock().expect("starting work listeners");
    let weak = Arc::downgrade(inner);
    tasks.spawn(listen(weak.clone(), listener, inner.work.broken.clone()));
    tasks.spawn(recover(
        weak.clone(),
        inner.work.recovery.clone(),
        inner.work.slot.clone(),
    ));
    for (ranked, notify) in inner.work.results.iter().enumerate() {
        if ranked == 0 || inner.ranked_sink.is_some() {
            tasks.spawn(deliver(weak.clone(), ranked != 0, notify.clone()));
        }
    }
}

async fn listen(weak: Weak<Inner>, mut listener: PgListener, broken: Arc<Notify>) {
    loop {
        let message = tokio::select! {
            _ = broken.notified() => None,
            result = listener.try_recv() => result.ok().flatten(),
        };
        let Some(inner) = weak.upgrade() else { return };
        if let Some(event) = message {
            match event.payload() {
                "owned" => inner.work.recovery.notify_one(),
                "club" => inner.work.results[0].notify_one(),
                "ranked" => inner.work.results[1].notify_one(),
                other => {
                    if let Some(id) = other
                        .strip_prefix("leave:")
                        .and_then(|s| Uuid::parse_str(s).ok())
                    {
                        if let Some(worker) = inner.workers.lock().await.get(&id) {
                            worker.leaves.notify_one();
                        } else {
                            // Reserved match, including a producer killed just after commit.
                            inner.work.recovery.notify_one();
                        }
                    }
                }
            }
            continue;
        }
        inner.work.connected.send_replace(false);
        let pool = inner.pool.clone();
        drop(inner);
        drop(listener);
        tracing::warn!("Arena work connection lost, fencing current writers");
        let mut retry = Duration::from_millis(100);
        listener = loop {
            match subscribe(&pool).await {
                Ok(next) => break next,
                Err(_) => {
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(Duration::from_secs(10));
                }
            }
        };
        let Some(inner) = weak.upgrade() else { return };
        inner.work.connected.send_replace(true);
        inner.work.recovery.notify_one();
        for result in &inner.work.results {
            result.notify_one();
        }
    }
}

async fn wait(wake: &Notify, ms: Option<i64>) {
    if let Some(ms) = ms {
        tokio::select! {
            _ = wake.notified() => {},
            _ = tokio::time::sleep(Duration::from_millis(ms.max(0) as u64)) => {},
        }
    } else {
        wake.notified().await;
    }
}

async fn recover(weak: Weak<Inner>, wake: Arc<Notify>, slot: Arc<Notify>) {
    while let Some(inner) = weak.upgrade() {
        if !*inner.work.connected.borrow() {
            drop(inner);
            wake.notified().await;
            continue;
        }
        let snapshot: sqlx::Result<(Vec<Uuid>,Option<i64>)> = sqlx::query_as(
            "SELECT ARRAY(SELECT mauri_match.recoverable_matches($1)), mauri_match.next_recovery_ms()"
        ).bind(MAX_WORKERS as i32).fetch_one(&inner.pool).await;
        match snapshot {
            Err(_) => {
                inner.work.broken.notify_one();
                drop(inner);
                wake.notified().await;
            }
            Ok((ids, next)) if ids.is_empty() => {
                drop(inner);
                wait(&wake, next).await;
            }
            Ok((ids, _)) => {
                // Do not spin on a still-due row while async acquisition is
                // pending. Commit wakes us via 'owned', failure via slot release.
                let service = Service(inner);
                for id in ids {
                    if service.worker(id).await.is_err() {
                        break;
                    }
                }
                drop(service);
                tokio::select! {
                    _ = slot.notified() => {},
                    _ = wake.notified() => {},
                }
            }
        }
    }
}

async fn deliver(weak: Weak<Inner>, ranked: bool, wake: Arc<Notify>) {
    let table = if ranked {
        "mauri_match.platform_result_outbox"
    } else {
        "mauri_match.match_result_outbox"
    };
    let ack =
        format!("UPDATE {table} SET delivered_at=now() WHERE match_id=$1 AND delivered_at IS NULL");
    while let Some(inner) = weak.upgrade() {
        if !*inner.work.connected.borrow() {
            drop(inner);
            wake.notified().await;
            continue;
        }
        match sqlx::query_as::<_, (Option<Uuid>, Option<Value>, Option<i64>)>(
            "SELECT job, body, retry_ms FROM mauri_match.claim_result($1)",
        )
        .bind(ranked)
        .fetch_one(&inner.pool)
        .await
        {
            Ok((Some(id), Some(payload), _)) => {
                let (base, key, path) = if ranked {
                    let Some((url, key)) = &inner.ranked_sink else {
                        return;
                    };
                    (url, key, "result")
                } else {
                    (&inner.club_url, &inner.ticket_key, "finish")
                };
                let Ok(body) = control::encode(&payload) else {
                    continue;
                };
                let response = inner
                    .http
                    .post(format!("{base}/internal/matches/{id}/{path}"))
                    .bearer_auth(key)
                    .header(axum::http::header::CONTENT_TYPE, control::MSGPACK)
                    .header(axum::http::header::ACCEPT, control::MSGPACK)
                    .body(body)
                    .send()
                    .await;
                if response.is_ok_and(|r| r.status().is_success()) {
                    let _ = sqlx::query(&ack).bind(id).execute(&inner.pool).await;
                }
            }
            Ok((None, None, deadline)) => {
                drop(inner);
                wait(&wake, deadline).await;
            }
            _ => {
                inner.work.broken.notify_one();
                drop(inner);
                wake.notified().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn idle_worker_needs_a_signal_and_coalesces_writes_during_snapshot() {
        let wake = Notify::new();
        wake.notify_one();
        wake.notify_one();
        wait(&wake, None).await;
        assert!(futures_util::poll!(Box::pin(wait(&wake, None))).is_pending());
        wait(&wake, Some(0)).await;
    }
}

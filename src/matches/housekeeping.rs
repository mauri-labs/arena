use super::LEASE_SECS;
use anyhow::{Result, ensure};
use sqlx::PgPool;
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Semaphore, watch},
    task::JoinHandle,
    time::sleep_until,
};
use uuid::Uuid;

const LEASE: Duration = Duration::from_secs(LEASE_SECS as u64);
const RENEW_EVERY: Duration = Duration::from_secs(2);
const POLL_EVERY: Duration = Duration::from_millis(400);

struct Progress {
    deadline: Option<Instant>,
    leaves: u32,
}

impl Progress {
    fn expire_at(&mut self, now: Instant) {
        if self.deadline.is_some_and(|end| now >= end) {
            self.deadline = None;
        }
    }

    fn renewed(&mut self, sent: Instant, received: Instant) {
        self.expire_at(received);
        if let Some(end) = &mut self.deadline {
            // The database could have granted the lease as early as the request was sent.
            *end = (*end).max(sent + LEASE);
        }
    }
}

struct Shared {
    progress: Mutex<Progress>,
    changed: watch::Sender<()>,
}

/// A writer can check this token just before sending a live view, even after it
/// has spent time in a socket queue. Dropping the match owner revokes every copy.
#[derive(Clone)]
pub(super) struct Lease(Arc<Shared>);

impl Lease {
    fn new(acquired: Instant) -> (Self, watch::Receiver<()>) {
        let (changed, rx) = watch::channel(());
        let shared = Shared {
            progress: Mutex::new(Progress {
                deadline: Some(acquired + LEASE),
                leaves: 0,
            }),
            changed,
        };
        (Self(Arc::new(shared)), rx)
    }

    fn update<T>(&self, f: impl FnOnce(&mut Progress, Instant) -> T) -> T {
        let mut state = self.0.progress.lock().expect("lease state");
        let before = (state.deadline.is_some(), state.leaves);
        let now = Instant::now();
        state.expire_at(now);
        let result = f(&mut state, now);
        if before != (state.deadline.is_some(), state.leaves) {
            self.0.changed.send_replace(());
        }
        result
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.update(|s, _| s.deadline)
    }

    pub(super) fn is_valid(&self) -> bool {
        self.deadline().is_some()
    }

    pub(super) async fn until_lost(&self) {
        let mut independent = self.0.changed.subscribe();
        while self.wait_change(&mut independent).await.is_ok() {}
    }

    fn revoke(&self) {
        self.update(|s, _| s.deadline = None);
    }

    fn add_leaves(&self, bits: u32) {
        self.update(|s, _| {
            if s.deadline.is_some() {
                s.leaves |= bits;
            }
        });
    }

    async fn wait_change(&self, rx: &mut watch::Receiver<()>) -> Result<()> {
        while let Some(deadline) = self.deadline() {
            tokio::select! {
                _ = sleep_until(deadline.into()) => {} // A successful renewal may have extended this deadline.
                result = rx.changed() => {
                    ensure!(result.is_ok() && self.is_valid(), "match ownership lost");
                    return Ok(());
                }
            }
        }
        anyhow::bail!("match ownership lost")
    }
}

pub(super) struct Housekeeping {
    lease: Lease,
    changes: watch::Receiver<()>,
    tasks: [JoinHandle<()>; 2],
}

impl Housekeeping {
    pub(super) fn start(
        pool: PgPool,
        id: Uuid,
        owner: Uuid,
        seats: usize,
        acquired_at: Instant,
        leave_slots: Arc<Semaphore>,
    ) -> Self {
        let (lease, changes) = Lease::new(acquired_at);
        let tasks = [
            tokio::spawn(renew(pool.clone(), id, owner, lease.clone(), acquired_at)),
            tokio::spawn(poll_leaves(
                pool,
                id,
                owner,
                seats.min(32) as i32,
                lease.clone(),
                leave_slots,
            )),
        ];
        Self {
            lease,
            changes,
            tasks,
        }
    }

    pub(super) fn lease(&self) -> Lease {
        self.lease.clone()
    }

    pub(super) fn ensure_owned(&self) -> Result<()> {
        ensure!(self.lease.is_valid(), "match ownership lost");
        Ok(())
    }

    pub(super) fn leaves(&self) -> u32 {
        self.lease.update(|s, _| s.leaves)
    }

    pub(super) async fn changed(&mut self) -> Result<()> {
        self.lease.wait_change(&mut self.changes).await
    }

    pub(super) async fn until_lost(&self) {
        self.lease.until_lost().await;
    }
}

impl Drop for Housekeeping {
    fn drop(&mut self) {
        self.lease.revoke();
        for task in &self.tasks {
            task.abort();
        }
    }
}

pub(super) fn transient(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::PoolTimedOut => true,
        sqlx::Error::Database(db) => db.code().is_some_and(|code| {
            matches!(code.get(..2), Some("08" | "40" | "53" | "55" | "57" | "58"))
        }),
        _ => false,
    }
}

// Check the current row after obtaining its lock. A session that held a row
// lock without updating it can otherwise delay an UPDATE past its lease.
macro_rules! fenced_update {
    ($update:literal) => {
        concat!(
            $update,
            " WHERE id=(
            WITH locked AS MATERIALIZED (
                SELECT id,lease_until FROM dg_match.match_sessions
                WHERE id=$1 AND owner=$2 AND phase='running' FOR UPDATE
            )
            SELECT id FROM locked WHERE lease_until>clock_timestamp()
        ) AND owner=$2 AND phase='running' AND lease_until>clock_timestamp()"
        )
    };
}
pub(super) use fenced_update;

async fn renew(pool: PgPool, id: Uuid, owner: Uuid, lease: Lease, acquired: Instant) {
    let mut next = acquired + RENEW_EVERY;
    while let Some(deadline) = lease.deadline() {
        sleep_until(next.min(deadline).into()).await;
        let sent = Instant::now();
        if !lease.is_valid() {
            break;
        }
        let request = sqlx::query(fenced_update!(
            "UPDATE dg_match.match_sessions SET lease_until=clock_timestamp()+make_interval(secs=>$3)"
        ))
        .bind(id).bind(owner).bind(LEASE_SECS as f64).execute(&pool);
        match tokio::time::timeout_at(deadline.into(), request).await {
            Ok(Ok(result)) if result.rows_affected() == 1 => {
                lease.update(|s, received| s.renewed(sent, received));
                next = sent + RENEW_EVERY;
            }
            Ok(Err(err)) if transient(&err) => next = Instant::now() + POLL_EVERY,
            _ => {
                lease.revoke();
                break;
            }
        }
    }
}

async fn poll_leaves(
    pool: PgPool,
    id: Uuid,
    owner: Uuid,
    seats: i32,
    lease: Lease,
    leave_slots: Arc<Semaphore>,
) {
    while let Some(deadline) = lease.deadline() {
        let sent = Instant::now();
        // Reserve a bounded share of the pool for polls. A row/table lock shared
        // by many matches must leave connections available to renew and commit.
        let read = async {
            let _permit = leave_slots.acquire().await.ok()?;
            Some(sqlx::query_scalar::<_, i32>(
                "SELECT seat FROM dg_match.match_leaves WHERE match_id=$1 AND seat>=0 AND seat<$3
                 AND EXISTS(SELECT 1 FROM dg_match.match_sessions
                            WHERE id=$1 AND owner=$2 AND phase='running' AND lease_until>clock_timestamp())"
            ).bind(id).bind(owner).bind(seats).fetch_all(&pool).await)
        };
        let rows = tokio::select! {
            biased;
            _=lease.until_lost()=>break,
            rows=tokio::time::timeout_at(deadline.into(),read)=>rows,
        };
        match rows {
            Ok(Some(Ok(seats))) => lease.add_leaves(
                seats
                    .into_iter()
                    .fold(0, |bits, seat| bits | (1u32 << seat)),
            ),
            Ok(None) => break, // The service has closed its admission semaphore.
            Ok(Some(Err(err))) if !transient(&err) => {
                lease.revoke();
                break;
            }
            // A renewal can extend this read's original timeout while it is waiting.
            _ => {}
        }
        sleep_until((sent + POLL_EVERY).into()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        task::{Context, Waker},
    };

    #[tokio::test]
    async fn waiting_for_a_poll_slot_never_checks_out_a_connection_after_revocation() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/fixture")
            .unwrap();
        let slots = Arc::new(Semaphore::new(0));
        let (lease, _) = Lease::new(Instant::now());
        let poll = poll_leaves(
            pool.clone(),
            Uuid::nil(),
            Uuid::nil(),
            2,
            lease.clone(),
            slots.clone(),
        );
        tokio::pin!(poll);
        let mut ctx = Context::from_waker(Waker::noop());
        assert!(poll.as_mut().poll(&mut ctx).is_pending());
        assert_eq!(pool.size(), 0);
        lease.revoke();
        assert!(poll.as_mut().poll(&mut ctx).is_ready());
        slots.add_permits(1);
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(pool.size(), 0);
    }

    #[test]
    fn a_delayed_confirmation_cannot_revive_an_expired_lease() {
        let acquired = Instant::now();
        let mut s = Progress {
            deadline: Some(acquired + LEASE),
            leaves: 0,
        };
        let sent = acquired + RENEW_EVERY;
        s.renewed(sent, acquired + LEASE - Duration::from_nanos(1));
        assert_eq!(s.deadline, Some(sent + LEASE));
        s.renewed(sent + RENEW_EVERY, sent + LEASE);
        assert_eq!(s.deadline, None);
        s.renewed(sent + LEASE, sent + LEASE + Duration::from_secs(1));
        assert_eq!(s.deadline, None);
    }

    #[tokio::test]
    async fn leaves_coalesce_renewals_are_quiet_and_drop_revokes_writer() {
        let now = Instant::now();
        let (lease, changes) = Lease::new(now);
        let mut worker = Housekeeping {
            lease: lease.clone(),
            changes,
            tasks: [
                tokio::spawn(std::future::pending()),
                tokio::spawn(std::future::pending()),
            ],
        };
        let writer = worker.lease();
        lease.update(|s, t| s.renewed(now, t));
        assert!(!worker.changes.has_changed().unwrap());
        lease.add_leaves(1 << 31);
        lease.add_leaves(1);
        worker.changed().await.unwrap();
        assert_eq!(worker.leaves(), (1 << 31) | 1);
        lease.add_leaves(1);
        assert!(!worker.changes.has_changed().unwrap());
        let independent = worker.until_lost();
        tokio::pin!(independent);
        assert!(
            independent
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        lease.add_leaves(2);
        assert!(
            independent
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(worker.changes.has_changed().unwrap());
        lease.revoke();
        independent.await;
        assert!(!writer.is_valid());
        let (other, _rx) = Lease::new(now);
        let holder = Housekeeping {
            lease: other.clone(),
            changes: other.0.changed.subscribe(),
            tasks: [
                tokio::spawn(std::future::pending()),
                tokio::spawn(std::future::pending()),
            ],
        };
        drop(holder);
        assert!(!other.is_valid());
    }
}

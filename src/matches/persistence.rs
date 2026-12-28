//! Durable operations run off the match loop. Their completion is the point at
//! which the actor may acknowledge the corresponding input or publish a result.
use super::{
    MatchRow,
    housekeeping::{Lease, fenced_update, transient},
};
use anyhow::{Result, anyhow, ensure};
use serde_json::{Value, json};
use sqlx::{PgPool, Postgres, Transaction};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinHandle;
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct MatchWrites {
    pool: PgPool,
    id: Uuid,
    owner: Uuid,
    lease: Lease,
    busy: Arc<AtomicBool>,
}

struct InFlight(Arc<AtomicBool>);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct Position {
    tick: i64,
    clock: i64,
    acknowledged: Vec<i64>,
}

enum Operation {
    Checkpoint {
        position: Position,
        bytes: Vec<u8>,
    },
    Finish {
        position: Position,
        message: Value,
        views: Value,
        ranked: bool,
    },
}

impl MatchWrites {
    pub(super) fn new(pool: PgPool, id: Uuid, owner: Uuid, lease: Lease) -> Self {
        Self {
            pool,
            id,
            owner,
            lease,
            busy: Arc::new(AtomicBool::new(false)),
        }
    }

    fn reserve(&self) -> Result<InFlight> {
        self.busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| anyhow!("durable match write already in flight"))?;
        Ok(InFlight(self.busy.clone()))
    }

    pub(super) fn checkpoint(
        &self,
        tick: i64,
        clock: i64,
        acknowledged: Vec<i64>,
        bytes: Vec<u8>,
    ) -> JoinHandle<Result<()>> {
        let guard = self.reserve();
        let writer = self.clone();
        tokio::spawn(async move {
            let _in_flight = guard?;
            let op = Operation::Checkpoint {
                position: Position {
                    tick,
                    clock,
                    acknowledged,
                },
                bytes,
            };
            writer.commit(&op).await
        })
    }

    pub(super) fn finish(
        &self,
        r: &MatchRow,
        status: &str,
        reason: &str,
        result: Option<&Value>,
        views: &[Value],
    ) -> JoinHandle<Result<Value>> {
        let guard = self.reserve();
        let writer = self.clone();
        let position = Position {
            tick: r.tick,
            clock: r.clock_us,
            acknowledged: r.acknowledged.clone(),
        };
        let message = terminal_message(r.id, &r.game_id, &r.release_id, status, reason, result);
        let views = Value::Array(views.to_vec());
        let ranked = r.ranked;
        tokio::spawn(async move {
            let _in_flight = guard?;
            let op = Operation::Finish {
                position,
                message,
                views,
                ranked,
            };
            writer.commit(&op).await?;
            let Operation::Finish { message, .. } = op else {
                unreachable!()
            };
            Ok(message)
        })
    }

    async fn commit(&self, op: &Operation) -> Result<()> {
        loop {
            self.ensure_owned()?;
            // A slow lock, pool checkout or outbox insert can be canceled up to
            // the decision to commit. Dropping the transaction schedules rollback.
            let prepared = tokio::select! {
                biased;
                _=self.lease.until_lost()=>return Err(anyhow!("match ownership lost before commit")),
                tx=self.prepare(op)=>tx,
            };
            let error = match prepared {
                Ok(tx) => {
                    self.ensure_owned()?;
                    match tx.commit().await {
                        Ok(()) => return Ok(()),
                        Err(e) => {
                            // COMMIT may have reached PostgreSQL before an acknowledgement
                            // was lost. Only the exact transaction's durable terminal counts.
                            if self.confirm_terminal(op).await {
                                return Ok(());
                            }
                            anyhow::Error::from(e)
                        }
                    }
                }
                Err(e) => e,
            };
            if !error.downcast_ref::<sqlx::Error>().is_some_and(transient) {
                return Err(error);
            }
            tokio::select! {
                biased;
                _=self.lease.until_lost()=>return Err(anyhow!("match ownership lost during database retry")),
                _=tokio::time::sleep(Duration::from_millis(200))=>{},
            }
        }
    }

    fn ensure_owned(&self) -> Result<()> {
        ensure!(self.lease.is_valid(), "match ownership lost");
        Ok(())
    }

    async fn prepare(&self, op: &Operation) -> Result<Transaction<'static, Postgres>> {
        let mut tx = self.pool.begin().await?;
        self.ensure_owned()?;
        match op {
            Operation::Checkpoint { position: p, bytes } => {
                let row=sqlx::query(fenced_update!(
                    "UPDATE mauri_match.match_sessions SET tick=$3,clock_us=$4,acknowledged=$5,checkpoint=$6"
                )).bind(self.id).bind(self.owner).bind(p.tick).bind(p.clock)
                    .bind(p.acknowledged.as_slice()).bind(bytes.as_slice()).execute(&mut *tx).await?;
                ensure!(
                    row.rows_affected() == 1,
                    "checkpoint rejected by match fence"
                );
            }
            Operation::Finish {
                position: p,
                message,
                views,
                ranked,
            } => {
                let row=sqlx::query(fenced_update!(
                    "UPDATE mauri_match.match_sessions SET phase=$3,terminal=$4,final_views=$5,owner=NULL,
                     lease_until=NULL,finished_at=clock_timestamp(),tick=$6,clock_us=$7,acknowledged=$8"
                )).bind(self.id).bind(self.owner).bind(message["status"].as_str()).bind(message)
                    .bind(views).bind(p.tick).bind(p.clock).bind(p.acknowledged.as_slice()).execute(&mut *tx).await?;
                ensure!(row.rows_affected() == 1, "finish rejected by match fence");
                sqlx::query("INSERT INTO mauri_match.match_result_outbox(match_id,payload) SELECT $1,$2 WHERE NOT EXISTS (SELECT 1 FROM mauri_match.lobby_matches WHERE match_id=$1) ON CONFLICT DO NOTHING")
                    .bind(self.id).bind(message).execute(&mut *tx).await?;
                crate::providers::enqueue(
                    &mut tx,
                    self.id,
                    message["gameId"].as_str().unwrap_or_default(),
                )
                .await?;
                if *ranked {
                    sqlx::query("INSERT INTO mauri_match.platform_result_outbox(match_id,payload) VALUES($1,$2) ON CONFLICT DO NOTHING")
                        .bind(self.id).bind(message).execute(&mut *tx).await?;
                }
                sqlx::query("DELETE FROM mauri_match.match_leaves WHERE match_id=$1")
                    .bind(self.id)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        Ok(tx)
    }

    async fn confirm_terminal(&self, op: &Operation) -> bool {
        let Operation::Finish {
            position: p,
            message,
            views,
            ..
        } = op
        else {
            return false;
        };
        let proof=sqlx::query_scalar::<_,bool>(
            "SELECT EXISTS(SELECT 1 FROM mauri_match.match_sessions WHERE id=$1 AND phase IN ('finished','aborted')
             AND terminal=$2 AND final_views=$3 AND tick=$4 AND clock_us=$5 AND acknowledged=$6)"
        ).bind(self.id).bind(message).bind(views).bind(p.tick).bind(p.clock).bind(p.acknowledged.as_slice()).fetch_one(&self.pool);
        matches!(
            tokio::time::timeout(Duration::from_secs(2), proof).await,
            Ok(Ok(true))
        )
    }
}

fn terminal_message(
    id: Uuid,
    game_id: &str,
    release: &str,
    status: &str,
    reason: &str,
    result: Option<&Value>,
) -> Value {
    json!({"type":"finished","matchId":id,"gameId":game_id,"release":release,"status":status,"reason":reason,"result":result})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn terminal_keeps_score_under_result() {
        let result = json!({"score":[3,1],"winner":0});
        let msg = terminal_message(
            Uuid::nil(),
            "game",
            "release",
            "finished",
            "reason",
            Some(&result),
        );
        assert_eq!(msg.get("score"), None);
        assert_eq!(msg["result"], result);
        assert_eq!(msg["matchId"], json!(Uuid::nil()));
        assert_eq!(msg["gameId"], "game");
        assert_eq!(msg["release"], "release");
        assert_eq!(msg["type"], "finished");
        assert_eq!(msg["status"], "finished");
        assert_eq!(msg["reason"], "reason");
    }
}

impl multiplayer_server::persistence::CheckpointWriter for MatchWrites {
    fn checkpoint(&self,tick:i64,clock:i64,acknowledged:Vec<i64>,bytes:Vec<u8>)->JoinHandle<Result<()>>{
        MatchWrites::checkpoint(self,tick,clock,acknowledged,bytes)
    }
}

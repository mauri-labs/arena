//! Prepared endpoint migration. Readers retain their current backend during a switch.
use crate::db_jobs::DbWrites;
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use object_store::{ObjectStore, aws::AmazonS3Builder, buffered::BufWriter, path::Path};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use std::{collections::HashSet, env, sync::Arc};
use tokio::io::AsyncWriteExt;
#[derive(Clone)]
pub(crate) struct Pair {
    pub reader: Arc<dyn ObjectStore>,
    pub writer: Arc<dyn ObjectStore>,
}
#[derive(Deserialize)]
struct Endpoint {
    endpoint: String,
    bucket: String,
    region: String,
    read_key: String,
    read_secret: String,
    write_key: String,
    write_secret: String,
}
impl Endpoint {
    fn pair(&self) -> Result<Pair> {
        let open = |key: &str, secret: &str| -> Result<Arc<dyn ObjectStore>> {
            Ok(Arc::new(
                AmazonS3Builder::new()
                    .with_endpoint(&self.endpoint)
                    .with_allow_http(self.endpoint.starts_with("http://"))
                    .with_bucket_name(&self.bucket)
                    .with_region(&self.region)
                    .with_access_key_id(key)
                    .with_secret_access_key(secret)
                    .build()?,
            ))
        };
        Ok(Pair {
            reader: open(&self.read_key, &self.read_secret)?,
            writer: open(&self.write_key, &self.write_secret)?,
        })
    }
}
pub(crate) struct Backends {
    writes: DbWrites,
    primary: Pair,
    secondary: std::sync::OnceLock<Pair>,
}
impl Backends {
    fn pair(&self, name: &str) -> Result<Pair> {
        if name == "primary" {
            return Ok(self.primary.clone());
        }
        ensure!(name == "secondary", "invalid storage route");
        if let Some(pair) = self.secondary.get() {
            return Ok(pair.clone());
        }
        let path = env::var("MAURI_SECONDARY_CONFIG").context("secondary endpoint not configured")?;
        let pair = serde_json::from_slice::<Endpoint>(&std::fs::read(path)?)?.pair()?;
        let _ = self.secondary.set(pair.clone());
        Ok(pair)
    }
    pub async fn new(db: &PgPool, primary: Pair, writes: DbWrites) -> Result<Self> {
        let pool = db.clone();
        writes.try_submit(async move {
            sqlx::query("INSERT INTO mauri_match.storage_route (singleton,backend) VALUES (true,'primary') ON CONFLICT DO NOTHING")
            .execute(&pool).await
        })?.await??;
        let stores = Self {
            writes,
            primary,
            secondary: Default::default(),
        };
        stores.current(db).await?;
        Ok(stores)
    }
    pub async fn current(&self, db: &PgPool) -> Result<Pair> {
        let name: String =
            sqlx::query_scalar("SELECT backend FROM mauri_match.storage_route WHERE singleton")
                .fetch_one(db)
                .await?;
        self.pair(&name)
    }
    // Hold the shared row lock through both object upload and blob registration.
    // A replica cannot commit old-endpoint-only metadata after a route switch.
    pub async fn upload(&self, db: &PgPool) -> Result<(Pair, Transaction<'static, Postgres>)> {
        let mut tx = db.begin().await?;
        let name: String = sqlx::query_scalar(
            "SELECT backend FROM mauri_match.storage_route WHERE singleton FOR SHARE",
        )
        .fetch_one(&mut *tx)
        .await?;
        Ok((self.pair(&name)?, tx))
    }
    pub async fn migrate(&self, db: &PgPool, name: &str) -> Result<usize> {
        ensure!(matches!(name, "primary" | "secondary"), "unknown backend");
        let mut tx = db.begin().await?;
        // One switch per database, including its unlocked first copy. The lock
        // is transaction-scoped, so disconnects and task cancellation release it.
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(743926,1)")
            .fetch_one(&mut *tx)
            .await?;
        ensure!(acquired, "migration already running");
        let active: String =
            sqlx::query_scalar("SELECT backend FROM mauri_match.storage_route WHERE singleton")
                .fetch_one(&mut *tx)
                .await?;
        if active == name {
            return Ok(0);
        }
        let old = self.pair(&active)?;
        let new = self.pair(name)?;
        let mut done = HashSet::new();
        copy_delta(&mut tx, &old, &new, &mut done).await?;
        sqlx::query("SELECT 1 FROM mauri_match.storage_route WHERE singleton FOR UPDATE")
            .execute(&mut *tx)
            .await?;
        // READ COMMITTED takes a fresh inventory after all earlier uploads finish.
        copy_delta(&mut tx, &old, &new, &mut done).await?;
        let target = name.to_owned();
        self.writes
            .try_submit(async move {
                sqlx::query("UPDATE mauri_match.storage_route SET backend=$1 WHERE singleton")
                    .bind(target)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await
            })?
            .await??;
        Ok(done.len())
    }
}
async fn copy_delta(
    db: &mut PgConnection,
    old: &Pair,
    new: &Pair,
    done: &mut HashSet<String>,
) -> Result<()> {
    let rows: Vec<(String, i64)> =
        sqlx::query_as("SELECT digest,size FROM mauri_match.blobs ORDER BY digest")
            .fetch_all(&mut *db)
            .await?;
    for (digest, size) in rows {
        if done.contains(&digest) {
            continue;
        }
        let key = Path::from(format!("blobs/sha256/{digest}"));
        let source = old.reader.get(&key).await?;
        ensure!(source.meta.size == size as u64, "incorrect source size");
        let mut chunks = source.into_stream();
        let mut out = BufWriter::new(new.writer.clone(), key.clone());
        let mut hash = Sha256::new();
        while let Some(chunk) = chunks.next().await {
            let b = chunk?;
            hash.update(&b);
            out.write_all(&b).await?;
        }
        if hex::encode(hash.finalize()) != digest {
            let _ = out.abort().await;
            anyhow::bail!("source checksum mismatch")
        }
        out.shutdown().await?;
        let verified = new.reader.get(&key).await?;
        ensure!(verified.meta.size == size as u64, "incorrect target size");
        let mut chunks = verified.into_stream();
        let mut hash = Sha256::new();
        while let Some(chunk) = chunks.next().await {
            hash.update(&chunk?);
        }
        ensure!(
            hex::encode(hash.finalize()) == digest,
            "incorrect target checksum"
        );
        done.insert(digest);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use std::{str::FromStr, time::Duration};

    fn store_pair() -> Pair {
        let store = Arc::new(InMemory::new());
        Pair {
            reader: store.clone(),
            writer: store,
        }
    }

    async fn upload_bytes(
        pair: &Pair,
        tx: &mut Transaction<'_, Postgres>,
        data: &'static [u8],
    ) -> Result<String> {
        let digest = hex::encode(Sha256::digest(data));
        pair.writer
            .put(
                &Path::from(format!("blobs/sha256/{digest}")),
                bytes::Bytes::from_static(data).into(),
            )
            .await?;
        sqlx::query("INSERT INTO mauri_match.blobs (digest,size) VALUES($1,$2)")
            .bind(&digest)
            .bind(data.len() as i64)
            .execute(&mut **tx)
            .await?;
        Ok(digest)
    }

    #[tokio::test]
    async fn concurrent_registries_copy_uncommitted_uploads_and_refresh_route() -> Result<()> {
        let Ok(url) = env::var("MAURI_MATCH_TEST_DATABASE_URL") else {
            return Ok(());
        };
        let opts = PgConnectOptions::from_str(&url)?;
        let admin = PgPool::connect_with(opts.clone()).await?;
        let dbname = format!("storage_test_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE DATABASE {dbname}"))
            .execute(&admin)
            .await?;
        let db = PgPoolOptions::new()
            .max_connections(5)
            .connect_with(opts.database(&dbname))
            .await?;
        sqlx::raw_sql(include_str!("../sql/artifacts.sql"))
            .execute(&db)
            .await?;
        let primary = store_pair();
        let secondary = store_pair();
        let a = Arc::new(Backends::new(&db, primary.clone(), DbWrites::new(16)).await?);
        let b = Backends::new(&db, primary.clone(), DbWrites::new(16)).await?;
        for stores in [&*a, &b] {
            assert!(stores.secondary.set(secondary.clone()).is_ok());
        }
        let (p1, mut txn1) = a.upload(&db).await?;
        let (p2, mut txn2) = b.upload(&db).await?;
        let digest1 = upload_bytes(&p1, &mut txn1, b"first").await?;
        let digest2 = upload_bytes(&p2, &mut txn2, b"second").await?;
        let migrating = {
            let db = db.clone();
            let a = a.clone();
            tokio::spawn(async move { a.migrate(&db, "secondary").await })
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let waiting: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE 'SELECT 1 FROM mauri_match.storage_route%FOR UPDATE')")
                    .fetch_one(&db).await?;
                if waiting { return Ok::<_,sqlx::Error>(()) }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await??;
        assert!(b.migrate(&db, "secondary").await.is_err());
        txn1.commit().await?;
        txn2.commit().await?;
        assert_eq!(migrating.await??, 2);
        for digest in [digest1, digest2] {
            b.current(&db)
                .await?
                .reader
                .head(&Path::from(format!("blobs/sha256/{digest}")))
                .await?;
        }
        let (dst, mut tx) = b.upload(&db).await?;
        let third = upload_bytes(&dst, &mut tx, b"third").await?;
        tx.commit().await?;
        let path = Path::from(format!("blobs/sha256/{third}"));
        assert!(primary.reader.head(&path).await.is_err());
        assert_eq!(a.migrate(&db, "primary").await?, 3);
        assert_eq!(
            b.current(&db)
                .await?
                .reader
                .get(&path)
                .await?
                .bytes()
                .await?
                .as_ref(),
            b"third"
        );
        // A damaged source fails closed, leaving the serving route intact.
        primary
            .writer
            .put(&path, bytes::Bytes::from_static(b"wrong").into())
            .await?;
        assert!(b.migrate(&db, "secondary").await.is_err());
        let name: String =
            sqlx::query_scalar("SELECT backend FROM mauri_match.storage_route WHERE singleton")
                .fetch_one(&db)
                .await?;
        assert_eq!(name, "primary");
        db.close().await;
        sqlx::query(&format!("DROP DATABASE {dbname} WITH (FORCE)"))
            .execute(&admin)
            .await?;
        Ok(())
    }
}

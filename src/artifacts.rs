use std::{
    collections::{BTreeMap, HashSet},
    env,
    future::Future,
    sync::Arc,
};

use crate::db_jobs::{DbWrites, WriteBusy};
use crate::runtime::{Compiled, Runtime};
use crate::storage::{Backends, Pair};
use anyhow::{Context, Result, anyhow, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Path as RoutePath, State},
    http::{HeaderMap, StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use futures_util::StreamExt;
use object_store::{ObjectStore, aws::AmazonS3Builder, buffered::BufWriter, path::Path};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::Semaphore,
};

const MAX_BLOB: usize = 64 << 20;
const MAX_RELEASE: u64 = 256 << 20;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Artifact {
    pub digest: String,
    pub size: u64,
    pub content_type: String,
    pub visibility: String,
}
pub use multiplayer_server::persistence::Saving;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Manifest {
    pub game_id: String,
    pub contract: String,
    pub game_protocol: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wire_schema: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_delivery: Option<String>,
    #[serde(default = "two", skip_serializing_if = "is_two")]
    pub min_seats: u32,
    #[serde(default = "two", skip_serializing_if = "is_two")]
    pub max_seats: u32,
    pub rules_version: u32,
    pub recovery: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub saving: Option<Saving>,
    pub checkpoint_schema: Option<u32>,
    pub tick_hz: u32,
    pub snapshot_hz: u32,
    pub component: String,
    pub entry: String,
    pub default_map: Option<String>,
    #[serde(default)]
    pub maps: BTreeMap<String, String>,
    pub files: BTreeMap<String, Artifact>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Release {
    pub id: String,
    pub manifest: Manifest,
}

pub fn digest_ok(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn slug(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}
fn file_path(s: &str) -> bool {
    s.len() <= 240
        && s.split('/').all(|p| {
            !p.is_empty()
                && p != "."
                && p != ".."
                && p.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        })
}
fn two() -> u32 {
    2
}
fn is_two(x: &u32) -> bool {
    *x == 2
}
impl Manifest {
    fn validate(&self) -> Result<()> {
        if let Some(delivery) = &self.input_delivery {
            ensure!(delivery == "latest" && self.wire_schema.is_some() && self.tick_hz > 0
                && self.snapshot_hz > 0 && self.saving.is_some_and(Saving::streams),
                "latest input requires a realtime binary game with streaming snapshots");
        }
        if let Some(schema) = &self.wire_schema {
            arena_wire::validate(schema)?;
        }
        ensure!(
            slug(&self.game_id) && self.contract == "mauri:match-rules@1.0.0",
            "unsupported game id or WIT contract"
        );
        ensure!(
            (1..=32).contains(&self.min_seats) && (self.min_seats..=32).contains(&self.max_seats),
            "invalid seat range"
        );
        ensure!(
            self.rules_version > 0 && self.game_protocol > 0,
            "invalid protocol version"
        );
        ensure!(
            self.tick_hz <= 120 && self.snapshot_hz <= 60,
            "unsupported rates"
        );
        ensure!(
            matches!(
                (self.recovery.as_str(), self.checkpoint_schema),
                ("abort", None) | ("checkpoint", Some(1..))
            ),
            "invalid recovery policy"
        );
        ensure!(
            self.saving
                .is_none_or(|policy| (policy == Saving::None) == (self.recovery == "abort")),
            "saving.none requires abort, other strategies require checkpoint"
        );
        if let Some(Saving::Periodic { interval_ms }) = self.saving {
            ensure!(
                (50..=60000).contains(&interval_ms),
                "intervalMs must be 50..60000"
            );
        }
        ensure!(
            !self.files.is_empty() && self.files.len() <= 512 && self.maps.len() <= 128,
            "invalid asset count"
        );
        for (path, artifact) in &self.files {
            ensure!(
                file_path(path) && digest_ok(&artifact.digest) && artifact.size <= MAX_BLOB as u64,
                "invalid asset {path}"
            );
            ensure!(
                matches!(artifact.visibility.as_str(), "public" | "private"),
                "invalid visibility"
            );
            ensure!(
                matches!(
                    artifact.content_type.as_str(),
                    "text/html"
                        | "application/javascript"
                        | "text/javascript"
                        | "text/css"
                        | "application/wasm"
                        | "application/json"
                        | "application/octet-stream"
                        | "model/gltf-binary"
                        | "image/png"
                        | "image/webp"
                        | "image/jpeg"
                        | "image/svg+xml"
                        | "audio/ogg"
                        | "audio/mpeg"
                        | "font/woff2"
                ),
                "unsupported content type {path}"
            );
        }
        ensure!(
            self.files.values().map(|a| a.size).sum::<u64>() <= MAX_RELEASE,
            "release size limit"
        );
        let rules = self
            .files
            .get(&self.component)
            .context("missing component")?;
        let entry = self
            .files
            .get(&self.entry)
            .context("missing client entry")?;
        ensure!(
            rules.visibility == "private"
                && rules.content_type == "application/wasm"
                && rules.size <= 8 << 20,
            "invalid component"
        );
        ensure!(
            entry.visibility == "public" && entry.content_type == "text/html",
            "invalid client entry"
        );
        for (id, path) in &self.maps {
            let map = self.files.get(path).context("missing map asset")?;
            ensure!(
                slug(id)
                    && map.content_type == "application/json"
                    && map.visibility == "private"
                    && map.size <= 8 << 20,
                "invalid map"
            );
        }
        ensure!(
            self.default_map
                .as_ref()
                .is_none_or(|m| self.maps.contains_key(m)),
            "unknown default map"
        );
        Ok(())
    }
}
#[derive(Clone)]
pub struct Registry {
    db: PgPool,
    writes: DbWrites,
    stores: Arc<Backends>,
    runtime: Arc<Runtime>,
    modules: moka::future::Cache<String, Compiled>,
    maps: moka::future::Cache<String, Arc<Value>>,
    compile_slots: Arc<Semaphore>,
    uploads: Arc<Semaphore>,
    token: Arc<str>,
}
fn store(access: &str, secret: &str) -> Result<Arc<dyn ObjectStore>> {
    if let Some(root) = env::var_os("MAURI_ARTIFACT_DIR") {
        let path = std::path::Path::new(&root);
        ensure!(
            path.is_absolute() && path.is_dir(),
            "MAURI_ARTIFACT_DIR must be an existing absolute directory"
        );
        return Ok(Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(path)?,
        ));
    }
    let endpoint = env::var("S3_ENDPOINT")?;
    Ok(Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(&endpoint)
            .with_allow_http(endpoint.starts_with("http://"))
            .with_bucket_name(env::var("S3_BUCKET")?)
            .with_region(env::var("S3_REGION").unwrap_or_else(|_| "us-east-1".into()))
            .with_access_key_id(env::var(access)?)
            .with_secret_access_key(env::var(secret)?)
            .build()?,
    ))
}
fn key(digest: &str) -> Path {
    Path::from(format!("blobs/sha256/{digest}"))
}
impl Registry {
    pub async fn from_env(db: PgPool, token: String) -> Result<Self> {
        Self::new(
            db,
            store("S3_READ_KEY", "S3_READ_SECRET")?,
            store("S3_WRITE_KEY", "S3_WRITE_SECRET")?,
            token,
        )
        .await
    }
    pub async fn new(
        db: PgPool,
        reader: Arc<dyn ObjectStore>,
        writer: Arc<dyn ObjectStore>,
        token: String,
    ) -> Result<Self> {
        ensure!(token.len() >= 24, "admin credential too short");
        // Leave pool capacity for live match ownership and checkpoint transactions.
        let writes = DbWrites::new((db.options().get_max_connections() as usize / 2).max(1));
        let schema_db = db.clone();
        writes
            .try_submit(async move {
                sqlx::raw_sql(include_str!("../sql/artifacts.sql"))
                    .execute(&schema_db)
                    .await
            })?
            .await??;
        let stores = Arc::new(Backends::new(&db, Pair { reader, writer }, writes.clone()).await?);
        Ok(Self {
            db,
            writes,
            stores,
            runtime: Arc::new(Runtime::new()?),
            modules: moka::future::Cache::new(16),
            maps: moka::future::Cache::new(32),
            compile_slots: Arc::new(Semaphore::new(1)),
            uploads: Arc::new(Semaphore::new(3)),
            token: token.into(),
        })
    }
    pub(crate) fn writes(&self) -> DbWrites {
        self.writes.clone()
    }

    async fn verified(&self, art: &Artifact) -> Result<bytes::Bytes> {
        let reader = self.stores.current(&self.db).await?.reader;
        let obj = reader.get(&key(&art.digest)).await?;
        ensure!(
            obj.meta.size == art.size && art.size <= MAX_BLOB as u64,
            "object size mismatch"
        );
        let bytes = obj.bytes().await?;
        ensure!(
            hex::encode(Sha256::digest(&bytes)) == art.digest,
            "object integrity mismatch"
        );
        Ok(bytes)
    }
    pub async fn compiled(&self, release: &Release) -> Result<Compiled> {
        let art = release
            .manifest
            .files
            .get(&release.manifest.component)
            .context("missing component")?;
        self.modules
            .try_get_with(art.digest.clone(), async {
                let _permit = self.compile_slots.acquire().await?;
                let bytes = self.verified(art).await?;
                let runtime = self.runtime.clone();
                tokio::task::spawn_blocking(move || runtime.compile(&bytes)).await?
            })
            .await
            .map_err(|e: Arc<anyhow::Error>| anyhow!("{e:#}"))
    }
    pub async fn map(&self, release: &Release, id: Option<&str>) -> Result<Option<Arc<Value>>> {
        let Some(id) = id.or(release.manifest.default_map.as_deref()) else {
            return Ok(None);
        };
        let path = release.manifest.maps.get(id).context("unknown map")?;
        let art = release
            .manifest
            .files
            .get(path)
            .context("missing map asset")?;
        let map = self
            .maps
            .try_get_with(art.digest.clone(), async {
                let data = self.verified(art).await?;
                Ok::<_, anyhow::Error>(Arc::new(serde_json::from_slice(&data)?))
            })
            .await
            .map_err(|e| anyhow!("{e:#}"))?;
        Ok(Some(map))
    }
    pub async fn release(&self, id: &str) -> Result<Release> {
        let m: Value = sqlx::query_scalar("SELECT manifest FROM mauri_match.releases WHERE id=$1")
            .bind(id)
            .fetch_one(&self.db)
            .await?;
        Ok(Release {
            id: id.into(),
            manifest: serde_json::from_value(m)?,
        })
    }
    pub async fn active(&self, game: &str) -> Result<Release> {
        let id: String = sqlx::query_scalar(
            "SELECT active FROM mauri_match.channels WHERE game_id=$1 AND active IS NOT NULL",
        )
        .bind(game)
        .fetch_one(&self.db)
        .await?;
        self.release(&id).await
    }
    async fn prepare(&self, manifest: Manifest) -> Result<Release> {
        manifest.validate()?;
        let id = hex::encode(Sha256::digest(serde_json::to_vec(&manifest)?));
        let release = Release { id, manifest };
        for art in release.manifest.files.values() {
            let size: Option<i64> =
                sqlx::query_scalar("SELECT size FROM mauri_match.blobs WHERE digest=$1")
                    .bind(&art.digest)
                    .fetch_optional(&self.db)
                    .await?;
            ensure!(
                size == Some(art.size as i64),
                "missing blob or size mismatch {}",
                art.digest
            );
        }
        self.smoke(&release).await?;
        Ok(release)
    }
    async fn register_release(db: PgPool, release: Release) -> Result<Release> {
        let mut tx = db.begin().await?;
        sqlx::query("INSERT INTO mauri_match.releases(id,game_id,manifest) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING")
            .bind(&release.id).bind(&release.manifest.game_id).bind(serde_json::to_value(&release.manifest)?).execute(&mut *tx).await?;
        let digests: HashSet<_> = release.manifest.files.values().map(|a| &a.digest).collect();
        for digest in digests {
            sqlx::query("INSERT INTO mauri_match.release_blobs VALUES($1,$2) ON CONFLICT DO NOTHING")
                .bind(&release.id)
                .bind(digest)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(release)
    }
    async fn smoke(&self, release: &Release) -> Result<()> {
        let comp = self.compiled(release).await?;
        let mut levels: Vec<_> = release
            .manifest
            .maps
            .keys()
            .map(|s| Some(s.as_str()))
            .collect();
        if levels.is_empty() {
            levels.push(None);
        }
        for level in levels {
            let map = self.map(release, level).await?;
            let m = &release.manifest;
            let seats: std::collections::BTreeSet<_> =
                [m.min_seats, m.max_seats].into_iter().collect();
            for count in seats {
                let cfg = json!({"matchId":"release-test","players":count,"seed":1,"mapId":level});
                let mut ins = comp.instantiate()?;
                ins.set_map(map.clone());
                ins.init(&cfg)?;
                let before = ins.view(0)?;
                let last = ins.view(count - 1)?;
                if let Some(schema) = &m.wire_schema {
                    let mut codec = arena_wire::Codec::default();
                    codec.encode(&json!({"type":"schema","wireSchema":schema}))?;
                    for view in [&before, &last]
                        .into_iter()
                        .chain(before.get("spectatorView"))
                        .filter(|v| !v.is_null())
                    {
                        codec.encode(&json!({"type":"state","view":view}))?;
                    }
                }
                if release.manifest.recovery == "checkpoint" {
                    let bytes = ins.save()?;
                    let mut fresh = comp.instantiate()?;
                    fresh.set_map(map.clone());
                    fresh.init(&cfg)?;
                    fresh.restore(&bytes)?;
                    ensure!(
                        fresh.view(0)? == before,
                        "checkpoint round trip changed state"
                    );
                }
            }
        }
        Ok(())
    }
}
type ApiError = (StatusCode, String);
fn bad(e: impl std::fmt::Display) -> ApiError {
    (StatusCode::UNPROCESSABLE_ENTITY, e.to_string())
}
fn internal(e: impl std::fmt::Display) -> ApiError {
    tracing::error!(error=%e,"artifact request failed");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "artifact service unavailable".into(),
    )
}
async fn confirm<F>(writes: &DbWrites, job: F) -> Result<F::Output, ApiError>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    writes
        .try_submit(job)
        .map_err(internal)?
        .await
        .map_err(internal)
}
async fn authorize(
    State(s): State<Registry>,
    h: HeaderMap,
    req: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    let val = h
        .get("X-Admin-Token")
        .map(|v| v.as_bytes())
        .unwrap_or_default();
    if !bool::from(val.ct_eq(s.token.as_bytes())) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(req).await
}
pub fn router(s: Registry) -> Router {
    let internal = Router::new()
        .route(
            "/internal/blobs/{id}",
            put(upload).get(read_blob).head(head_blob),
        )
        .route("/internal/releases", post(publish))
        .route("/internal/storage/switch/{backend}", post(migrate))
        .route("/internal/games/{id}", get(game))
        .route("/internal/games/{id}/activate/{release}", post(activate))
        .route("/internal/games/{id}/rollback", post(rollback))
        .route_layer(middleware::from_fn_with_state(s.clone(), authorize));
    internal
        .merge(Router::new().route("/releases/{id}/{*path}", get(public_asset)))
        .layer(DefaultBodyLimit::max(512 * 1024))
        .with_state(s)
}
async fn upload(
    State(s): State<Registry>,
    RoutePath(id): RoutePath<String>,
    body: Body,
) -> Result<StatusCode, ApiError> {
    if !digest_ok(&id) {
        return Err(bad("invalid digest"));
    }
    let _permit = s.uploads.acquire().await.map_err(internal)?;
    let mut tmp = tokio::fs::File::from_std(tempfile::tempfile().map_err(internal)?);
    let mut body = body.into_data_stream();
    let mut hash = Sha256::new();
    let mut size = 0usize;
    while let Some(frame) = body.next().await {
        let frame = frame.map_err(bad)?;
        size = size
            .checked_add(frame.len())
            .filter(|n| *n <= MAX_BLOB)
            .ok_or_else(|| (StatusCode::PAYLOAD_TOO_LARGE, "blob limit".into()))?;
        hash.update(&frame);
        tmp.write_all(&frame).await.map_err(internal)?;
    }
    if hex::encode(hash.finalize()) != id {
        return Err(bad("SHA-256 mismatch"));
    }
    tmp.rewind().await.map_err(internal)?;
    let (pair, mut tx) = s.stores.upload(&s.db).await.map_err(internal)?;
    let mut dst = BufWriter::new(pair.writer.clone(), key(&id));
    if let Err(e) = tokio::io::copy(&mut tmp, &mut dst).await {
        let _ = dst.abort().await;
        return Err(internal(e));
    }
    dst.shutdown().await.map_err(internal)?;
    let head = pair.reader.head(&key(&id)).await.map_err(internal)?;
    if head.size != size as u64 {
        return Err(internal("object size mismatch after upload"));
    }
    // Keep the route lock until the catalogue and the verified object are consistent.
    confirm(&s.writes, async move {
        sqlx::query(
            "INSERT INTO mauri_match.blobs (digest,size) VALUES($1,$2) ON CONFLICT DO NOTHING",
        )
        .bind(&id)
        .bind(size as i64)
        .execute(&mut *tx)
        .await?;
        tx.commit().await
    })
    .await?
    .map_err(internal)?;
    Ok(StatusCode::CREATED)
}
async fn head_blob(
    State(s): State<Registry>,
    RoutePath(id): RoutePath<String>,
) -> Result<Response, ApiError> {
    if !digest_ok(&id) {
        return Err(bad("invalid digest"));
    }
    let row: Option<i64> = sqlx::query_scalar("SELECT size FROM mauri_match.blobs WHERE digest=$1")
        .bind(&id)
        .fetch_optional(&s.db)
        .await
        .map_err(internal)?;
    let n = row.ok_or_else(|| (StatusCode::NOT_FOUND, "missing blob".into()))?;
    let pair = s.stores.current(&s.db).await.map_err(internal)?;
    match pair.reader.head(&key(&id)).await {
        Ok(meta) if meta.size == n as u64 => {}
        Ok(_) | Err(object_store::Error::NotFound { .. }) => {
            return Err((StatusCode::NOT_FOUND, "blob needs uploading".into()));
        }
        Err(e) => return Err(internal(e)),
    }
    Ok(([(header::CONTENT_LENGTH, n.to_string())], ()).into_response())
}
async fn read_blob(
    State(s): State<Registry>,
    RoutePath(id): RoutePath<String>,
) -> Result<Response, ApiError> {
    if !digest_ok(&id) {
        return Err(bad("invalid digest"));
    }
    serve(&s, &id, "application/octet-stream", "private, no-store").await
}
async fn serve(
    s: &Registry,
    id: &str,
    content_type: &str,
    cache: &str,
) -> Result<Response, ApiError> {
    let reader = s.stores.current(&s.db).await.map_err(internal)?.reader;
    let obj = reader.get(&key(id)).await.map_err(|e| match e {
        object_store::Error::NotFound { .. } => (StatusCode::NOT_FOUND, "missing blob".into()),
        e => internal(e),
    })?;
    let size = obj.meta.size;
    Response::builder()
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_LENGTH, size)
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CACHE_CONTROL, cache)
        .body(Body::from_stream(obj.into_stream()))
        .map_err(internal)
}
async fn public_asset(
    State(s): State<Registry>,
    RoutePath((id, path)): RoutePath<(String, String)>,
) -> Result<Response, ApiError> {
    let missing = || (StatusCode::NOT_FOUND, "missing asset".into());
    if !digest_ok(&id) || !file_path(&path) {
        return Err(missing());
    }
    let release = s.release(&id).await.map_err(|_| missing())?;
    let art = release
        .manifest
        .files
        .get(&path)
        .filter(|a| a.visibility == "public")
        .ok_or_else(missing)?;
    serve(
        &s,
        &art.digest,
        &art.content_type,
        "public, max-age=31536000, immutable",
    )
    .await
}
async fn publish(
    State(s): State<Registry>,
    Json(manifest): Json<Manifest>,
) -> Result<Json<Value>, ApiError> {
    let release = s.prepare(manifest).await.map_err(bad)?;
    let r = confirm(&s.writes, Registry::register_release(s.db.clone(), release))
        .await?
        .map_err(bad)?;
    Ok(Json(json!({"release":r.id,"gameId":r.manifest.game_id})))
}
async fn game(
    State(s): State<Registry>,
    RoutePath(id): RoutePath<String>,
) -> Result<Json<Value>, ApiError> {
    let r = s
        .active(&id)
        .await
        .map_err(|_| (StatusCode::NOT_FOUND, "no active release".into()))?;
    Ok(Json(
        json!({"release":r.id,"gameId":id,"clientPath":format!("/releases/{}/{}",r.id,r.manifest.entry)}),
    ))
}
async fn switch(
    s: Registry,
    game: String,
    requested: Option<String>,
) -> Result<Json<Value>, ApiError> {
    let rollback = requested.is_none();
    loop {
        let id = match &requested {
            Some(id) => id.clone(),
            None => sqlx::query_scalar::<_, Option<String>>(
                "SELECT COALESCE(previous,active) FROM mauri_match.channels WHERE game_id=$1",
            )
            .bind(&game)
            .fetch_optional(&s.db)
            .await
            .map_err(internal)?
            .flatten()
            .ok_or_else(|| bad("no previous release"))?,
        };
        let r = s.release(&id).await.map_err(bad)?;
        if r.manifest.game_id != game {
            return Err(bad("release belongs to another game"));
        }
        s.smoke(&r).await.map_err(bad)?;
        if confirm(
            &s.writes,
            commit_channel(s.db.clone(), game.clone(), id.clone(), rollback),
        )
        .await?
        .map_err(internal)?
        {
            return Ok(Json(json!({"release":id,"gameId":game})));
        }
        // Another operator switched the channel during smoke. Validate the current rollback target.
    }
}
async fn commit_channel(
    db: PgPool,
    game: String,
    id: String,
    rollback: bool,
) -> Result<bool, sqlx::Error> {
    let mut tx = db.begin().await?;
    sqlx::query("INSERT INTO mauri_match.channels(game_id) VALUES($1) ON CONFLICT DO NOTHING")
        .bind(&game)
        .execute(&mut *tx)
        .await?;
    let (active, previous): (Option<String>, Option<String>) =
        sqlx::query_as("SELECT active,previous FROM mauri_match.channels WHERE game_id=$1 FOR UPDATE")
            .bind(&game)
            .fetch_one(&mut *tx)
            .await?;
    if rollback && previous.as_ref().or(active.as_ref()) != Some(&id) {
        return Ok(false);
    }
    if active.as_ref() != Some(&id) {
        sqlx::query("UPDATE mauri_match.channels SET active=$1,previous=CASE WHEN $3 THEN NULL ELSE active END WHERE game_id=$2")
            .bind(&id).bind(&game).bind(rollback).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(true)
}
async fn activate(
    State(s): State<Registry>,
    RoutePath((g, id)): RoutePath<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    switch(s, g, Some(id)).await
}
async fn rollback(
    State(s): State<Registry>,
    RoutePath(g): RoutePath<String>,
) -> Result<Json<Value>, ApiError> {
    switch(s, g, None).await
}

async fn migrate(
    State(s): State<Registry>,
    RoutePath(name): RoutePath<String>,
) -> Result<Json<Value>, ApiError> {
    let count = s.stores.migrate(&s.db, &name).await.map_err(|e| {
        if e.is::<WriteBusy>() || e.is::<tokio::task::JoinError>() {
            internal(e)
        } else {
            bad(e)
        }
    })?;
    Ok(Json(json!({"backend":name,"verified":count})))
}

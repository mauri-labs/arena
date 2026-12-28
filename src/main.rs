use anyhow::{Context, Result};
use axum::{Router, http::header, routing::get};
use mauri_match_service::{artifacts, matches};
use sqlx::postgres::PgPoolOptions;
use std::{env, net::SocketAddr};
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let db = PgPoolOptions::new()
        .max_connections(20)
        .connect(&env::var("DATABASE_URL")?)
        .await?;
    let admin = env::var("MAURI_ADMIN_TOKEN")?;
    let access = mauri_match_service::access::ClubAccess {
        key: env::var("MAURI_CLUB_TOKEN").unwrap_or_default(),
        publisher: env::var("MAURI_PUBLISH_TOKEN").unwrap_or_default(),
        internal: admin.parse()?,
    };
    let registry = artifacts::Registry::from_env(db.clone(), admin.clone()).await?;
    let lifecycle = matches::Service::new(
        db.clone(),
        registry.clone(),
        env::var("MAURI_TICKET_SECRET")?,
        env::var("MAURI_CLUB_URL").unwrap_or_default(),
        admin,
    )
    .await?;
    mauri_match_service::providers::start(db.clone()).await?;
    let _endpoints = lifecycle.listen_direct().await?;
    let duels = match env::var("MAURI_DUEL_ORIGIN") {
        Ok(origin) => mauri_match_service::distributed::router(&origin, &env::var("MAURI_DUEL_RELEASE")?)?,
        Err(env::VarError::NotPresent) => Router::new(),
        Err(error) => return Err(error.into()),
    };
    let app = Router::new()
        .merge(duels)
        .merge(artifacts::router(registry))
        .merge(matches::router(lifecycle))
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/readyz",
            get(move || {
                let db = db.clone();
                async move {
                    match sqlx::query("SELECT 1").execute(&db).await {
                        Ok(_) => axum::http::StatusCode::OK,
                        Err(_) => axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    }
                }
            }),
        )
        .route(
            "/sdk/match-v1.js",
            get(|| async {
                (
                    [
                        (header::CONTENT_TYPE, "application/javascript"),
                        (header::CACHE_CONTROL, "no-cache"),
                    ],
                    include_str!("../sdk/browser/match-v1.js"),
                )
            }),
        )
        .layer(axum::middleware::from_fn_with_state(
            access,
            mauri_match_service::access::scope_club,
        ));
    let address: SocketAddr = env::var("BIND_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:18841".into())
        .parse()?;
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .context("listen")?;
    tracing::info!(%address,"match service ready");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

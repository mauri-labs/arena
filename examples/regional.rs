//! Isolated regional operator service. Loopback only. Prints the bound address.
//! Production match serving stays outside this example.

#[path = "regional/api.rs"]
mod api;

#[path = "regional/recovery.rs"]
mod recovery;

use mauri_match_service::regional::{
    EventBus, FileScopedStore, RegionalConfig, bus::NatsBus, trust::GrantVerifier,
};
use std::{net::SocketAddr, sync::Arc};

const ENV_BIND: &str = "MAURI_REGIONAL_BIND";
const DEFAULT_BIND: &str = "127.0.0.1:0";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = RegionalConfig::from_env().map_err(|err| anyhow::anyhow!(err.code()))?;
    GrantVerifier::new(config.issuer_key.as_bytes()).map_err(|err| anyhow::anyhow!(err.code()))?;
    let bind = bind_addr()?;
    if !bind.ip().is_loopback() {
        anyhow::bail!("config_invalid");
    }
    let store = Arc::new(
        FileScopedStore::open(&config.data_dir).map_err(|err| anyhow::anyhow!(err.code()))?,
    );
    let bus: Arc<dyn EventBus> = Arc::new(
        NatsBus::connect(&config.nats_url, config.issuer.clone(), config.scope.clone())
            .await
            .map_err(|err| anyhow::anyhow!(err.code()))?,
    );
    let recovery_config = config.clone();
    let recovery_store = Arc::clone(&store);
    let recovery_bus = Arc::clone(&bus);
    let state = api::AppState::boot(config, store, bus)
        .await
        .map_err(|err| anyhow::anyhow!(err.code()))?;
    recovery::recover_unpublished(&recovery_config, recovery_store, recovery_bus)
        .await
        .map_err(|err| anyhow::anyhow!(err.code()))?;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    println!("{}", listener.local_addr()?);
    axum::serve(listener, api::router(state)).await?;
    Ok(())
}

fn bind_addr() -> anyhow::Result<SocketAddr> {
    let raw = std::env::var(ENV_BIND).unwrap_or_else(|_| DEFAULT_BIND.to_string());
    raw.parse()
        .map_err(|_| anyhow::anyhow!("config_invalid"))
}

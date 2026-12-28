//! Run only the opt-in, volatile private room router on loopback.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let origin =
        std::env::var("MAURI_DUEL_ORIGIN").unwrap_or_else(|_| "http://127.0.0.1:4178".into());
    let release = std::env::var("MAURI_DUEL_RELEASE")?;
    let port = std::env::var("MAURI_DUEL_PORT")
        .unwrap_or_else(|_| "4180".into())
        .parse::<u16>()?;
    let router = mauri_match_service::distributed::router(&origin, &release)?;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    println!("Listening {}", listener.local_addr()?);
    axum::serve(listener, router).await?;
    Ok(())
}

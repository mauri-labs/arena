//! Benchmark-only TLS listener for the disposable lab release harness.
//! Copied to `src/lab_tls.rs` in the isolated container image.
//!
//! Needed Cargo deps/features (wired elsewhere; do not edit Cargo here):
//! - `anyhow`
//! - `axum` 0.8 (same Router / `ws` as plaintext)
//! - `hyper` 1 with `server`, `http1`
//! - `hyper-util` 0.1 with `tokio`, `service` (`TokioIo`, `TowerToHyperService`)
//! - `tokio` with `net`, `rt`, `time`, `macros`
//! - `tokio-rustls` 0.26 with `ring` (explicit ring CryptoProvider builder)
//! - `rustls` (TLS 1.3-only `ServerConfig`, `pki_types::pem::PemObject`)
//!
//! Plaintext axum listener stays in `main`; this only adds `0.0.0.0:8443`.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

const BIND: &str = "0.0.0.0:8443";
const CERT_PATH: &str = "/cert.pem";
const KEY_PATH: &str = "/key.pem";
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Bind TLS 1.3 / HTTP/1.1 on [`BIND`], spawn accept loop, return after listen succeeds.
pub async fn start(app: Router) -> Result<()> {
    let acceptor = tls_acceptor()?;
    let listener = TcpListener::bind(BIND)
        .await
        .with_context(|| format!("bind {BIND}"))?;

    tokio::spawn(accept_loop(listener, acceptor, app));
    Ok(())
}

fn tls_acceptor() -> Result<TlsAcceptor> {
    let certs = CertificateDer::pem_file_iter(CERT_PATH)
        .with_context(|| format!("open {CERT_PATH}"))?
        .collect::<Result<Vec<_>, _>>()
        .context("parse certificate PEM")?;
    let key = PrivateKeyDer::from_pem_file(KEY_PATH).context("load private key PEM")?;

    let mut config =
        ServerConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .context("TLS 1.3 only")?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("rustls server cert")?;

    // HTTP/1.1 only on this port (WebSocket upgrades still work).
    config.alpn_protocols = vec![b"http/1.1".to_vec()];

    Ok(TlsAcceptor::from(Arc::new(config)))
}

async fn accept_loop(listener: TcpListener, acceptor: TlsAcceptor, app: Router) {
    loop {
        let (stream, _peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(_) => continue,
        };

        if stream.set_nodelay(true).is_err() {
            continue;
        }

        let acceptor = acceptor.clone();
        let app = app.clone();
        tokio::spawn(async move {
            let Ok(Ok(tls)) =
                tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await
            else {
                return;
            };

            let io = TokioIo::new(tls);
            let service = TowerToHyperService::new(app);
            let _ = http1::Builder::new()
                .serve_connection(io, service)
                .with_upgrades()
                .await;
        });
    }
}

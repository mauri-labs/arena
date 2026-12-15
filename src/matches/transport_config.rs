//! Optional match WebTransport listener configuration from process environment.
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;

/// Enabled WebTransport settings. Absent configuration means the feature stays off.
pub struct Config {
    pub bind: SocketAddr,
    pub cert: String,
    pub key: String,
    /// Exact browser HTTP(S) Origin.
    pub origin: String,
    /// HTTPS origin advertised for direct server access.
    pub endpoint: String,
    /// Base64 SHA-256 certificate pin; allowed only for loopback endpoints.
    pub pin: Option<String>,
}

/// Read `DG_WT_*` variables. All absent disables the feature; anything partial or
/// malformed fails closed.
pub fn read() -> Result<Option<Config>> {
    parse(
        std::env::var("DG_WT_BIND").ok(),
        std::env::var("DG_WT_CERT").ok(),
        std::env::var("DG_WT_KEY").ok(),
        std::env::var("DG_WT_ORIGIN").ok(),
        std::env::var("DG_WT_ENDPOINT").ok(),
        std::env::var("DG_WT_PIN").ok(),
    )
}

fn parse(
    bind: Option<String>,
    cert: Option<String>,
    key: Option<String>,
    origin: Option<String>,
    endpoint: Option<String>,
    pin: Option<String>,
) -> Result<Option<Config>> {
    let any = bind.is_some()
        || cert.is_some()
        || key.is_some()
        || origin.is_some()
        || endpoint.is_some()
        || pin.is_some();
    if !any {
        return Ok(None);
    }
    let bind = bind
        .context("DG_WT_BIND required when WebTransport is configured")?
        .parse::<SocketAddr>()
        .context("DG_WT_BIND must be a socket address")?;
    ensure!(bind.port() != 0, "DG_WT_BIND requires a fixed port");
    let cert = nonempty(cert, "DG_WT_CERT")?;
    let key = nonempty(key, "DG_WT_KEY")?;
    let origin = exact_origin(&nonempty(origin, "DG_WT_ORIGIN")?, true, "DG_WT_ORIGIN")?;
    let endpoint = exact_origin(
        &nonempty(endpoint, "DG_WT_ENDPOINT")?,
        false,
        "DG_WT_ENDPOINT",
    )?;
    let pin = match pin {
        None => None,
        Some(raw) => {
            ensure!(!raw.is_empty(), "DG_WT_PIN must not be empty");
            ensure!(
                loopback_host(&reqwest::Url::parse(&endpoint)?),
                "DG_WT_PIN is only allowed for loopback DG_WT_ENDPOINT"
            );
            let bytes = STANDARD
                .decode(&raw)
                .context("DG_WT_PIN must be standard base64")?;
            ensure!(bytes.len() == 32, "DG_WT_PIN must decode to 32 bytes");
            Some(raw)
        }
    };
    Ok(Some(Config {
        bind,
        cert,
        key,
        origin,
        endpoint,
        pin,
    }))
}

fn nonempty(value: Option<String>, name: &str) -> Result<String> {
    let value =
        value.with_context(|| format!("{name} required when WebTransport is configured"))?;
    ensure!(!value.is_empty(), "{name} must not be empty");
    Ok(value)
}

fn exact_origin(raw: &str, allow_http_loopback: bool, name: &str) -> Result<String> {
    let url = reqwest::Url::parse(raw).with_context(|| format!("{name} must be a URL"))?;
    ensure!(
        url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/",
        "{name} must be an exact origin"
    );
    let loopback = loopback_host(&url);
    match url.scheme() {
        "https" => {}
        "http" if allow_http_loopback && loopback => {}
        "http" => anyhow::bail!("{name} HTTP is only allowed for localhost/loopback"),
        _ => anyhow::bail!(
            "{name} must be https{}",
            if allow_http_loopback {
                " or http loopback"
            } else {
                ""
            }
        ),
    }
    let canonical = url.origin().ascii_serialization();
    ensure!(
        canonical == raw,
        "{name} must be the exact canonical origin"
    );
    Ok(canonical)
}

fn loopback_host(url: &reqwest::Url) -> bool {
    match url.host_str() {
        Some("localhost") => true,
        Some(host) => IpAddr::from_str(host.trim_matches(['[', ']']))
            .map(|ip| ip.is_loopback())
            .unwrap_or(false),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pin32() -> String {
        STANDARD.encode([0u8; 32])
    }

    #[test]
    fn all_absent_disables() {
        assert!(parse(None, None, None, None, None, None).unwrap().is_none());
    }

    #[test]
    fn partial_fails_closed() {
        assert!(parse(Some("127.0.0.1:4433".into()), None, None, None, None, None).is_err());
        assert!(parse(None, None, None, None, None, Some(pin32())).is_err());
    }

    #[test]
    fn accepts_https_remote_without_pin() {
        let cfg = parse(
            Some("0.0.0.0:4433".into()),
            Some("cert.pem".into()),
            Some("key.pem".into()),
            Some("https://games.example".into()),
            Some("https://wt.example".into()),
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(cfg.bind, "0.0.0.0:4433".parse().unwrap());
        assert_eq!(cfg.origin, "https://games.example");
        assert_eq!(cfg.endpoint, "https://wt.example");
        assert!(cfg.pin.is_none());
    }

    #[test]
    fn browser_http_loopback_origin_ok() {
        let cfg = parse(
            Some("127.0.0.1:4433".into()),
            Some("cert.pem".into()),
            Some("key.pem".into()),
            Some("http://127.0.0.1:5173".into()),
            Some("https://127.0.0.1:4433".into()),
            Some(pin32()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(cfg.origin, "http://127.0.0.1:5173");
        assert_eq!(cfg.pin.as_deref(), Some(pin32().as_str()));
    }

    #[test]
    fn rejects_http_remote_origin_and_http_endpoint() {
        assert!(
            parse(
                Some("127.0.0.1:4433".into()),
                Some("c".into()),
                Some("k".into()),
                Some("http://example.com".into()),
                Some("https://127.0.0.1:4433".into()),
                None,
            )
            .is_err()
        );
        assert!(
            parse(
                Some("127.0.0.1:4433".into()),
                Some("c".into()),
                Some("k".into()),
                Some("https://example.com".into()),
                Some("http://127.0.0.1:4433".into()),
                None,
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_non_canonical_and_decorated_origins() {
        for bad in [
            "https://example.com/",
            "https://example.com:443",
            "https://user@example.com",
            "https://example.com?x=1",
            "https://example.com#f",
            "https://example.com/path",
        ] {
            assert!(
                parse(
                    Some("127.0.0.1:1".into()),
                    Some("c".into()),
                    Some("k".into()),
                    Some(bad.into()),
                    Some("https://127.0.0.1:1".into()),
                    None,
                )
                .is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn pin_requires_loopback_endpoint_and_32_byte_sha256() {
        assert!(
            parse(
                Some("0.0.0.0:4433".into()),
                Some("c".into()),
                Some("k".into()),
                Some("https://example.com".into()),
                Some("https://wt.example".into()),
                Some(pin32()),
            )
            .is_err()
        );
        assert!(
            parse(
                Some("127.0.0.1:4433".into()),
                Some("c".into()),
                Some("k".into()),
                Some("http://localhost:5173".into()),
                Some("https://127.0.0.1:4433".into()),
                Some(STANDARD.encode([0u8; 16])),
            )
            .is_err()
        );
        assert!(
            parse(
                Some("127.0.0.1:4433".into()),
                Some("c".into()),
                Some("k".into()),
                Some("http://localhost:5173".into()),
                Some("https://127.0.0.1:4433".into()),
                Some("@@@".into()),
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_malformed_bind() {
        assert!(
            parse(
                Some("not-an-addr".into()),
                Some("c".into()),
                Some("k".into()),
                Some("https://example.com".into()),
                Some("https://wt.example".into()),
                None,
            )
            .is_err()
        );
    }
}

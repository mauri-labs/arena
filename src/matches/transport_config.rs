//! Optional match WebTransport listener configuration from process environment.
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;

const DEFAULT_SHARDS: usize = 1;
const MAX_SHARDS: usize = 32;
const DEFAULT_RCVBUF: usize = 4_194_304;
const MAX_RCVBUF: usize = 16_777_216;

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
    /// Number of UDP listeners; ports are `base + index` for `index < shards`.
    pub shards: usize,
    /// SO_RCVBUF bytes; `0` leaves the OS default.
    pub rcvbuf: usize,
}

impl Config {
    /// Bind address for shard `index` (`index` must be `< self.shards`).
    pub fn bind_at(&self, index: usize) -> SocketAddr {
        let mut addr = self.bind;
        addr.set_port(self.bind.port() + index as u16);
        addr
    }

    /// Advertised HTTPS origin for shard `index` (`index` must be `< self.shards`).
    /// HTTPS port 443 stays implicit; `reqwest::Url` formats IPv6 hosts.
    pub fn endpoint_at(&self, index: usize) -> String {
        let mut url = reqwest::Url::parse(&self.endpoint).expect("endpoint validated at parse");
        let base = url
            .port_or_known_default()
            .expect("https has a known default port");
        url.set_port(Some(base + index as u16))
            .expect("endpoint host is set");
        url.origin().ascii_serialization()
    }
}

/// Read `MAURI_WT_*` variables. All absent disables the feature; anything partial or
/// malformed fails closed.
pub fn read() -> Result<Option<Config>> {
    parse(
        std::env::var("MAURI_WT_BIND").ok(),
        std::env::var("MAURI_WT_CERT").ok(),
        std::env::var("MAURI_WT_KEY").ok(),
        std::env::var("MAURI_WT_ORIGIN").ok(),
        std::env::var("MAURI_WT_ENDPOINT").ok(),
        std::env::var("MAURI_WT_PIN").ok(),
        std::env::var("MAURI_WT_SHARDS").ok(),
        std::env::var("MAURI_WT_RCVBUF").ok(),
    )
}

fn parse(
    bind: Option<String>,
    cert: Option<String>,
    key: Option<String>,
    origin: Option<String>,
    endpoint: Option<String>,
    pin: Option<String>,
    shards: Option<String>,
    rcvbuf: Option<String>,
) -> Result<Option<Config>> {
    let any = bind.is_some()
        || cert.is_some()
        || key.is_some()
        || origin.is_some()
        || endpoint.is_some()
        || pin.is_some()
        || shards.is_some()
        || rcvbuf.is_some();
    if !any {
        return Ok(None);
    }
    let bind = bind
        .context("MAURI_WT_BIND required when WebTransport is configured")?
        .parse::<SocketAddr>()
        .context("MAURI_WT_BIND must be a socket address")?;
    ensure!(bind.port() != 0, "MAURI_WT_BIND requires a fixed port");
    let cert = nonempty(cert, "MAURI_WT_CERT")?;
    let key = nonempty(key, "MAURI_WT_KEY")?;
    let origin = exact_origin(&nonempty(origin, "MAURI_WT_ORIGIN")?, true, "MAURI_WT_ORIGIN")?;
    let endpoint = exact_origin(
        &nonempty(endpoint, "MAURI_WT_ENDPOINT")?,
        false,
        "MAURI_WT_ENDPOINT",
    )?;
    let pin = match pin {
        None => None,
        Some(raw) => {
            ensure!(!raw.is_empty(), "MAURI_WT_PIN must not be empty");
            ensure!(
                loopback_host(&reqwest::Url::parse(&endpoint)?),
                "MAURI_WT_PIN is only allowed for loopback MAURI_WT_ENDPOINT"
            );
            let bytes = STANDARD
                .decode(&raw)
                .context("MAURI_WT_PIN must be standard base64")?;
            ensure!(bytes.len() == 32, "MAURI_WT_PIN must decode to 32 bytes");
            Some(raw)
        }
    };
    let shards = parse_bounded(
        shards,
        "MAURI_WT_SHARDS",
        DEFAULT_SHARDS,
        1..=MAX_SHARDS,
    )?;
    let rcvbuf = parse_bounded(
        rcvbuf,
        "MAURI_WT_RCVBUF",
        DEFAULT_RCVBUF,
        0..=MAX_RCVBUF,
    )?;
    ensure_shard_ports(bind.port(), shards, "MAURI_WT_BIND")?;
    let endpoint_port = reqwest::Url::parse(&endpoint)?
        .port_or_known_default()
        .context("MAURI_WT_ENDPOINT must have a port")?;
    ensure_shard_ports(endpoint_port, shards, "MAURI_WT_ENDPOINT")?;
    Ok(Some(Config {
        bind,
        cert,
        key,
        origin,
        endpoint,
        pin,
        shards,
        rcvbuf,
    }))
}

fn parse_bounded(
    raw: Option<String>,
    name: &str,
    default: usize,
    range: std::ops::RangeInclusive<usize>,
) -> Result<usize> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    let value: usize = raw
        .parse()
        .with_context(|| format!("{name} must be an integer"))?;
    ensure!(
        range.contains(&value),
        "{name} must be {}..={}",
        range.start(),
        range.end()
    );
    Ok(value)
}

fn ensure_shard_ports(base: u16, shards: usize, name: &str) -> Result<()> {
    let last = (base as u32)
        .checked_add((shards - 1) as u32)
        .filter(|&p| p <= u16::MAX as u32);
    ensure!(
        last.is_some(),
        "{name} port {base} plus shards-1 overflows u16"
    );
    Ok(())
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

    fn full(
        bind: &str,
        origin: &str,
        endpoint: &str,
        pin: Option<String>,
        shards: Option<&str>,
        rcvbuf: Option<&str>,
    ) -> Result<Option<Config>> {
        parse(
            Some(bind.into()),
            Some("cert.pem".into()),
            Some("key.pem".into()),
            Some(origin.into()),
            Some(endpoint.into()),
            pin,
            shards.map(str::to_owned),
            rcvbuf.map(str::to_owned),
        )
    }

    #[test]
    fn all_absent_disables() {
        assert!(
            parse(None, None, None, None, None, None, None, None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn partial_fails_closed() {
        assert!(
            parse(
                Some("127.0.0.1:4433".into()),
                None,
                None,
                None,
                None,
                None,
                None,
                None
            )
            .is_err()
        );
        assert!(parse(None, None, None, None, None, Some(pin32()), None, None).is_err());
        assert!(
            parse(
                None,
                None,
                None,
                None,
                None,
                None,
                Some("2".into()),
                None
            )
            .is_err()
        );
        assert!(
            parse(
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Some("0".into())
            )
            .is_err()
        );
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
            None,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(cfg.bind, "0.0.0.0:4433".parse().unwrap());
        assert_eq!(cfg.origin, "https://games.example");
        assert_eq!(cfg.endpoint, "https://wt.example");
        assert!(cfg.pin.is_none());
        assert_eq!(cfg.shards, 1);
        assert_eq!(cfg.rcvbuf, DEFAULT_RCVBUF);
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
            None,
            None,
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
                None,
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
                None,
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
                    None,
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
                None,
                None,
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
                None,
                None,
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
                None,
                None,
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
                None,
                None,
            )
            .is_err()
        );
    }

    #[test]
    fn shards_and_rcvbuf_bounds() {
        let ok = full(
            "127.0.0.1:4433",
            "https://games.example",
            "https://wt.example",
            None,
            Some("32"),
            Some("0"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(ok.shards, 32);
        assert_eq!(ok.rcvbuf, 0);

        let ok = full(
            "127.0.0.1:4433",
            "https://games.example",
            "https://wt.example",
            None,
            Some("1"),
            Some("16777216"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(ok.shards, 1);
        assert_eq!(ok.rcvbuf, MAX_RCVBUF);

        for bad_shards in ["0", "33", "", "x", "-1"] {
            assert!(
                full(
                    "127.0.0.1:4433",
                    "https://games.example",
                    "https://wt.example",
                    None,
                    Some(bad_shards),
                    None,
                )
                .is_err(),
                "{bad_shards}"
            );
        }
        for bad_rcvbuf in ["16777217", "", "x", "-1"] {
            assert!(
                full(
                    "127.0.0.1:4433",
                    "https://games.example",
                    "https://wt.example",
                    None,
                    None,
                    Some(bad_rcvbuf),
                )
                .is_err(),
                "{bad_rcvbuf}"
            );
        }
    }

    #[test]
    fn rejects_port_overflow_for_shards() {
        assert!(
            full(
                "127.0.0.1:65535",
                "https://games.example",
                "https://wt.example",
                None,
                Some("2"),
                None,
            )
            .is_err()
        );
        assert!(
            full(
                "127.0.0.1:4433",
                "https://games.example",
                "https://wt.example:65535",
                None,
                Some("2"),
                None,
            )
            .is_err()
        );
        assert!(
            full(
                "127.0.0.1:65535",
                "https://games.example",
                "https://wt.example:65535",
                None,
                Some("1"),
                None,
            )
            .is_ok()
        );
    }

    #[test]
    fn bind_at_and_endpoint_at_ports() {
        let cfg = full(
            "0.0.0.0:4433",
            "https://games.example",
            "https://wt.example:4433",
            None,
            Some("3"),
            Some("1024"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(cfg.bind_at(0), "0.0.0.0:4433".parse().unwrap());
        assert_eq!(cfg.bind_at(1), "0.0.0.0:4434".parse().unwrap());
        assert_eq!(cfg.bind_at(2), "0.0.0.0:4435".parse().unwrap());
        assert_eq!(cfg.endpoint_at(0), "https://wt.example:4433");
        assert_eq!(cfg.endpoint_at(1), "https://wt.example:4434");
        assert_eq!(cfg.endpoint_at(2), "https://wt.example:4435");
        assert_eq!(cfg.rcvbuf, 1024);
    }

    #[test]
    fn endpoint_at_ipv6_implicit_https_port() {
        let cfg = full(
            "[::1]:443",
            "http://[::1]:5173",
            "https://[::1]",
            Some(pin32()),
            Some("2"),
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(cfg.bind_at(0), "[::1]:443".parse().unwrap());
        assert_eq!(cfg.bind_at(1), "[::1]:444".parse().unwrap());
        assert_eq!(cfg.endpoint_at(0), "https://[::1]");
        assert_eq!(cfg.endpoint_at(1), "https://[::1]:444");
        assert_eq!(cfg.shards, 2);
        assert_eq!(cfg.rcvbuf, DEFAULT_RCVBUF);
    }
}

//! Bounded MessagePack codec for internal HTTP control routes and outbound calls.
use super::Api;
use axum::{
    http::{HeaderMap, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::io::Cursor;

pub(super) const MSGPACK: &str = "application/msgpack";
pub(super) const MAX_BODY: usize = 16 * 1024;

pub(super) fn media_type(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.split(';').next().unwrap_or(v).trim())
}

pub(super) fn require_msgpack(headers: &HeaderMap) -> Result<(), Api> {
    match media_type(headers) {
        Some(MSGPACK) => Ok(()),
        _ => Err(Api(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
        )),
    }
}

pub(super) fn game_listed(env: &str, game: &str) -> bool {
    std::env::var(env)
        .unwrap_or_default()
        .split(',')
        .any(|g| !g.is_empty() && g.trim() == game)
}

/// Decode a single MessagePack value: length-bounded, named maps, no trailing bytes.
/// Structs reject duplicate and unknown fields via serde.
pub(super) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Api> {
    decode_max(bytes, MAX_BODY)
}

pub(super) fn decode_max<T: DeserializeOwned>(bytes: &[u8], max: usize) -> Result<T, Api> {
    if bytes.is_empty() || bytes.len() > max {
        return Err(Api(StatusCode::BAD_REQUEST, "invalid_body"));
    }
    let mut cursor = Cursor::new(bytes);
    let value = rmp_serde::from_read(&mut cursor)
        .map_err(|_| Api(StatusCode::BAD_REQUEST, "invalid_body"))?;
    if cursor.position() as usize != bytes.len() {
        return Err(Api(StatusCode::BAD_REQUEST, "invalid_body"));
    }
    Ok(value)
}

pub(super) fn encode<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, Api> {
    rmp_serde::to_vec_named(value).map_err(|_| Api(StatusCode::INTERNAL_SERVER_ERROR, "encode_failed"))
}

pub(super) fn response<T: Serialize + ?Sized>(status: StatusCode, value: &T) -> Response {
    let body = encode(value).unwrap_or_else(|_| {
        rmp_serde::to_vec_named(&json!({"error":"encode_failed"})).unwrap_or_default()
    });
    (status, [(CONTENT_TYPE, MSGPACK)], body).into_response()
}

pub(super) fn error_response(Api(status, reason): Api) -> Response {
    response(status, &json!({"error": reason}))
}

pub(super) fn ok(value: &Value) -> Response {
    response(StatusCode::OK, value)
}

/// Decode a successful outbound MessagePack body with the same bounds as inbound control.
pub(super) fn decode_response<T: DeserializeOwned>(
    headers: &HeaderMap,
    bytes: &[u8],
) -> Result<T, Api> {
    match media_type(headers) {
        Some(MSGPACK) | None => {}
        Some(_) => {
            return Err(Api(
                StatusCode::SERVICE_UNAVAILABLE,
                "invalid_roster_response",
            ));
        }
    }
    decode_max(bytes, MAX_BODY).map_err(|_| {
        Api(
            StatusCode::SERVICE_UNAVAILABLE,
            "invalid_roster_response",
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize, Serialize, PartialEq)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Sample {
        game_id: String,
        seats: u32,
    }

    #[test]
    fn decode_rejects_empty_trailing_oversize_duplicate_and_unknown() {
        assert!(decode::<Sample>(&[]).is_err());
        assert!(decode::<Sample>(&vec![0; MAX_BODY + 1]).is_err());

        let good = rmp_serde::to_vec_named(&Sample {
            game_id: "g".into(),
            seats: 2,
        })
        .unwrap();
        assert_eq!(
            decode::<Sample>(&good).unwrap(),
            Sample {
                game_id: "g".into(),
                seats: 2
            }
        );

        let mut trailing = good.clone();
        trailing.push(0xc0);
        assert!(decode::<Sample>(&trailing).is_err());

        // Duplicate field: raw map with gameId twice (serde_json collapses keys).
        let dup = [
            0x83u8, 0xa6, b'g', b'a', b'm', b'e', b'I', b'd', 0xa1, b'g', 0xa6, b'g', b'a',
            b'm', b'e', b'I', b'd', 0xa1, b'h', 0xa5, b's', b'e', b'a', b't', b's', 0x02,
        ];
        assert!(decode::<Sample>(&dup).is_err());

        let unknown = rmp_serde::to_vec_named(&json!({"gameId":"g","seats":2,"extra":1})).unwrap();
        assert!(decode::<Sample>(&unknown).is_err());
    }

    #[test]
    fn response_is_msgpack() {
        let res = ok(&json!({"activeMatches":1}));
        assert_eq!(
            res.headers().get(CONTENT_TYPE).unwrap(),
            MSGPACK
        );
    }

    #[test]
    fn require_msgpack_is_strict() {
        let mut h = HeaderMap::new();
        assert!(require_msgpack(&h).is_err());
        h.insert(CONTENT_TYPE, "application/json".parse().unwrap());
        assert!(require_msgpack(&h).is_err());
        h.insert(CONTENT_TYPE, "application/msgpack".parse().unwrap());
        assert!(require_msgpack(&h).is_ok());
        h.insert(
            CONTENT_TYPE,
            "application/msgpack; charset=utf-8".parse().unwrap(),
        );
        assert!(require_msgpack(&h).is_ok());
    }
}

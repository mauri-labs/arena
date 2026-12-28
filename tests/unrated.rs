use arena_wire::{Codec, PROTOBUF};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{collections::HashSet, net::SocketAddr, time::Duration};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::client::IntoClientRequest};

const ORIGIN: &str = "http://localhost:4178";
const RELEASE: &str = "test-build";
const WAIT: Duration = Duration::from_secs(2);

async fn boot() -> SocketAddr {
    let router = mauri_match_service::distributed::router(ORIGIN, RELEASE).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    addr
}

async fn post(
    addr: SocketAddr,
    count: usize,
    origin: Option<&str>,
    release: &str,
) -> reqwest::Response {
    let mut req = reqwest::Client::new().post(format!("http://{addr}/unrated/{release}/{count}"));
    if let Some(origin) = origin {
        req = req.header("Origin", origin);
    }
    req.send().await.unwrap()
}

fn parse_event(body: &str) -> Value {
    let line = body
        .lines()
        .find(|line| line.starts_with("data:"))
        .expect("sse data");
    assert_eq!(body.matches("data:").count(), 1);
    assert!(!body.contains("invite"));
    assert!(!body.contains("tickets"));
    serde_json::from_str(line.trim_start_matches("data:").trim()).unwrap()
}

async fn wait_match(response: reqwest::Response) -> Value {
    assert!(response.status().is_success());
    assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .unwrap(),
        ORIGIN
    );
    assert!(
        response
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    let mut stream = response.bytes_stream();
    let mut body = String::new();
    while let Some(chunk) = timeout(WAIT, stream.next()).await.unwrap() {
        body.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
    }
    parse_event(&body)
}

async fn admit_duel(addr: SocketAddr, room: &str, ticket: &str) -> (u64, impl Send) {
    let mut req = format!("ws://{addr}/distributed/{RELEASE}/{room}")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert("Origin", ORIGIN.parse().unwrap());
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", PROTOBUF.parse().unwrap());
    let (mut ws, _) = connect_async(req).await.unwrap();
    let mut codec = Codec::default();
    let auth = codec
        .encode(&json!({"type":"auth","ticket":ticket,"protocol":1}))
        .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(auth.into()))
        .await
        .unwrap();
    let hello = match timeout(WAIT, ws.next()).await.unwrap().unwrap().unwrap() {
        tokio_tungstenite::tungstenite::Message::Binary(bytes) => codec.decode(&bytes).unwrap(),
        other => panic!("expected protobuf binary, got {other:?}"),
    };
    assert_eq!(hello["type"], "schema");
    let assigned = match timeout(WAIT, ws.next()).await.unwrap().unwrap().unwrap() {
        tokio_tungstenite::tungstenite::Message::Binary(bytes) => codec.decode(&bytes).unwrap(),
        other => panic!("expected protobuf binary, got {other:?}"),
    };
    (assigned["seat"].as_u64().unwrap(), ws)
}

async fn admit_grid(addr: SocketAddr, room: &str, ticket: &str) -> u64 {
    let mut req = format!("ws://{addr}/grid/{RELEASE}/{room}")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert("Origin", ORIGIN.parse().unwrap());
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", PROTOBUF.parse().unwrap());
    let (mut ws, _) = connect_async(req).await.unwrap();
    let mut codec = Codec::default();
    let auth = codec
        .encode(&json!({"type":"auth","ticket":ticket,"protocol":1}))
        .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(auth.into()))
        .await
        .unwrap();
    let hello = match timeout(WAIT, ws.next()).await.unwrap().unwrap().unwrap() {
        tokio_tungstenite::tungstenite::Message::Binary(bytes) => codec.decode(&bytes).unwrap(),
        other => panic!("expected protobuf binary, got {other:?}"),
    };
    assert_eq!(hello["type"], "schema");
    assert_eq!(hello["matchId"], room);
    let assigned = match timeout(WAIT, ws.next()).await.unwrap().unwrap().unwrap() {
        tokio_tungstenite::tungstenite::Message::Binary(bytes) => codec.decode(&bytes).unwrap(),
        other => panic!("expected protobuf binary, got {other:?}"),
    };
    assert!(assigned["signal"].as_str().unwrap().starts_with("seat:"));
    assigned["seat"].as_u64().unwrap()
}

#[tokio::test]
async fn count_origin_and_release_are_checked() {
    let addr = boot().await;
    assert_eq!(post(addr, 2, None, RELEASE).await.status(), 403);
    assert_eq!(
        post(addr, 2, Some("http://evil.example"), RELEASE)
            .await
            .status(),
        403
    );
    assert_eq!(
        post(addr, 2, Some(ORIGIN), "other-build").await.status(),
        403
    );
    for count in [0, 1, 9, 16] {
        assert_eq!(post(addr, count, Some(ORIGIN), RELEASE).await.status(), 400);
    }
}

#[tokio::test]
async fn two_waiters_receive_only_their_own_duel_admission() {
    let addr = boot().await;
    let first = tokio::spawn({
        let addr = addr;
        async move { wait_match(post(addr, 2, Some(ORIGIN), RELEASE).await).await }
    });
    let second = wait_match(post(addr, 2, Some(ORIGIN), RELEASE).await).await;
    let first = first.await.unwrap();
    assert_eq!(first["room"], second["room"]);
    assert_ne!(first["ticket"], second["ticket"]);
    assert_eq!(first.as_object().unwrap().len(), 2);
    assert_eq!(second.as_object().unwrap().len(), 2);
    let room = first["room"].as_str().unwrap();
    let [(a, _first), (b, _second)] = [
        admit_duel(addr, room, first["ticket"].as_str().unwrap()).await,
        admit_duel(addr, room, second["ticket"].as_str().unwrap()).await,
    ];
    assert_eq!(HashSet::from([a, b]), HashSet::from([0, 1]));
}

#[tokio::test]
async fn grid_counts_admit_each_matched_ticket() {
    let addr = boot().await;
    for count in [3usize, 8] {
        let mut joins = Vec::new();
        for _ in 0..count {
            joins.push(tokio::spawn({
                let addr = addr;
                async move { wait_match(post(addr, count, Some(ORIGIN), RELEASE).await).await }
            }));
        }
        let mut tickets = HashSet::new();
        let mut seats = HashSet::new();
        let mut room = None;
        for join in joins {
            let admission = join.await.unwrap();
            assert_eq!(admission.as_object().unwrap().len(), 2);
            if let Some(id) = &room {
                assert_eq!(admission["room"], *id);
            } else {
                room = Some(admission["room"].clone());
            }
            assert!(tickets.insert(admission["ticket"].as_str().unwrap().to_string()));
            seats.insert(
                admit_grid(
                    addr,
                    admission["room"].as_str().unwrap(),
                    admission["ticket"].as_str().unwrap(),
                )
                .await,
            );
        }
        assert_eq!(tickets.len(), count);
        assert_eq!(seats, (0..count as u64).collect());
    }
}

#[tokio::test]
async fn disconnect_cancels_waiter_without_orphaning_the_queue() {
    let addr = boot().await;
    let abandoned = post(addr, 2, Some(ORIGIN), RELEASE).await;
    assert!(abandoned.status().is_success());
    drop(abandoned.bytes_stream());
    tokio::time::sleep(Duration::from_millis(80)).await;

    let lone = post(addr, 2, Some(ORIGIN), RELEASE).await;
    assert!(lone.status().is_success());
    let mut pending = lone.bytes_stream();
    assert!(
        timeout(Duration::from_millis(200), pending.next())
            .await
            .is_err()
    );
    drop(pending);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let other = post(addr, 3, Some(ORIGIN), RELEASE).await;
    assert!(other.status().is_success());
    let mut other_pending = other.bytes_stream();
    assert!(
        timeout(Duration::from_millis(200), other_pending.next())
            .await
            .is_err()
    );
    drop(other_pending);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let first = tokio::spawn({
        let addr = addr;
        async move { wait_match(post(addr, 2, Some(ORIGIN), RELEASE).await).await }
    });
    let second = wait_match(post(addr, 2, Some(ORIGIN), RELEASE).await).await;
    let first = first.await.unwrap();
    assert_eq!(first["room"], second["room"]);
    let _socket = admit_duel(
        addr,
        first["room"].as_str().unwrap(),
        first["ticket"].as_str().unwrap(),
    )
    .await;
    admit_duel(
        addr,
        second["room"].as_str().unwrap(),
        second["ticket"].as_str().unwrap(),
    )
    .await;
}

use arena_wire::{Codec, PROTOBUF};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{net::SocketAddr, time::Duration};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

const ORIGIN: &str = "http://localhost:4178";
const RELEASE: &str = "test-build";
const WAIT: Duration = Duration::from_secs(2);
type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

struct Seat {
    ws: Ws,
    codec: Codec,
    id: String,
    seat: u64,
}

fn wire_schema() -> Value {
    json!({"Input":{"steer":[1,"sint32"],"gas":[2,"sint32"],"brake":[3,"uint32"],"hand":[4,"uint32"]},"View":{"a":[1,"Input"],"b":[2,"Input"]},"Result":{}})
}

fn idle() -> Value {
    json!({"steer":0,"gas":0,"brake":0,"hand":0})
}

fn coast() -> Value {
    json!({"steer":0,"gas":0,"brake":1000,"hand":0})
}

async fn boot() -> SocketAddr {
    let router = mauri_match_service::distributed::router(ORIGIN, RELEASE).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    addr
}

async fn post(addr: SocketAddr, origin: Option<&str>) -> reqwest::Response {
    let mut req = reqwest::Client::new().post(format!("http://{addr}/distributed/{RELEASE}"));
    if let Some(origin) = origin {
        req = req.header("Origin", origin);
    }
    req.send().await.unwrap()
}

async fn open_ws(
    addr: SocketAddr,
    room: &str,
    origin: &str,
    proto: &str,
) -> Result<Ws, tokio_tungstenite::tungstenite::Error> {
    let mut req = format!("ws://{addr}/distributed/{RELEASE}/{room}")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert("Origin", origin.parse().unwrap());
    if !proto.is_empty() {
        req.headers_mut()
            .insert("Sec-WebSocket-Protocol", proto.parse().unwrap());
    }
    connect_async(req).await.map(|(ws, _)| ws)
}

async fn send_raw(ws: &mut Ws, codec: &mut Codec, frame: Value) {
    let bytes = codec.encode(&frame).unwrap();
    timeout(WAIT, ws.send(Message::Binary(bytes.into())))
        .await
        .unwrap()
        .unwrap();
}

async fn recv_raw(ws: &mut Ws, codec: &mut Codec) -> Value {
    match timeout(WAIT, ws.next()).await.unwrap().unwrap().unwrap() {
        Message::Binary(bytes) => codec.decode(&bytes).unwrap(),
        other => panic!("expected protobuf binary, got {other:?}"),
    }
}

async fn closed(ws: &mut Ws) {
    match timeout(WAIT, ws.next()).await {
        Ok(None) | Ok(Some(Ok(Message::Close(_)))) | Ok(Some(Err(_))) => {}
        other => panic!("expected abort, got {other:?}"),
    }
}

async fn admit(addr: SocketAddr, room: &str, ticket: &str) -> Seat {
    let mut ws = open_ws(addr, room, ORIGIN, PROTOBUF).await.unwrap();
    let mut codec = Codec::default();
    send_raw(
        &mut ws,
        &mut codec,
        json!({"type":"auth","ticket":ticket,"protocol":1}),
    )
    .await;
    let hello = recv_raw(&mut ws, &mut codec).await;
    assert_eq!(hello["type"], "schema");
    assert_eq!(hello["matchId"], room);
    assert_eq!(hello["release"], RELEASE);
    assert_eq!(hello["wireSchema"], wire_schema());
    let assigned = recv_raw(&mut ws, &mut codec).await;
    assert_eq!(assigned["type"], "signal");
    assert_eq!(assigned["signal"], "seat");
    Seat {
        ws,
        codec,
        id: room.into(),
        seat: assigned["seat"].as_u64().unwrap(),
    }
}

async fn send(seat: &mut Seat, mut frame: Value) {
    frame["matchId"] = json!(seat.id);
    send_raw(&mut seat.ws, &mut seat.codec, frame).await;
}

async fn recv(seat: &mut Seat) -> Value {
    recv_raw(&mut seat.ws, &mut seat.codec).await
}

async fn denied(addr: SocketAddr, room: &str, ticket: &str) {
    let mut ws = open_ws(addr, room, ORIGIN, PROTOBUF).await.unwrap();
    let mut codec = Codec::default();
    send_raw(
        &mut ws,
        &mut codec,
        json!({"type":"auth","ticket":ticket,"protocol":1}),
    )
    .await;
    closed(&mut ws).await;
}

fn same(a: &Value, b: &Value) {
    for key in ["type", "signal", "seat", "seq", "tick", "payload", "view"] {
        assert_eq!(a.get(key), b.get(key), "{key}");
    }
}

async fn pair(addr: SocketAddr) -> (Seat, Seat) {
    let created = post(addr, Some(ORIGIN)).await;
    assert!(created.status().is_success());
    let room: Value = created.json().await.unwrap();
    let id = room["room"].as_str().unwrap().to_string();
    let ticket = room["ticket"].as_str().unwrap().to_string();
    let invite = room["invite"].as_str().unwrap().to_string();
    let a = admit(addr, &id, &ticket).await;
    let b = admit(addr, &id, &invite).await;
    assert_eq!(a.seat, 0);
    assert_eq!(b.seat, 1);
    (a, b)
}

async fn expect_host(a: &mut Seat, b: &mut Seat, seat: u64, seq: u64, tick: u64) {
    let host_a = recv(a).await;
    let host_b = recv(b).await;
    same(&host_a, &host_b);
    assert_eq!(host_a["type"], "signal");
    assert_eq!(host_a["signal"], "host");
    assert_eq!(host_a["seat"], seat);
    assert_eq!(host_a["seq"], seq);
    assert_eq!(host_a["tick"], tick);
}

async fn expect_signal(a: &mut Seat, b: &mut Seat, signal: &str) {
    let left = recv(a).await;
    let right = recv(b).await;
    same(&left, &right);
    assert_eq!(left["type"], "signal");
    assert_eq!(left["signal"], signal);
}

async fn start_race(a: &mut Seat, b: &mut Seat, ready: &str) {
    send(a, json!({"type":"signal","signal": ready})).await;
    send(b, json!({"type":"signal","signal": ready})).await;
    expect_host(a, b, 0, 1, 0).await;
    if ready == "ready-direct" {
        expect_signal(a, b, "direct").await;
    }
}

async fn start_peer(a: &mut Seat, b: &mut Seat) {
    start_race(a, b, "ready-direct").await;
    send(a, json!({"type":"signal","signal":"linked"})).await;
    send(b, json!({"type":"signal","signal":"linked"})).await;
    let peer_a = recv(a).await;
    let peer_b = recv(b).await;
    same(&peer_a, &peer_b);
    assert_eq!(peer_a["type"], "signal");
    assert_eq!(peer_a["signal"], "peer");
    assert_eq!(peer_a["seq"], 1);
    assert_eq!(peer_a["tick"], 0);
}

#[tokio::test]
async fn distributed_lockstep_over_protobuf_ws() {
    let addr = boot().await;
    assert_eq!(post(addr, None).await.status(), 403);
    assert_eq!(post(addr, Some("http://evil.example")).await.status(), 403);
    let created = post(addr, Some(ORIGIN)).await;
    assert!(created.status().is_success());
    let room: Value = created.json().await.unwrap();
    let id = room["room"].as_str().unwrap();
    let ticket = room["ticket"].as_str().unwrap();
    let invite = room["invite"].as_str().unwrap();
    let dummy = "00000000-0000-4000-8000-000000000001";
    assert!(
        open_ws(addr, dummy, "http://evil.example", PROTOBUF)
            .await
            .is_err()
    );
    assert!(open_ws(addr, dummy, ORIGIN, "arena.json.v1").await.is_err());
    denied(addr, id, "not-a-ticket").await;
    let mut a = admit(addr, id, ticket).await;
    assert_eq!(a.seat, 0);
    denied(addr, id, ticket).await;
    let mut b = admit(addr, id, invite).await;
    assert_eq!(b.seat, 1);
    denied(addr, id, invite).await;
    send(&mut a, json!({"type":"signal","signal":"ready"})).await;
    send(&mut b, json!({"type":"signal","signal":"ready"})).await;
    let host_a = recv(&mut a).await;
    let host_b = recv(&mut b).await;
    same(&host_a, &host_b);
    assert_eq!(host_a["signal"], "host");
    assert_eq!(host_a["seat"], 0);
    assert_eq!(host_a["seq"], 1);
    assert_eq!(host_a["tick"], 0);
    let drive = json!({"steer":-250,"gas":400,"brake":0,"hand":0});
    send(&mut a, json!({"type":"input","seq":1,"payload":drive})).await;
    let in_a = recv(&mut a).await;
    let in_b = recv(&mut b).await;
    same(&in_a, &in_b);
    assert_eq!(in_a["type"], "input");
    assert_eq!(in_a["seat"], 0);
    assert_eq!(in_a["seq"], 1);
    assert_eq!(in_a["payload"], drive);
    send(&mut b, json!({"type":"input","seq":1,"payload":idle()})).await;
    same(&recv(&mut a).await, &recv(&mut b).await);
    let view = json!({"a":drive,"b":idle()});
    send(&mut a, json!({"type":"state","seq":1,"tick":1,"view":view})).await;
    let st_a = recv(&mut a).await;
    let st_b = recv(&mut b).await;
    same(&st_a, &st_b);
    assert_eq!(st_a["type"], "state");
    assert_eq!(st_a["seq"], 1);
    assert_eq!(st_a["tick"], 1);
    assert_eq!(st_a["view"], view);
    let mut simulated = st_a["view"].clone();
    send(&mut a, json!({"type":"signal","signal":"yield"})).await;
    let next_a = recv(&mut a).await;
    let next_b = recv(&mut b).await;
    same(&next_a, &next_b);
    assert_eq!(next_a["signal"], "host");
    assert_eq!(next_a["seat"], 1);
    assert_eq!(next_a["seq"], 2);
    assert_eq!(next_a["tick"], 1);
    send(
        &mut a,
        json!({"type":"state","seq":1,"tick":2,"view":{"a":drive,"b":idle()}}),
    )
    .await;
    send(
        &mut b,
        json!({"type":"state","seq":2,"tick":2,"view":simulated.clone()}),
    )
    .await;
    let live_a = recv(&mut a).await;
    let live_b = recv(&mut b).await;
    same(&live_a, &live_b);
    assert_eq!(live_a["seq"], 2);
    assert_eq!(live_a["tick"], 2);
    simulated = live_a["view"].clone();
    assert_eq!(simulated, view);
    // After yield seat 1 is the retained driver. Losing the nonhost keeps
    // that authority and coasts the gone seat on the following tick.
    a.ws.close(None).await.unwrap();
    let departed = recv(&mut b).await;
    assert_eq!(departed["type"], "signal");
    assert_eq!(departed["signal"], "departed");
    assert_eq!(departed["seat"], 0);
    assert_eq!(departed["tick"], 2);
    let retired = json!({"a": coast(), "b": idle()});
    send(
        &mut b,
        json!({"type":"state","seq":2,"tick":3,"view": retired.clone()}),
    )
    .await;
    let step = recv(&mut b).await;
    assert_eq!(step["type"], "state");
    assert_eq!(step["seq"], 2);
    assert_eq!(step["tick"], 3);
    assert_eq!(step["view"], retired);
}

#[tokio::test]
async fn both_finished_release_the_room_and_restart_rejects_old_invites() {
    let addr = boot().await;
    let room: Value = post(addr, Some(ORIGIN)).await.json().await.unwrap();
    let id = room["room"].as_str().unwrap();
    let ticket = room["ticket"].as_str().unwrap();
    let invite = room["invite"].as_str().unwrap();
    let mut a = admit(addr, id, ticket).await;
    send(&mut a, json!({"type":"signal","signal":"ready"})).await;
    // A different registry cannot redeem a valid ticket from the old process.
    denied(boot().await, id, invite).await;
    let mut b = admit(addr, id, invite).await;
    send(&mut b, json!({"type":"signal","signal":"ready"})).await;
    same(&recv(&mut a).await, &recv(&mut b).await);
    send(&mut a, json!({"type":"signal","signal":"finished"})).await;
    // The first completion still permits in-flight steps while the second
    // renderer catches up.
    send(
        &mut a,
        json!({"type":"state","seq":1,"tick":1,"view":{"a":idle(),"b":idle()}}),
    )
    .await;
    same(&recv(&mut a).await, &recv(&mut b).await);
    send(&mut b, json!({"type":"signal","signal":"finished"})).await;
    closed(&mut a.ws).await;
    closed(&mut b.ws).await;
    denied(addr, id, invite).await;
}

#[tokio::test]
async fn both_ready_direct_exchange_rtc_then_relay_closes_the_peer_route() {
    let addr = boot().await;
    let offer = "rtc:offer:v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\n";
    let answer = "rtc:answer:v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\n";
    for relay_from in [0, 1] {
        let (mut a, mut b) = pair(addr).await;
        start_race(&mut a, &mut b, "ready-direct").await;
        send(&mut a, json!({"type":"signal","signal": offer})).await;
        let heard = recv(&mut b).await;
        assert_eq!(heard["type"], "signal");
        assert_eq!(heard["signal"], offer);
        send(&mut b, json!({"type":"signal","signal": answer})).await;
        let reply = recv(&mut a).await;
        assert_eq!(reply["type"], "signal");
        assert_eq!(reply["signal"], answer);
        if relay_from == 0 {
            send(&mut a, json!({"type":"signal","signal":"relay"})).await;
        } else {
            send(&mut b, json!({"type":"signal","signal":"relay"})).await;
        }
        expect_signal(&mut a, &mut b, "relay").await;
        send(&mut a, json!({"type":"signal","signal": offer})).await;
        send(&mut a, json!({"type":"input","seq":1,"payload":idle()})).await;
        let in_a = recv(&mut a).await;
        let in_b = recv(&mut b).await;
        same(&in_a, &in_b);
        assert_eq!(in_a["type"], "input");
        assert_eq!(in_a["seat"], 0);
        assert_eq!(in_a["seq"], 1);
    }
}

#[tokio::test]
async fn one_ready_direct_with_ordinary_ready_receives_host_only() {
    let addr = boot().await;
    for (left, right) in [("ready-direct", "ready"), ("ready", "ready-direct")] {
        let (mut a, mut b) = pair(addr).await;
        send(&mut a, json!({"type":"signal","signal": left})).await;
        send(&mut b, json!({"type":"signal","signal": right})).await;
        expect_host(&mut a, &mut b, 0, 1, 0).await;
        send(&mut a, json!({"type":"input","seq":1,"payload":idle()})).await;
        let in_a = recv(&mut a).await;
        let in_b = recv(&mut b).await;
        same(&in_a, &in_b);
        assert_eq!(in_a["type"], "input");
        send(&mut a, json!({"type":"signal","signal":"rtc:offer:v=0"})).await;
        send(&mut b, json!({"type":"signal","signal":"rtc:answer:v=0"})).await;
        send(&mut b, json!({"type":"input","seq":1,"payload":idle()})).await;
        let next_a = recv(&mut a).await;
        let next_b = recv(&mut b).await;
        same(&next_a, &next_b);
        assert_eq!(next_a["type"], "input");
        assert_eq!(next_a["seat"], 1);
    }
}

#[tokio::test]
async fn host_disconnect_promotes_survivor_and_coasts_the_lost_driver() {
    let addr = boot().await;
    for ready in ["ready", "ready-direct"] {
        let (mut a, mut b) = pair(addr).await;
        start_race(&mut a, &mut b, ready).await;
        let drive = json!({"steer":-250,"gas":400,"brake":0,"hand":0});
        send(
            &mut a,
            json!({"type":"input","seq":1,"payload":drive.clone()}),
        )
        .await;
        same(&recv(&mut a).await, &recv(&mut b).await);
        send(&mut b, json!({"type":"input","seq":1,"payload":idle()})).await;
        same(&recv(&mut a).await, &recv(&mut b).await);
        send(
            &mut a,
            json!({"type":"state","seq":1,"tick":1,"view":{"a": drive, "b": idle()}}),
        )
        .await;
        same(&recv(&mut a).await, &recv(&mut b).await);
        a.ws.close(None).await.unwrap();
        let departed = recv(&mut b).await;
        assert_eq!(departed["type"], "signal");
        assert_eq!(departed["signal"], "departed");
        assert_eq!(departed["seat"], 0);
        assert_eq!(departed["tick"], 1);
        let host = recv(&mut b).await;
        assert_eq!(host["type"], "signal");
        assert_eq!(host["signal"], "host");
        assert_eq!(host["seat"], 1);
        assert_eq!(host["seq"], 2);
        assert_eq!(host["tick"], 1);
        let retired = json!({"a": coast(), "b": idle()});
        send(
            &mut b,
            json!({"type":"state","seq":2,"tick":2,"view": retired.clone()}),
        )
        .await;
        let step = recv(&mut b).await;
        assert_eq!(step["type"], "state");
        assert_eq!(step["seq"], 2);
        assert_eq!(step["tick"], 2);
        assert_eq!(step["view"], retired);
    }
}

#[tokio::test]
async fn nonhost_disconnect_keeps_authority_and_coasts_seat_one() {
    let addr = boot().await;
    for ready in ["ready", "ready-direct"] {
        let (mut a, mut b) = pair(addr).await;
        start_race(&mut a, &mut b, ready).await;
        let drive = json!({"steer":-250,"gas":400,"brake":0,"hand":0});
        send(
            &mut a,
            json!({"type":"input","seq":1,"payload":drive.clone()}),
        )
        .await;
        same(&recv(&mut a).await, &recv(&mut b).await);
        send(&mut b, json!({"type":"input","seq":1,"payload":idle()})).await;
        same(&recv(&mut a).await, &recv(&mut b).await);
        send(
            &mut a,
            json!({"type":"state","seq":1,"tick":1,"view":{"a":drive,"b":idle()}}),
        )
        .await;
        same(&recv(&mut a).await, &recv(&mut b).await);
        b.ws.close(None).await.unwrap();
        let departed = recv(&mut a).await;
        assert_eq!(departed["type"], "signal");
        assert_eq!(departed["signal"], "departed");
        assert_eq!(departed["seat"], 1);
        assert_eq!(departed["tick"], 1);
        let retired = json!({"a": drive, "b": coast()});
        send(
            &mut a,
            json!({"type":"state","seq":1,"tick":2,"view": retired.clone()}),
        )
        .await;
        let step = recv(&mut a).await;
        assert_eq!(step["type"], "state");
        assert_eq!(step["seq"], 1);
        assert_eq!(step["tick"], 2);
        assert_eq!(step["view"], retired);
    }
}

#[tokio::test]
async fn unchanged_pair_is_compact_and_a_silent_host_expires() {
    let addr = boot().await;
    let (mut a, mut b) = pair(addr).await;
    send(&mut a, json!({"type":"signal","signal":"ready"})).await;
    send(&mut b, json!({"type":"signal","signal":"ready"})).await;
    expect_host(&mut a, &mut b, 0, 1, 0).await;
    for tick in 1..=2 {
        send(
            &mut a,
            json!({"type":"state","seq":1,"tick":tick,"view":{"a":idle(),"b":idle()}}),
        )
        .await;
        let f = recv(&mut a).await;
        same(&f, &recv(&mut b).await);
        if tick == 1 {
            assert_eq!(f["type"], "state");
        } else {
            assert_eq!(f["signal"], "same");
        }
    }
    // Owner socket remains open without steps. Only its lease expires.
    let frame = timeout(Duration::from_secs(7), b.ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Binary(raw) = frame else {
        panic!("expected departure")
    };
    let f = b.codec.decode(&raw).unwrap();
    assert_eq!(f["signal"], "departed");
    assert_eq!(f["tick"], 2);
    let host = recv(&mut b).await;
    assert_eq!(host["signal"], "host");
    assert_eq!(host["seq"], 2);
    assert_eq!(host["seat"], 1);
    send(
        &mut b,
        json!({"type":"state","seq":2,"tick":3,"view":{"a":idle(),"b":idle()}}),
    )
    .await;
    let next = recv(&mut b).await;
    assert_eq!(next["view"]["a"], coast());
    assert_eq!(next["tick"], 3);
}

#[tokio::test]
async fn linked_peer_handoff_then_relay_accepts_the_next_owner_state() {
    let addr = boot().await;
    let (mut a, mut b) = pair(addr).await;
    start_peer(&mut a, &mut b).await;
    send(
        &mut b,
        json!({"type":"signal","signal":"checkpoint","seq":1,"tick":3}),
    )
    .await;
    assert_eq!(recv(&mut a).await["signal"], "checkpoint");
    send(
        &mut a,
        json!({"type":"signal","signal":"pass","seq":1,"tick":4}),
    )
    .await;
    let pass_a = recv(&mut a).await;
    let pass_b = recv(&mut b).await;
    same(&pass_a, &pass_b);
    assert_eq!(pass_a["type"], "signal");
    assert_eq!(pass_a["signal"], "pass");
    assert_eq!(pass_a["seq"], 1);
    assert_eq!(pass_a["tick"], 4);
    send(
        &mut b,
        json!({"type":"signal","signal":"take","seq":1,"tick":4}),
    )
    .await;
    expect_host(&mut a, &mut b, 1, 2, 4).await;
    send(&mut a, json!({"type":"signal","signal":"relay"})).await;
    let relay_a = recv(&mut a).await;
    let relay_b = recv(&mut b).await;
    same(&relay_a, &relay_b);
    assert_eq!(relay_a["type"], "signal");
    assert_eq!(relay_a["signal"], "relay");
    assert_eq!(relay_a["seq"], 2);
    assert_eq!(relay_a["tick"], 4);
    send(
        &mut b,
        json!({"type":"signal","signal":"resume","seq":2,"tick":4}),
    )
    .await;
    let view = json!({"a": idle(), "b": idle()});
    send(
        &mut b,
        json!({"type":"state","seq":2,"tick":5,"view": view.clone()}),
    )
    .await;
    let st_a = recv(&mut a).await;
    let st_b = recv(&mut b).await;
    same(&st_a, &st_b);
    assert_eq!(st_a["type"], "state");
    assert_eq!(st_a["seq"], 2);
    assert_eq!(st_a["tick"], 5);
    assert_eq!(st_a["view"], view);
}

#[tokio::test]
async fn linked_host_disconnect_emits_solo_to_the_surviving_peer() {
    let addr = boot().await;
    let (mut a, mut b) = pair(addr).await;
    start_peer(&mut a, &mut b).await;
    a.ws.close(None).await.unwrap();
    let solo = recv(&mut b).await;
    assert_eq!(solo["type"], "signal");
    assert_eq!(solo["signal"], "solo");
    assert_eq!(solo["seat"], 0);
}

fn ready_frame(signal: &str, tick: Option<u64>) -> Value {
    match tick {
        Some(tick) => json!({"type":"signal","signal":signal,"tick":tick}),
        None => json!({"type":"signal","signal":signal}),
    }
}

#[tokio::test]
async fn ready_cost_elects_initial_owner_on_both_lanes() {
    let addr = boot().await;
    for ready in ["ready", "ready-direct"] {
        let (mut a, mut b) = pair(addr).await;
        send(&mut a, ready_frame(ready, Some(100))).await;
        send(&mut b, ready_frame(ready, Some(80))).await;
        expect_host(&mut a, &mut b, 1, 1, 0).await;
        if ready == "ready-direct" {
            expect_signal(&mut a, &mut b, "direct").await;
        }

        let (mut a, mut b) = pair(addr).await;
        send(&mut a, ready_frame(ready, Some(40))).await;
        send(&mut b, ready_frame(ready, Some(40))).await;
        expect_host(&mut a, &mut b, 0, 1, 0).await;
        if ready == "ready-direct" {
            expect_signal(&mut a, &mut b, "direct").await;
        }

        let (mut a, mut b) = pair(addr).await;
        send(&mut a, ready_frame(ready, Some(80))).await;
        send(&mut b, ready_frame(ready, None)).await;
        expect_host(&mut a, &mut b, 0, 1, 0).await;
        if ready == "ready-direct" {
            expect_signal(&mut a, &mut b, "direct").await;
        }

        let (mut a, mut b) = pair(addr).await;
        send(&mut b, ready_frame(ready, Some(80))).await;
        send(&mut a, ready_frame(ready, Some(100))).await;
        expect_host(&mut a, &mut b, 1, 1, 0).await;
        if ready == "ready-direct" {
            expect_signal(&mut a, &mut b, "direct").await;
        }

        let (mut a, mut b) = pair(addr).await;
        send(&mut a, ready_frame(ready, None)).await;
        send(&mut b, ready_frame(ready, Some(10))).await;
        expect_host(&mut a, &mut b, 0, 1, 0).await;
        if ready == "ready-direct" {
            expect_signal(&mut a, &mut b, "direct").await;
        }

        let (mut a, mut b) = pair(addr).await;
        send(&mut a, ready_frame(ready, Some(10_001))).await;
        closed(&mut a.ws).await;
        closed(&mut b.ws).await;

        let (mut a, mut b) = pair(addr).await;
        send(&mut a, ready_frame(ready, Some(0))).await;
        closed(&mut a.ws).await;
        closed(&mut b.ws).await;
    }

    let (mut a, mut b) = pair(addr).await;
    send(&mut a, ready_frame("ready-direct", Some(100))).await;
    send(&mut b, ready_frame("ready", Some(80))).await;
    expect_host(&mut a, &mut b, 1, 1, 0).await;
    send(&mut a, json!({"type":"input","seq":1,"payload":idle()})).await;
    let in_a = recv(&mut a).await;
    let in_b = recv(&mut b).await;
    same(&in_a, &in_b);
    assert_eq!(in_a["type"], "input");
}

#[tokio::test]
async fn elected_seat1_hands_off_authority() {
    let addr = boot().await;
    let (mut a, mut b) = pair(addr).await;
    send(&mut a, ready_frame("ready", Some(100))).await;
    send(&mut b, ready_frame("ready", Some(80))).await;
    expect_host(&mut a, &mut b, 1, 1, 0).await;
    send(
        &mut b,
        json!({"type":"state","seq":1,"tick":1,"view":{"a":idle(),"b":idle()}}),
    )
    .await;
    same(&recv(&mut a).await, &recv(&mut b).await);
    send(&mut b, json!({"type":"signal","signal":"yield"})).await;
    expect_host(&mut a, &mut b, 0, 2, 1).await;
    send(
        &mut a,
        json!({"type":"state","seq":2,"tick":2,"view":{"a":idle(),"b":idle()}}),
    )
    .await;
    same(&recv(&mut a).await, &recv(&mut b).await);

    let (mut a, mut b) = pair(addr).await;
    send(&mut a, ready_frame("ready-direct", Some(100))).await;
    send(&mut b, ready_frame("ready-direct", Some(80))).await;
    expect_host(&mut a, &mut b, 1, 1, 0).await;
    expect_signal(&mut a, &mut b, "direct").await;
    send(&mut a, json!({"type":"signal","signal":"linked"})).await;
    send(&mut b, json!({"type":"signal","signal":"linked"})).await;
    let peer_a = recv(&mut a).await;
    let peer_b = recv(&mut b).await;
    same(&peer_a, &peer_b);
    assert_eq!(peer_a["signal"], "peer");
    assert_eq!(peer_a["seq"], 1);
    assert_eq!(peer_a["tick"], 0);
    send(
        &mut a,
        json!({"type":"signal","signal":"checkpoint","seq":1,"tick":3}),
    )
    .await;
    assert_eq!(recv(&mut b).await["signal"], "checkpoint");
    send(
        &mut b,
        json!({"type":"signal","signal":"pass","seq":1,"tick":4}),
    )
    .await;
    same(&recv(&mut a).await, &recv(&mut b).await);
    send(
        &mut a,
        json!({"type":"signal","signal":"take","seq":1,"tick":4}),
    )
    .await;
    expect_host(&mut a, &mut b, 0, 2, 4).await;
}

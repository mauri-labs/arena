//! Optional server-to-server integrations. Endpoints come only from operator configuration.
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use std::{
    collections::BTreeMap,
    io::Cursor,
    sync::OnceLock,
    time::Duration,
};
use uuid::Uuid;

const MSGPACK: &str = "application/msgpack";
const MAX_BODY: usize = 16 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Provider {
    allocate: Option<String>,
    results: Option<String>,
    token: String,
    /// Third-party JSON opt-in. Default is MessagePack.
    #[serde(default)]
    json: bool,
}
static CONFIG: OnceLock<BTreeMap<String, Provider>> = OnceLock::new();
static HTTP: OnceLock<reqwest::Client> = OnceLock::new();

fn provider(game: &str) -> Option<&'static Provider> {
    CONFIG.get()?.get(game)
}
pub fn external(game: &str) -> bool {
    provider(game).is_some_and(|p| p.allocate.is_some())
}
fn parse(raw: &str) -> Result<BTreeMap<String, Provider>> {
    let config: BTreeMap<String, Provider> =
        serde_json::from_str(raw).context("invalid MAURI_PROVIDERS")?;
    for p in config.values() {
        ensure!(
            !p.token.is_empty() && (p.allocate.is_some() ^ p.results.is_some()),
            "choose one provider mode and set a token"
        );
        let url = reqwest::Url::parse(p.allocate.as_ref().or(p.results.as_ref()).unwrap())?;
        ensure!(
            url.scheme() == "https"
                || (url.scheme() == "http"
                    && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))),
            "provider needs HTTPS or loopback"
        );
    }
    Ok(config)
}
fn http() -> &'static reqwest::Client {
    HTTP.get_or_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()
            .expect("provider HTTP client")
    })
}
fn encode_msgpack(value: &Value) -> Result<Vec<u8>> {
    Ok(rmp_serde::to_vec_named(value)?)
}
fn decode_msgpack(bytes: &[u8]) -> Result<Value> {
    ensure!(!bytes.is_empty() && bytes.len() <= MAX_BODY, "invalid provider body");
    let mut cursor = Cursor::new(bytes);
    let value = rmp_serde::from_read(&mut cursor)?;
    ensure!(cursor.position() as usize == bytes.len(), "invalid provider body");
    Ok(value)
}
async fn send_value(
    builder: reqwest::RequestBuilder,
    p: &Provider,
    body: &Value,
) -> Result<reqwest::Response> {
    if p.json {
        Ok(builder.json(body).send().await?)
    } else {
        Ok(builder
            .header(reqwest::header::CONTENT_TYPE, MSGPACK)
            .header(reqwest::header::ACCEPT, MSGPACK)
            .body(encode_msgpack(body)?)
            .send()
            .await?)
    }
}
async fn read_value(response: reqwest::Response, p: &Provider) -> Result<Value> {
    if p.json {
        Ok(response.json().await?)
    } else {
        let bytes = response.bytes().await?;
        decode_msgpack(&bytes)
    }
}
pub async fn allocate(game: &str, id: Uuid, role: usize, seats: i32) -> Result<Value> {
    let p = provider(game).context("unknown provider")?;
    let url = p.allocate.as_ref().context("no allocator")?;
    let response = send_value(
        http()
            .post(url)
            .bearer_auth(&p.token)
            .header("Idempotency-Key", format!("{id}:{role}")),
        p,
        &json!({"game":game,"matchId":id,"role":role,"seats":seats}),
    )
    .await?;
    ensure!(response.status().is_success(), "allocation failed");
    let mut context = read_value(response, p).await?;
    ensure!(
        context.is_object()
            && context["ticket"].as_str().is_some_and(|v| !v.is_empty())
            && context["wsUrl"]
                .as_str()
                .is_some_and(|v| v.starts_with("wss://") || v.starts_with("ws://127.0.0.1:")),
        "invalid seat"
    );
    context["matchId"] = json!(id);
    context["role"] = json!(role);
    context["type"] = json!("dg:context");
    context["version"] = json!(1);
    context["gameId"] = json!(game);
    Ok(context)
}
pub async fn start(db: PgPool) -> Result<()> {
    let config = parse(&std::env::var("MAURI_PROVIDERS").unwrap_or_else(|_| "{}".into()))?;
    let games: Vec<String> = config
        .iter()
        .filter(|(_, p)| p.results.is_some())
        .map(|(g, _)| g.clone())
        .collect();
    CONFIG
        .set(config)
        .map_err(|_| anyhow::anyhow!("providers already initialized"))?;
    if games.is_empty() {
        return Ok(());
    }
    sqlx::raw_sql(include_str!("../sql/providers.sql"))
        .execute(&db)
        .await?;
    let client = http().clone();
    tokio::spawn(async move {
        loop {
            match deliver(&db, &client, &games).await {
                Ok(true) => continue,
                Ok(false) => (),
                Err(_) => tracing::warn!("provider delivery deferred"),
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
    Ok(())
}
async fn deliver(db: &PgPool, http: &reqwest::Client, games: &[String]) -> Result<bool> {
    let row:Option<(Uuid,String,Value)>=sqlx::query_as("WITH due AS (SELECT d.match_id FROM mauri_match.provider_delivery d JOIN mauri_match.match_sessions s ON s.id=d.match_id WHERE s.game_id=ANY($1) AND d.delivered IS NULL AND d.due<=now() ORDER BY d.due LIMIT 1 FOR UPDATE OF d SKIP LOCKED) UPDATE mauri_match.provider_delivery d SET attempts=attempts+1,due=now()+make_interval(secs=>least(3600,10*power(2,least(attempts,9)))::double precision) FROM due,mauri_match.match_sessions s WHERE d.match_id=due.match_id AND s.id=d.match_id RETURNING s.id,s.game_id,s.terminal").bind(games).fetch_optional(db).await?;
    let Some((id, game, body)) = row else {
        return Ok(false);
    };
    let p = provider(&game).context("missing provider")?;
    let response = send_value(
        http
            .post(p.results.as_ref().context("missing endpoint")?)
            .bearer_auth(&p.token)
            .header("Idempotency-Key", id.to_string()),
        p,
        &body,
    )
    .await?;
    ensure!(response.status().is_success(), "provider rejected result");
    sqlx::query("UPDATE mauri_match.provider_delivery SET delivered=now() WHERE match_id=$1")
        .bind(id)
        .execute(db)
        .await?;
    Ok(true)
}
pub async fn enqueue(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: Uuid,
    game: &str,
) -> Result<()> {
    if provider(game).is_some_and(|p| p.results.is_some()) {
        sqlx::query(
            "INSERT INTO mauri_match.provider_delivery(match_id) VALUES($1) ON CONFLICT DO NOTHING",
        )
        .bind(id)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn modes() {
        assert!(
            parse(r#"{"pong":{"token":"test","results":"https://example.org/results"}}"#).is_ok()
        );
        assert!(parse(r#"{"pong":{"token":"test","allocate":"https://example.org","results":"https://example.org"}}"#).is_err());
        assert!(parse(r#"{"pong":{"token":"test","allocate":"http://example.org"}}"#).is_err());
        let with_json =
            parse(r#"{"pong":{"token":"test","results":"https://example.org/results","json":true}}"#)
                .unwrap();
        assert!(with_json["pong"].json);
        let default =
            parse(r#"{"pong":{"token":"test","allocate":"https://example.org/allocate"}}"#).unwrap();
        assert!(!default["pong"].json);
    }

    #[test]
    fn msgpack_roundtrip_rejects_trailing() {
        let body = encode_msgpack(&json!({"role":1})).unwrap();
        assert_eq!(decode_msgpack(&body).unwrap()["role"], 1);
        let mut trailing = body.clone();
        trailing.push(0xc0);
        assert!(decode_msgpack(&trailing).is_err());
        assert!(decode_msgpack(&[]).is_err());
    }
}

#[cfg(test)]
mod integration {
    use super::*;
    use axum::{
        Router,
        body::Bytes,
        http::{HeaderMap, StatusCode, header::CONTENT_TYPE},
        routing::post,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    #[tokio::test]
    async fn allocation_and_retry() -> Result<()> {
        let Ok(url) = std::env::var("MAURI_PROVIDER_EMPTY_TEST_DB") else {
            return Ok(());
        };
        let db = PgPool::connect(&url).await?;
        sqlx::raw_sql("CREATE SCHEMA mauri_match; CREATE TABLE mauri_match.match_sessions(id uuid PRIMARY KEY,game_id text,terminal jsonb)").execute(&db).await?;
        sqlx::raw_sql(include_str!("../sql/providers.sql"))
            .execute(&db)
            .await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let attempts = Arc::new(AtomicUsize::new(0));
        let counter = attempts.clone();
        let app = Router::new()
            .route(
                "/allocate",
                post(|headers: HeaderMap, body: Bytes| async move {
                    assert_eq!(
                        headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some(MSGPACK)
                    );
                    let v = decode_msgpack(&body).unwrap();
                    assert_eq!(v["role"], 1);
                    let out = encode_msgpack(&json!({"ticket":"example","wsUrl":"wss://example.org/game"}))
                        .unwrap();
                    ([(CONTENT_TYPE, MSGPACK)], out)
                }),
            )
            .route(
                "/results",
                post(move |headers: HeaderMap, body: Bytes| async move {
                    assert_eq!(
                        headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                        Some(MSGPACK)
                    );
                    let v = decode_msgpack(&body).unwrap();
                    assert_eq!(headers["idempotency-key"], v["matchId"].as_str().unwrap());
                    if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                        StatusCode::SERVICE_UNAVAILABLE
                    } else {
                        StatusCode::NO_CONTENT
                    }
                }),
            );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        CONFIG.set(parse(&json!({"outside":{"allocate":format!("{base}/allocate"),"token":"test"},"inside":{"results":format!("{base}/results"),"token":"test"}}).to_string())?).ok().unwrap();
        let id = Uuid::new_v4();
        assert_eq!(allocate("outside", id, 1, 2).await?["matchId"], json!(id));
        let mut tx = db.begin().await?;
        sqlx::query("INSERT INTO mauri_match.match_sessions VALUES($1,'inside',$2)")
            .bind(id)
            .bind(json!({"matchId":id}))
            .execute(&mut *tx)
            .await?;
        enqueue(&mut tx, id, "inside").await?;
        tx.commit().await?;
        let games = ["inside".to_string()];
        let client = http();
        assert!(deliver(&db, client, &games).await.is_err());
        assert!(!deliver(&db, client, &games).await?);
        sqlx::query("UPDATE mauri_match.provider_delivery SET due=now()")
            .execute(&db)
            .await?;
        assert!(deliver(&db, client, &games).await?);
        assert!(!deliver(&db, client, &games).await?);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        Ok(())
    }

}

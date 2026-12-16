//! One Codec per ordered WebSocket connection. See docs/wire.md.
mod schema;
use anyhow::{Context, Result, ensure};
use prost::Message;
use schema::Schema;
use serde_json::{Value as V, json};
pub const PROTOBUF: &str = "arena.protobuf.v1";
pub const JSON: &str = "arena.json.v1";
const KINDS: [&str; 11] = [
    "", "auth", "input", "leave", "state", "ack", "finished", "error", "signal", "reaction",
    "schema",
];
pub fn validate(schema: &V) -> Result<()> {
    Schema::parse(schema).map(drop)
}

#[derive(Default)]
pub struct Codec {
    schema: Option<Schema>,
    id: Option<String>,
    round: Option<V>,
}
impl Codec {
    pub fn ready(&self) -> bool {
        self.schema.is_some()
    }
    pub fn encode(&mut self, v: &V) -> Result<Vec<u8>> {
        let kind = KINDS
            .iter()
            .position(|k| v["type"] == *k)
            .context("unknown frame")?;
        ensure!(kind > 0, "unknown frame");
        let mut f = Frame::metadata(v)?;
        f.kind = kind as i32;
        if kind == 10 {
            let schema = Schema::parse(&v["wireSchema"])?;
            self.schema = Some(schema.clone());
            self.id = f.match_id.clone();
            self.round = None;
            f.schema = Some(schema);
        } else if kind != 1 {
            let s = self.schema.as_ref().context("schema required")?;
            if f.match_id == self.id {
                f.match_id = None
            }
            if let Some(x) = v.get("payload") {
                f.payload = Some(s.encode("Input", x)?)
            }
            if let Some(x) = v.get("result") {
                if x.is_null() {
                    f.null_result = Some(true)
                } else {
                    f.result = Some(s.encode("Result", x)?)
                }
            }
            if let Some(x) = v.get("view") {
                let mut view = x.clone();
                if let Some(o) = view.as_object_mut() {
                    o.remove("spectatorView");
                }
                let round = s.split(&mut view);
                f.view = Some(s.encode("View", &view)?);
                if round != self.round {
                    if let Some(r) = &round {
                        f.round = Some(s.encode("Round", r)?)
                    }
                    self.round = round;
                }
            }
        }
        Ok(f.encode_to_vec())
    }
    pub fn decode(&mut self, bytes: &[u8]) -> Result<V> {
        self.read(Frame::decode(bytes)?)
    }
    pub fn decode_client(&mut self, bytes: &[u8]) -> Result<V> {
        let f = Frame::decode(bytes)?;
        ensure!(
            matches!(f.kind, 1 | 2 | 3 | 8 | 9)
                && f.schema.is_none()
                && f.round.is_none()
                && f.view.is_none()
                && f.result.is_none(),
            "invalid client frame"
        );
        self.read(f)
    }
    fn read(&mut self, f: Frame) -> Result<V> {
        ensure!(f.kind > 0, "missing kind");
        let mut v = f.json()?;
        v["type"] = json!(KINDS.get(f.kind as usize).context("unknown frame")?);
        if f.kind == 10 {
            let schema = f.schema.context("missing schema")?.json();
            self.schema = Some(Schema::parse(&schema)?);
            self.id = f.match_id;
            self.round = None;
            v["wireSchema"] = schema;
        } else if f.kind != 1 {
            let s = self.schema.as_ref().context("schema required")?;
            if matches!(f.kind, 4 | 5 | 6 | 8 | 9) && f.match_id.is_none() {
                if let Some(id) = &self.id {
                    v["matchId"] = json!(id)
                }
            }
            if let Some(x) = f.payload {
                v["payload"] = s.decode("Input", &x)?
            }
            if let Some(x) = f.result {
                v["result"] = s.decode("Result", &x)?
            }
            if f.null_result == Some(true) {
                v["result"] = V::Null
            }
            if let Some(x) = f.round {
                self.round = Some(s.decode("Round", &x)?)
            }
            if let Some(x) = f.view {
                let mut view = s.decode("View", &x)?;
                if let Some(r) = self.round.as_ref().and_then(V::as_object) {
                    view.as_object_mut().context("view")?.extend(r.clone())
                }
                v["view"] = view;
            }
        }
        Ok(v)
    }
}
#[derive(Clone, PartialEq, Message)]
struct Frame {
    #[prost(int32, tag = "1")]
    kind: i32,
    #[prost(string, optional, tag = "2")]
    match_id: Option<String>,
    #[prost(string, optional, tag = "3")]
    ticket: Option<String>,
    #[prost(uint32, optional, tag = "4")]
    protocol: Option<u32>,
    #[prost(uint64, optional, tag = "5")]
    seq: Option<u64>,
    #[prost(bytes, optional, tag = "6")]
    payload: Option<Vec<u8>>,
    #[prost(uint64, optional, tag = "7")]
    tick: Option<u64>,
    #[prost(uint64, optional, tag = "8")]
    ack: Option<u64>,
    #[prost(bytes, optional, tag = "9")]
    view: Option<Vec<u8>>,
    #[prost(bytes, optional, tag = "10")]
    result: Option<Vec<u8>>,
    #[prost(string, optional, tag = "11")]
    status: Option<String>,
    #[prost(string, optional, tag = "12")]
    reason: Option<String>,
    #[prost(string, optional, tag = "13")]
    game_id: Option<String>,
    #[prost(string, optional, tag = "14")]
    release: Option<String>,
    #[prost(string, optional, tag = "16")]
    code: Option<String>,
    #[prost(uint64, optional, tag = "17")]
    expected_seq: Option<u64>,
    #[prost(uint32, optional, tag = "18")]
    seat: Option<u32>,
    #[prost(bool, optional, tag = "19")]
    team_only: Option<bool>,
    #[prost(string, optional, tag = "20")]
    signal: Option<String>,
    #[prost(string, optional, tag = "21")]
    emoji: Option<String>,
    #[prost(message, optional, tag = "22")]
    schema: Option<Schema>,
    #[prost(bytes, optional, tag = "23")]
    round: Option<Vec<u8>>,
    #[prost(bool, optional, tag = "24")]
    null_result: Option<bool>,
    #[prost(uint64, optional, tag = "25")]
    processed_ack: Option<u64>,
}
impl Frame {
    fn metadata(v: &V) -> Result<Self> {
        Ok(Self {
            match_id: v
                .get("matchId")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            ticket: v
                .get("ticket")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            protocol: v
                .get("protocol")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            seq: v
                .get("seq")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            tick: v
                .get("tick")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            processed_ack: v
                .get("processedAck")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            ack: v
                .get("ack")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            status: v
                .get("status")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            reason: v
                .get("reason")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            game_id: v
                .get("gameId")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            release: v
                .get("release")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            code: v
                .get("code")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            expected_seq: v
                .get("expectedSeq")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            seat: v
                .get("seat")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            team_only: v
                .get("teamOnly")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            signal: v
                .get("signal")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            emoji: v
                .get("emoji")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?,
            ..Self::default()
        })
    }
    fn json(&self) -> Result<V> {
        let mut v = json!({});
        if let Some(x) = &self.match_id {
            v["matchId"] = json!(x)
        }
        if let Some(x) = &self.ticket {
            v["ticket"] = json!(x)
        }
        if let Some(x) = &self.protocol {
            v["protocol"] = json!(x)
        }
        if let Some(x) = &self.seq {
            v["seq"] = json!(x)
        }
        if let Some(x) = &self.tick {
            v["tick"] = json!(x)
        }
        if let Some(x) = self.processed_ack {
            v["processedAck"] = json!(x);
        }
        if let Some(x) = &self.ack {
            v["ack"] = json!(x)
        }
        if let Some(x) = &self.status {
            v["status"] = json!(x)
        }
        if let Some(x) = &self.reason {
            v["reason"] = json!(x)
        }
        if let Some(x) = &self.game_id {
            v["gameId"] = json!(x)
        }
        if let Some(x) = &self.release {
            v["release"] = json!(x)
        }
        if let Some(x) = &self.code {
            v["code"] = json!(x)
        }
        if let Some(x) = &self.expected_seq {
            v["expectedSeq"] = json!(x)
        }
        if let Some(x) = &self.seat {
            v["seat"] = json!(x)
        }
        if let Some(x) = &self.team_only {
            v["teamOnly"] = json!(x)
        }
        if let Some(x) = &self.signal {
            v["signal"] = json!(x)
        }
        if let Some(x) = &self.emoji {
            v["emoji"] = json!(x)
        }
        Ok(v)
    }
}

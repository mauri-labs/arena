#![cfg_attr(target_family = "wasm", no_std)]
extern crate alloc;
use alloc::{
    string::{String, ToString},
    vec,
    vec::Vec,
};
use dg_match_sdk::{decode, encode, Game, RulesResult, Value};
use serde::{Deserialize, Serialize};
use serde_json::json;

type Tile = [i16; 2];
#[derive(Serialize, Deserialize, Default)]
struct Map {
    title: String,
    width: i16,
    height: i16,
    spawns: [Tile; 2],
    walls: Vec<Tile>,
    beacon: Tile,
}
#[cfg(target_family = "wasm")]
fn load_map() -> RulesResult<Map> {
    let mut fields = serde_json::Map::new();
    for key in ["title", "width", "height", "spawns", "walls", "beacon"] {
        let pointer = alloc::format!("/{key}");
        // Only the gameplay fields are read. Large decorative data stays in host memory.
        let value = dg_match_sdk::read_map(&pointer)?.ok_or("map field missing")?;
        fields.insert(key.into(), value);
    }
    serde_json::from_value(Value::Object(fields)).map_err(|_| "invalid map".into())
}
#[cfg(not(target_family = "wasm"))]
fn load_map() -> RulesResult<Map> {
    serde_json::from_slice(include_bytes!("../maps/harbor.json")).map_err(|_| "invalid map".into())
}
impl Map {
    fn contains(&self, [x, y]: Tile) -> bool {
        x >= 0 && y >= 0 && x < self.width && y < self.height
    }
    fn open(&self, t: Tile) -> bool {
        self.contains(t) && !self.walls.contains(&t)
    }
    fn neighbors([x, y]: Tile) -> [Tile; 4] {
        [[x - 1, y], [x + 1, y], [x, y - 1], [x, y + 1]]
    }
    fn validate(&self) -> RulesResult<()> {
        if !(2..=16).contains(&self.width)
            || !(2..=16).contains(&self.height)
            || self.title.is_empty()
            || self.walls.len() > 256
            || !self.walls.iter().all(|&p| self.contains(p))
            || !self.open(self.beacon)
            || !self
                .spawns
                .iter()
                .all(|&p| self.open(p) && p != self.beacon)
            || self.spawns[0] == self.spawns[1]
        {
            return Err("invalid tutorial map".into());
        }
        let index = |[x, y]: Tile| (y * self.width + x) as usize;
        let mut blocked = [false; 256];
        for &tile in &self.walls {
            blocked[index(tile)] = true;
        }
        let mut reachable = [false; 256];
        reachable[index(self.beacon)] = true;
        let mut queue = vec![self.beacon];
        let mut at = 0;
        while at < queue.len() {
            for tile in Self::neighbors(queue[at]) {
                if self.contains(tile) && !blocked[index(tile)] && !reachable[index(tile)] {
                    reachable[index(tile)] = true;
                    queue.push(tile);
                }
            }
            at += 1;
        }
        if !self.spawns.iter().all(|&tile| reachable[index(tile)]) {
            return Err("beacon unreachable".into());
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, PartialEq, Copy, Clone)]
#[serde(rename_all = "lowercase")]
enum Phase {
    Waiting,
    Live,
    Finished,
}
#[derive(Serialize, Deserialize)]
pub struct Beacon {
    schema: u8,
    id: String,
    #[serde(skip)]
    map: Map,
    pos: [Tile; 2],
    seen: [Vec<Tile>; 2],
    online: [bool; 2],
    turn: usize,
    phase: Phase,
    winner: Option<usize>,
    reason: Option<String>,
    moves: u32,
    #[serde(default)]
    pass_at: Option<u64>,
}
impl Beacon {
    fn end(&mut self, reason: &str, winner: Option<usize>) {
        if self.phase != Phase::Finished {
            self.phase = Phase::Finished;
            self.winner = winner;
            self.reason = Some(reason.into());
        }
    }
    fn step(&mut self, seat: usize, payload: &Value) {
        if self.phase != Phase::Live
            || self.turn != seat
            || !self.online[seat]
            || payload["type"] != "step"
        {
            return;
        }
        let [x, y] = self.pos[seat];
        let to = match payload["direction"].as_str() {
            Some("north") => [x, y - 1],
            Some("south") => [x, y + 1],
            Some("west") => [x - 1, y],
            Some("east") => [x + 1, y],
            _ => return,
        };
        if !self.map.open(to) {
            return;
        }
        self.pos[seat] = to;
        if !self.seen[seat].contains(&to) {
            self.seen[seat].push(to)
        }
        self.moves = self.moves.saturating_add(1);
        if to == self.map.beacon {
            self.end("beacon", Some(seat))
        } else {
            self.turn = 1 - seat;
        }
    }
    fn validate(&self) -> RulesResult<()> {
        self.map.validate()?;
        if self.schema != 1
            || self.turn > 1
            || self.winner.is_some_and(|i| i > 1)
            || !self.pos.iter().all(|&p| self.map.open(p))
            || self
                .seen
                .iter()
                .any(|seen| seen.len() > 256 || !seen.iter().all(|&p| self.map.open(p)))
        {
            return Err("invalid map checkpoint".into());
        }
        Ok(())
    }
}
impl Game for Beacon {
    fn start(config: Value) -> RulesResult<Self> {
        if config["players"].as_u64() != Some(2) {
            return Err("two seats required".into());
        }
        let id = config["matchId"]
            .as_str()
            .ok_or("matchId required")?
            .to_string();
        let map = load_map()?;
        map.validate()?;
        let pos = map.spawns;
        Ok(Self {
            schema: 1,
            id,
            map,
            pos,
            seen: [vec![pos[0]], vec![pos[1]]],
            online: [false; 2],
            turn: 0,
            phase: Phase::Waiting,
            winner: None,
            reason: None,
            moves: 0,
            pass_at: None,
        })
    }
    fn advance(&mut self, now: u64, _dt: u32, events: &[Value]) -> RulesResult<Option<Value>> {
        let done = self.phase == Phase::Finished;
        for event in events {
            let seat = event["seat"]
                .as_u64()
                .filter(|&s| s < 2)
                .map(|s| s as usize);
            match (event["type"].as_str(), seat) {
                (Some("presence"), Some(i)) => {
                    if let Some(online) = event["online"].as_bool() {
                        self.online[i] = online;
                        if self.phase == Phase::Waiting && self.online == [true, true] {
                            self.phase = Phase::Live
                        }
                    }
                }
                (Some("input"), Some(i))
                    if self.phase == Phase::Live
                        && i == self.turn
                        && event["payload"]["type"] == "passAfter" =>
                {
                    self.pass_at = Some(now.saturating_add(250))
                }
                (Some("timer"), _) if self.pass_at.is_some_and(|at| now >= at) => {
                    self.turn = 1 - self.turn;
                    self.pass_at = None;
                    return Ok(Some(dg_match_sdk::mechanics::schedule(false, None)));
                }
                (Some("input"), Some(i)) => {
                    let old = self.turn;
                    self.step(i, &event["payload"]);
                    if self.turn != old {
                        self.pass_at = None;
                    }
                }
                (Some("leave"), Some(_)) => self.end("left", None),
                (Some("abandon"), _) => self.end("abandoned", None),
                _ => {}
            }
        }
        Ok(if !done && self.phase == Phase::Finished {
            Some(json!({"winner":self.winner,"moves":self.moves,"reason":self.reason}))
        } else {
            self.pass_at
                .map(|at| dg_match_sdk::mechanics::schedule(false, Some(at)))
        })
    }
    fn view(&self, seat: u32) -> RulesResult<Value> {
        let i = usize::try_from(seat).map_err(|_| "invalid seat")?;
        if i >= 2 {
            return Err("invalid seat".into());
        }
        let here = self.pos[i];
        let distance = (here[0] - self.map.beacon[0]).abs() + (here[1] - self.map.beacon[1]).abs();
        let signal = if distance == 0 {
            "found"
        } else if distance <= 2 {
            "near"
        } else {
            "far"
        };
        Ok(
            json!({"spectatorView":{"turn":self.turn,"moves":self.moves},"type":"map-view","matchId":self.id,"phase":self.phase,"seat":seat,"online":self.online,
            "map":{"title":self.map.title,"width":self.map.width,"height":self.map.height,"walls":self.map.walls},
            "position":here,"visited":self.seen[i],"signal":signal,"turn":self.turn,"moves":self.moves,
            "winner":self.winner,"reason":self.reason}),
        )
    }
    fn save(&self) -> RulesResult<Vec<u8>> {
        encode(self)
    }
    fn restore(bytes: &[u8]) -> RulesResult<Self> {
        let mut s: Self = decode(bytes)?;
        s.map = load_map()?;
        s.validate()?;
        Ok(s)
    }
}
dg_match_sdk::export_rules!(Beacon);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_authored_maps_have_reachable_beacons() {
        for bytes in [
            &include_bytes!("../maps/harbor.json")[..],
            &include_bytes!("../maps/garden.json")[..],
        ] {
            let level: Map = serde_json::from_slice(bytes).unwrap();
            level.validate().unwrap();
        }
    }
    #[test]
    fn first_step_is_private_and_bad_moves_do_not_use_a_turn() {
        let mut match_state = Beacon::start(json!({"matchId":"author-test","players":2})).unwrap();
        let presence = [
            json!({"type":"presence","seat":0,"online":true}),
            json!({"type":"presence","seat":1,"online":true}),
        ];
        match_state.advance(0, 0, &presence).unwrap();
        match_state.step(1, &json!({"type":"step","direction":"north"}));
        match_state.step(0, &json!({"type":"step","direction":"east"}));
        assert_eq!(match_state.moves, 0);
        match_state.step(0, &json!({"type":"step","direction":"north"}));
        assert_eq!(
            match_state.view(0).unwrap()["visited"],
            json!([[0, 1], [0, 0]])
        );
        assert_eq!(match_state.view(1).unwrap()["visited"], json!([[4, 2]]));
        let restored = Beacon::restore(&match_state.save().unwrap()).unwrap();
        assert_eq!(restored.view(1).unwrap(), match_state.view(1).unwrap());
    }
}

#[cfg(test)]
#[test]
fn engine_replay() {
    let mut game = Beacon::start(json!({"matchId":"demo","players":2})).unwrap();
    let before = game.view(0).unwrap();
    game.advance(
        1,
        16667,
        &[
            json!({"type":"presence","seat":0,"online":true}),
            json!({"type":"presence","seat":1,"online":true}),
            json!({"type":"input","seat":0,"payload":{"type":"step","direction":"north"}}),
        ],
    )
    .unwrap();
    let after = Beacon::restore(&game.save().unwrap())
        .unwrap()
        .view(0)
        .unwrap();
    assert_eq!(after["position"], json!([0, 0]));
    if let Some(path) = std::env::var_os("ARENA_REPLAY") {
        std::fs::write(
            path,
            serde_json::to_vec(&json!({"version":1,"views":[before,after]})).unwrap(),
        )
        .unwrap();
    }
}

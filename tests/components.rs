use mauri_match_service::runtime::{Compiled, Instance, Runtime};
use serde_json::{json, Value};
use std::{
    fs,
    path::PathBuf,
    process::Command,
    sync::{Arc, OnceLock},
};

fn build(name: &str) -> Compiled {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let example = root.join("examples").join(name);
    let status = Command::new(env!("CARGO"))
        .args([
            "build",
            "--release",
            "--locked",
            "--target",
            "wasm32-wasip2",
        ])
        .env_remove("CARGO_TARGET_DIR")
        .current_dir(&example)
        .status()
        .expect("building rules component");
    assert!(
        status.success(),
        "install wasm32-wasip2 with rustup target add wasm32-wasip2"
    );
    let bytes = fs::read(
        example
            .join("target/wasm32-wasip2/release")
            .join(format!("{}.wasm", name.replace('-', "_"))),
    )
    .unwrap();
    Runtime::new().unwrap().compile(&bytes).unwrap()
}
fn pong() -> &'static Compiled {
    static PONG: OnceLock<Compiled> = OnceLock::new();
    PONG.get_or_init(|| build("tele-pong"))
}
fn map() -> &'static Compiled {
    static MAP: OnceLock<Compiled> = OnceLock::new();
    MAP.get_or_init(|| build("tutorial-map"))
}
fn joined() -> Value {
    json!([{"type":"presence","seat":0,"online":true},{"type":"presence","seat":1,"online":true}])
}
fn fresh(compiled: &Compiled, level: Option<Arc<Value>>) -> Instance {
    let mut instance = compiled.instantiate().unwrap();
    instance.set_map(level);
    instance
        .init(&json!({"matchId":"golden","players":2,"seed":"fixture"}))
        .unwrap();
    instance
}
#[test]
fn pong_matches_fixed_rally_trace() {
    let samples: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/pong-trace.json")).unwrap();
    let mut game = fresh(pong(), None);
    assert!(game.save().is_err());
    assert!(game.view(2).is_err());
    game.advance(1000, 0, &joined()).unwrap();
    let mut leaving = fresh(pong(), None);
    leaving.advance(1000, 0, &joined()).unwrap();
    let mut snapshots = samples.iter().peekable();
    let mut end = None;
    for frame in 1..=samples.last().unwrap()["frame"].as_u64().unwrap() {
        let events = match frame {
            15 => json!([{"type":"input","seat":0,"payload":{"type":"move","y":-200}}]),
            16 => json!([{"type":"input","seat":1,"payload":{"type":"move","y":411}}]),
            290 => json!([{"type":"input","seat":1,"payload":{"type":"move","y":999}}]),
            _ => json!([]),
        };
        let now = 1000 + frame * 16667 / 1000;
        let output = game.advance(now, 16667, &events).unwrap();
        if let Some(result) = output {
            // The identical rally receives a leave on the winning physics step.
            let leave = json!([{"type":"leave","seat":1}]);
            let final_score = leaving.view(0).unwrap()["score"].clone();
            assert_eq!(
                leaving.advance(now, 16667, &leave).unwrap(),
                Some(json!({"reason":"left","score":final_score}))
            );
            assert!(leaving.advance(now + 17, 16667, &leave).unwrap().is_none());
            assert!(end.replace(result).is_none());
        } else {
            assert!(leaving.advance(now, 16667, &events).unwrap().is_none());
        }
        if snapshots.peek().is_some_and(|v| v["frame"] == frame) {
            let expected = snapshots.next().unwrap();
            let view = game.view(0).unwrap();
            for field in ["score", "phase", "reason", "remainingMs", "serveMs"] {
                assert_eq!(view[field], expected[field], "frame {frame}: {field}");
            }
            for seat in 0..2 {
                let actual = view["paddles"][seat].as_f64().unwrap();
                assert!((actual - expected["paddles"][seat].as_f64().unwrap()).abs() < 0.000001);
            }
            for axis in ["x", "y"] {
                let actual = view["ball"][axis].as_f64().unwrap();
                assert!(
                    (actual - expected["ball"][axis].as_f64().unwrap()).abs() < 0.000001,
                    "frame {frame}: {axis}"
                );
            }
        }
    }
    assert_eq!(end.unwrap()["reason"], "score");
    assert!(snapshots.next().is_none());
    assert!(game
        .advance(100000, 0, &json!([{"type":"leave","seat":1}]))
        .unwrap()
        .is_none());
}
#[test]
fn pong_tracks_presence_timeout_and_isolation() {
    let mut game = fresh(pong(), None);
    let mut other = fresh(pong(), None);
    game.advance(0, 0, &joined()).unwrap();
    game.advance(
        1800,
        0,
        &json!([{"type":"presence","seat":1,"online":false}]),
    )
    .unwrap();
    assert_eq!(game.view(0).unwrap()["phase"], "live");
    game.advance(
        3000,
        0,
        &json!([{"type":"presence","seat":1,"online":true}]),
    )
    .unwrap();
    assert_eq!(game.view(0).unwrap()["remainingMs"], 87000);
    assert_eq!(
        game.advance(90000, 0, &json!([])).unwrap(),
        Some(json!({"reason":"timeout","score":[0,0]}))
    );
    assert_eq!(other.view(1).unwrap()["phase"], "waiting");
    assert_eq!(
        other
            .advance(1, 0, &json!([{"type":"abandon"}]))
            .unwrap()
            .unwrap()["reason"],
        "abandoned"
    );
}
fn move_seat(game: &mut Instance, seat: u32, direction: &str) -> Option<Value> {
    game.advance(
        1,
        0,
        &json!([{"type":"input","seat":seat,"payload":{"type":"step","direction":direction}}]),
    )
    .unwrap()
}
#[test]
fn map_views_restore_after_a_turn_and_preserve_private_data() {
    let mut level: Value =
        serde_json::from_str(include_str!("../examples/tutorial-map/maps/harbor.json")).unwrap();
    level["unusedDecorativeLayer"] = Value::String("x".repeat(2 * 1024 * 1024));
    let level = Arc::new(level);
    let mut a = fresh(map(), Some(level.clone()));
    a.advance(0, 0, &joined()).unwrap();
    move_seat(&mut a, 1, "north"); // not that seat's turn
    move_seat(&mut a, 0, "east"); // solid pier
    assert_eq!(a.view(0).unwrap()["moves"], 0);
    move_seat(&mut a, 0, "north");
    let p0 = a.view(0).unwrap();
    let p1 = a.view(1).unwrap();
    assert_eq!(p0["position"], json!([0, 0]));
    assert_eq!(p1["position"], json!([4, 2]));
    assert_eq!(p0["visited"].as_array().unwrap().len(), 2);
    assert_eq!(p1["visited"].as_array().unwrap().len(), 1);
    assert!(p1["map"].get("beacon").is_none());
    assert!(p1.get("opponent").is_none());
    let saved = a.save().unwrap();
    assert!(saved.len() < 1024);
    assert!(!String::from_utf8_lossy(&saved).contains("beacon"));
    let mut b = map().instantiate().unwrap();
    b.set_map(Some(level));
    b.restore(&saved).unwrap();
    assert_eq!(p0, b.view(0).unwrap());
    assert_eq!(p1, b.view(1).unwrap());
    for (seat, d) in [(1, "north"), (0, "east"), (1, "north")] {
        assert!(move_seat(&mut a, seat, d).is_none());
        assert!(move_seat(&mut b, seat, d).is_none());
    }
    let result = move_seat(&mut a, 0, "east");
    assert_eq!(result, move_seat(&mut b, 0, "east"));
    assert_eq!(
        result.unwrap(),
        json!({"winner":0,"moves":5,"reason":"beacon"})
    );
    assert!(move_seat(&mut b, 0, "east").is_none());
    assert!(b.restore(br#"{"schema":99}"#).is_err());
}
#[test]
fn oversize_imports_and_invalid_content_fail_cleanly() {
    let mut level: Value =
        serde_json::from_str(include_str!("../examples/tutorial-map/maps/garden.json")).unwrap();
    let game = fresh(map(), Some(Arc::new(level.clone())));
    drop(game);
    level["title"] = Value::String("x".repeat(17000));
    let mut another = map().instantiate().unwrap();
    another.set_map(Some(Arc::new(level)));
    assert!(another.init(&json!({"matchId":"bad","players":2})).is_err());
    assert!(another.restore(&vec![0; 600 * 1024]).is_err());
    assert!(Runtime::new().unwrap().compile(b"not a component").is_err());
}

#[test]
fn one_instances_work_does_not_spend_another_instances_fuel() {
    let mut busy = fresh(pong(), None);
    let mut other = fresh(pong(), None);
    let inputs = Value::Array(
        (0..800)
            .map(|_| json!({"type":"input","seat":0,"payload":{"type":"move","y":200}}))
            .collect(),
    );
    assert!(serde_json::to_vec(&inputs).unwrap().len() < 64 * 1024);
    let err = busy
        .advance(1, 0, &inputs)
        .expect_err("the expensive JSON batch must exceed its own fuel budget");
    assert!(
        format!("{err:#}").contains("fuel"),
        "unexpected error: {err:#}"
    );
    other.advance(0, 0, &joined()).unwrap();
    assert_eq!(other.view(0).unwrap()["phase"], "live");
}

#[test]
fn typescript_rules_execute_in_real_arena() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("take.wasm");
    assert!(Command::new("node")
        .args(["sdk/typescript/build.mjs", "examples/take-away/rules.ts"])
        .arg(&file)
        .status()
        .unwrap()
        .success());
    let compiled = Runtime::new()
        .unwrap()
        .compile(&fs::read(file).unwrap())
        .unwrap();
    let mut game = fresh(&compiled, None);
    let schedule = game.advance(100, 0, &joined()).unwrap().unwrap();
    assert_eq!(schedule["$arena"]["wakeAtMs"], 30100);
    let input =
        |seat: u32, action: &str| json!([{"type":"input","seat":seat,"payload":{"action":action}}]);
    game.advance(120, 0, &input(1, "take2")).unwrap();
    assert_eq!(game.view(1).unwrap()["remaining"], 9);
    let checkpoint = game.save().unwrap();
    let mut restored = compiled.instantiate().unwrap();
    restored.restore(&checkpoint).unwrap();
    restored
        .advance(30100, 0, &json!([{"type":"timer"}]))
        .unwrap();
    assert_eq!(restored.view(0).unwrap()["turn"], 1);
    for i in 0..4 {
        restored
            .advance(30200 + i, 0, &input(1 - (i % 2) as u32, "take2"))
            .unwrap();
    }
    let result = restored
        .advance(30300, 0, &input(1, "take1"))
        .unwrap()
        .unwrap();
    assert_eq!(result["winner"], 1);
}

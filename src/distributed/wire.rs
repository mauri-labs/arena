//! Experimental 2-seat unrated lockstep frames on arena.protobuf.v1.
use serde_json::{Value, json};

pub(super) fn schema() -> Value {
    json!({
        "Input": {
            "steer": [1, "sint32"],
            "gas": [2, "sint32"],
            "brake": [3, "uint32"],
            "hand": [4, "uint32"]
        },
        "View": {
            "a": [1, "Input"],
            "b": [2, "Input"]
        },
        "Result": {}
    })
}

pub(super) fn validate(value: &Value) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    match obj.get("type").and_then(Value::as_str) {
        Some("auth") => {
            keys(obj, &["type", "ticket", "protocol"], &[])
                && obj.get("protocol").and_then(Value::as_u64) == Some(1)
                && obj
                    .get("ticket")
                    .and_then(Value::as_str)
                    .is_some_and(|ticket| {
                        let n = ticket.chars().count();
                        n > 0 && n <= 128
                    })
        }
        Some("signal") => match obj.get("signal").and_then(Value::as_str) {
            Some("checkpoint" | "pass" | "take" | "resume") => {
                keys(obj, &["type", "signal", "seq", "tick"], &["matchId"])
                    && seq_ok(obj.get("seq"))
                    && obj.get("tick").and_then(Value::as_u64).is_some()
                    && optional_match_id(obj)
            }
            Some("ready" | "ready-direct") => {
                keys(obj, &["type", "signal"], &["matchId", "tick"])
                    && client_signal(obj.get("signal"))
                    && optional_match_id(obj)
                    && ready_cost(obj.get("tick"))
            }
            _ => {
                keys(obj, &["type", "signal"], &["matchId"])
                    && client_signal(obj.get("signal"))
                    && optional_match_id(obj)
            }
        },
        Some("input") => {
            keys(obj, &["type", "seq", "payload"], &["matchId"])
                && seq_ok(obj.get("seq"))
                && input_ok(obj.get("payload"))
                && optional_match_id(obj)
        }
        Some("state") => {
            keys(obj, &["type", "seq", "tick", "view"], &["matchId"])
                && seq_ok(obj.get("seq"))
                && seq_ok(obj.get("tick"))
                && view_ok(obj.get("view"))
                && optional_match_id(obj)
        }
        Some("leave") => keys(obj, &["type"], &["matchId"]) && optional_match_id(obj),
        _ => false,
    }
}

fn keys(obj: &serde_json::Map<String, Value>, required: &[&str], optional: &[&str]) -> bool {
    required.iter().all(|key| obj.contains_key(*key))
        && obj
            .keys()
            .all(|key| required.contains(&key.as_str()) || optional.contains(&key.as_str()))
}

fn optional_match_id(obj: &serde_json::Map<String, Value>) -> bool {
    match obj.get("matchId") {
        None => true,
        Some(Value::String(id)) => !id.is_empty(),
        Some(_) => false,
    }
}

fn seq_ok(value: Option<&Value>) -> bool {
    value.and_then(Value::as_u64).is_some_and(|n| n >= 1)
}

fn ready_cost(value: Option<&Value>) -> bool {
    match value {
        None => true,
        Some(v) => v.as_u64().is_some_and(|n| (1..=10_000).contains(&n)),
    }
}

fn input_ok(value: Option<&Value>) -> bool {
    let Some(obj) = value.and_then(Value::as_object) else {
        return false;
    };
    keys(obj, &["steer", "gas", "brake", "hand"], &[])
        && int_range(obj.get("steer"), -1000, 1000)
        && int_range(obj.get("gas"), -1000, 1000)
        && int_range(obj.get("brake"), 0, 1000)
        && int_range(obj.get("hand"), 0, 1000)
}

fn view_ok(value: Option<&Value>) -> bool {
    let Some(obj) = value.and_then(Value::as_object) else {
        return false;
    };
    keys(obj, &["a", "b"], &[]) && input_ok(obj.get("a")) && input_ok(obj.get("b"))
}

fn int_range(value: Option<&Value>, min: i64, max: i64) -> bool {
    value
        .and_then(Value::as_i64)
        .is_some_and(|n| (min..=max).contains(&n))
}

const RTC_SIGNAL_MAX: usize = 12000;

fn client_signal(value: Option<&Value>) -> bool {
    let Some(signal) = value.and_then(Value::as_str) else {
        return false;
    };
    matches!(
        signal,
        "ready" | "yield" | "finished" | "ready-direct" | "relay" | "linked"
    ) || rtc_signal(signal)
}

fn rtc_signal(signal: &str) -> bool {
    if signal.len() > RTC_SIGNAL_MAX || signal.as_bytes().contains(&0) {
        return false;
    }
    if let Some(body) = signal
        .strip_prefix("rtc:offer:")
        .or_else(|| signal.strip_prefix("rtc:answer:"))
    {
        return !body.is_empty();
    }
    signal
        .strip_prefix("rtc:ice:")
        .is_some_and(|body| !body.is_empty() && uri_components(body))
}

fn uri_components(body: &str) -> bool {
    let bytes = body.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                if i + 2 >= bytes.len() || !hex_digit(bytes[i + 1]) || !hex_digit(bytes[i + 2]) {
                    return false;
                }
                i += 3;
            }
            b if uri_component_byte(b) => i += 1,
            _ => return false,
        }
    }
    true
}

fn hex_digit(b: u8) -> bool {
    b.is_ascii_hexdigit()
}

fn uri_component_byte(b: u8) -> bool {
    matches!(
        b,
        b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'.'
            | b'_'
            | b'~'
            | b'!'
            | b'$'
            | b'&'
            | b'\''
            | b'('
            | b')'
            | b'*'
            | b'+'
            | b','
            | b';'
            | b'='
            | b':'
            | b'@'
            | b'/'
            | b'?'
            | b'#'
            | b'['
            | b']'
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arena_wire::Codec;

    fn sample_input() -> Value {
        json!({"steer": -1000, "gas": 1000, "brake": 0, "hand": 250})
    }

    fn bind() -> (Codec, Codec) {
        let hello = json!({
            "type": "schema",
            "matchId": "m1",
            "release": "r1",
            "wireSchema": schema()
        });
        let mut server = Codec::default();
        let mut client = Codec::default();
        let bytes = server.encode(&hello).unwrap();
        assert_eq!(client.decode(&bytes).unwrap(), hello);
        (server, client)
    }

    #[test]
    fn schema_matches_lockstep_wire_schema() {
        let expected = json!({
            "Input": {
                "steer": [1, "sint32"],
                "gas": [2, "sint32"],
                "brake": [3, "uint32"],
                "hand": [4, "uint32"]
            },
            "View": {"a": [1, "Input"], "b": [2, "Input"]},
            "Result": {}
        });
        assert_eq!(schema(), expected);
        arena_wire::validate(&schema()).unwrap();
    }

    #[test]
    fn codec_roundtrip_auth_input_signal_and_state() {
        let auth = json!({"type": "auth", "ticket": "ticket-1", "protocol": 1});
        let mut auth_codec = Codec::default();
        let auth_bytes = auth_codec.encode(&auth).unwrap();
        let auth_decoded = Codec::default().decode(&auth_bytes).unwrap();
        assert_eq!(auth_decoded, auth);
        assert!(validate(&auth_decoded));

        let (mut server, mut client) = bind();
        let input = json!({"type": "input", "seq": 1, "payload": sample_input()});
        let input_decoded = server.decode(&client.encode(&input).unwrap()).unwrap();
        assert_eq!(input_decoded, input);
        assert!(validate(&input_decoded));
        assert!(validate(
            &server
                .decode_client(&client.encode(&input).unwrap())
                .unwrap()
        ));

        let ready = json!({"type": "signal", "signal": "ready"});
        let ready_decoded = server.decode(&client.encode(&ready).unwrap()).unwrap();
        assert_eq!(ready_decoded["type"], "signal");
        assert_eq!(ready_decoded["signal"], "ready");
        assert!(validate(&ready_decoded));

        let yield_signal = json!({"type": "signal", "signal": "yield"});
        let yield_decoded = server
            .decode(&client.encode(&yield_signal).unwrap())
            .unwrap();
        assert_eq!(yield_decoded["signal"], "yield");
        assert!(validate(&yield_decoded));

        let state = json!({
            "type": "state",
            "seq": 1,
            "tick": 1,
            "view": {"a": sample_input(), "b": {"steer": 0, "gas": 0, "brake": 1000, "hand": 1000}}
        });
        let state_decoded = server.decode(&client.encode(&state).unwrap()).unwrap();
        assert_eq!(state_decoded["type"], "state");
        assert_eq!(state_decoded["seq"], 1);
        assert_eq!(state_decoded["tick"], 1);
        assert_eq!(state_decoded["view"], state["view"]);
        assert!(validate(&state_decoded));
        let packet = client.encode(&state).unwrap();
        assert!(client.decode_client(&packet).is_err());
    }

    #[test]
    fn inbound_allowlist_accepts_leave_and_rejects_forged_frames() {
        assert!(validate(&json!({"type": "leave"})));
        assert!(validate(
            &json!({"type": "auth", "ticket": "a", "protocol": 1})
        ));
        assert!(!validate(
            &json!({"type": "auth", "ticket": "", "protocol": 1})
        ));
        assert!(!validate(
            &json!({"type": "auth", "ticket": "a", "protocol": 2})
        ));
        assert!(!validate(&json!({
            "type": "auth",
            "ticket": "a",
            "protocol": 1,
            "matchId": "m1"
        })));
        assert!(!validate(&json!({
            "type": "auth",
            "ticket": "x".repeat(129),
            "protocol": 1
        })));
        assert!(validate(&json!({
            "type": "auth",
            "ticket": "x".repeat(128),
            "protocol": 1
        })));

        assert!(!validate(
            &json!({"type": "signal", "signal": "seat", "seat": 0})
        ));
        assert!(!validate(
            &json!({"type": "signal", "signal": "host", "seat": 0, "seq": 1, "tick": 0})
        ));
        assert!(!validate(
            &json!({"type": "signal", "signal": "ready", "seat": 0})
        ));
        assert!(!validate(&json!({"type": "reaction", "emoji": "👍"})));
        assert!(!validate(
            &json!({"type": "schema", "wireSchema": schema()})
        ));

        let mut forged_input = json!({"type": "input", "seq": 1, "payload": sample_input()});
        forged_input["seat"] = json!(0);
        assert!(!validate(&forged_input));
        assert!(!validate(
            &json!({"type": "input", "seq": 0, "payload": sample_input()})
        ));
        assert!(!validate(&json!({
            "type": "input",
            "seq": 1,
            "payload": {"steer": 0, "gas": 0, "brake": 0}
        })));
        assert!(!validate(&json!({
            "type": "input",
            "seq": 1,
            "payload": {"steer": 1001, "gas": 0, "brake": 0, "hand": 0}
        })));
        assert!(!validate(&json!({
            "type": "input",
            "seq": 1,
            "payload": {"steer": 0, "gas": 0, "brake": -1, "hand": 0}
        })));
        assert!(!validate(&json!({
            "type": "input",
            "seq": 1.0,
            "payload": sample_input()
        })));

        assert!(!validate(&json!({
            "type": "state",
            "seq": 1,
            "tick": 1,
            "view": {"a": sample_input()}
        })));
        assert!(!validate(&json!({
            "type": "state",
            "seq": 1,
            "tick": 0,
            "view": {"a": sample_input(), "b": sample_input()}
        })));
        assert!(!validate(&json!({
            "type": "state",
            "seq": 1,
            "tick": 1,
            "ack": 1,
            "view": {"a": sample_input(), "b": sample_input()}
        })));
        assert!(!validate(&json!({"type": "leave", "seat": 0})));
        assert!(!validate(&json!("auth")));
    }

    #[test]
    fn inbound_allowlist_accepts_direct_and_rtc_client_signals() {
        for signal in [
            "ready",
            "yield",
            "finished",
            "ready-direct",
            "relay",
            "linked",
        ] {
            assert!(validate(&json!({"type": "signal", "signal": signal})));
            assert!(validate(&json!({
                "type": "signal",
                "signal": signal,
                "matchId": "m1"
            })));
        }

        let offer = "rtc:offer:v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\n";
        let answer = "rtc:answer:v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\ns=-\r\n";
        let ice = "rtc:ice:candidate%3A1%201%20UDP%202122252543%20127.0.0.1%209%20typ%20host";
        for signal in [offer, answer, ice] {
            assert!(validate(&json!({"type": "signal", "signal": signal})));
            assert!(validate(&json!({
                "type": "signal",
                "signal": signal,
                "matchId": "m1"
            })));
        }

        for prefix in ["rtc:offer:", "rtc:answer:", "rtc:ice:"] {
            let max_signal = format!("{prefix}{}", "a".repeat(RTC_SIGNAL_MAX - prefix.len()));
            assert_eq!(max_signal.len(), RTC_SIGNAL_MAX);
            assert!(validate(&json!({"type": "signal", "signal": max_signal})));
            let over_signal = format!("{prefix}{}", "a".repeat(RTC_SIGNAL_MAX - prefix.len() + 1));
            assert!(!validate(&json!({"type": "signal", "signal": over_signal})));
        }

        assert!(!validate(
            &json!({"type": "signal", "signal": "rtc:offer:"})
        ));
        assert!(!validate(
            &json!({"type": "signal", "signal": "rtc:answer:"})
        ));
        assert!(!validate(&json!({"type": "signal", "signal": "rtc:ice:"})));
        assert!(!validate(
            &json!({"type": "signal", "signal": "rtc:offer:v=0\0"})
        ));
        assert!(!validate(
            &json!({"type": "signal", "signal": "rtc:answer:v=0\0"})
        ));
        assert!(!validate(
            &json!({"type": "signal", "signal": "rtc:ice:\0candidate"})
        ));
        assert!(!validate(&json!({"type": "signal", "signal": "rtc:offer"})));
        assert!(!validate(
            &json!({"type": "signal", "signal": "rtc:candidate:1"})
        ));
        assert!(!validate(&json!({
            "type": "signal",
            "signal": "rtc:ice:candidate:1 1 UDP 2122252543 127.0.0.1 9 typ host"
        })));
        assert!(!validate(&json!({"type": "signal", "signal": "rtc:ice:%"})));
        assert!(!validate(
            &json!({"type": "signal", "signal": "rtc:ice:%2"})
        ));
        assert!(!validate(
            &json!({"type": "signal", "signal": "rtc:ice:%GG"})
        ));
        assert!(!validate(
            &json!({"type": "signal", "signal": "rtc:ice:candidate\n1"})
        ));
        assert!(!validate(&json!({"type": "signal", "signal": "seat"})));
        assert!(!validate(&json!({"type": "signal", "signal": "host"})));
        assert!(!validate(&json!({"type": "signal", "signal": "direct"})));
        assert!(!validate(&json!({"type": "signal", "signal": "departed"})));
        assert!(!validate(&json!({"type": "signal", "signal": "peer"})));
        assert!(!validate(&json!({"type": "signal", "signal": "solo"})));
        assert!(!validate(
            &json!({"type": "signal", "signal": "linked", "seq": 1})
        ));
        assert!(validate(&json!({
            "type": "signal",
            "signal": "checkpoint",
            "seq": 1,
            "tick": 0
        })));
        assert!(validate(&json!({
            "type": "signal",
            "signal": "pass",
            "seq": 1,
            "tick": 4,
            "matchId": "m1"
        })));
        assert!(validate(&json!({
            "type": "signal",
            "signal": "take",
            "seq": 1,
            "tick": 4
        })));
        assert!(!validate(&json!({
            "type": "signal",
            "signal": "checkpoint",
            "seq": 1
        })));
        assert!(!validate(&json!({
            "type": "signal",
            "signal": "pass",
            "seq": 0,
            "tick": 4
        })));
        assert!(!validate(&json!({
            "type": "signal",
            "signal": "ready-direct",
            "seat": 0
        })));
        assert!(!validate(&json!({
            "type": "signal",
            "signal": "relay",
            "seat": 0
        })));

        let (mut server, mut client) = bind();
        for signal in ["ready-direct", "relay", "linked", offer, answer, ice] {
            let frame = json!({"type": "signal", "signal": signal});
            let decoded = server
                .decode_client(&client.encode(&frame).unwrap())
                .unwrap();
            assert_eq!(decoded["signal"], signal);
            assert!(validate(&decoded));
        }
        let checkpoint = json!({"type": "signal", "signal": "checkpoint", "seq": 1, "tick": 3});
        let decoded = server
            .decode_client(&client.encode(&checkpoint).unwrap())
            .unwrap();
        assert_eq!(decoded["signal"], "checkpoint");
        assert_eq!(decoded["seq"], 1);
        assert_eq!(decoded["tick"], 3);
        assert!(validate(&decoded));
    }

    #[test]
    fn ready_signals_accept_optional_cost_tick() {
        for signal in ["ready", "ready-direct"] {
            assert!(validate(&json!({"type": "signal", "signal": signal})));
            assert!(validate(&json!({
                "type": "signal",
                "signal": signal,
                "tick": 1
            })));
            assert!(validate(&json!({
                "type": "signal",
                "signal": signal,
                "tick": 10_000,
                "matchId": "m1"
            })));
            for tick in [json!(0), json!(10_001), json!(1.5), json!(-1), json!("8")] {
                assert!(!validate(&json!({
                    "type": "signal",
                    "signal": signal,
                    "tick": tick
                })));
            }
        }
        assert!(!validate(&json!({"type": "signal", "signal": "yield", "tick": 8})));
        assert!(!validate(&json!({
            "type": "signal",
            "signal": "ready",
            "seq": 1,
            "tick": 8
        })));

        let (mut server, mut client) = bind();
        let ready = json!({"type": "signal", "signal": "ready", "tick": 42});
        let decoded = server
            .decode_client(&client.encode(&ready).unwrap())
            .unwrap();
        assert_eq!(decoded["signal"], "ready");
        assert_eq!(decoded["tick"], 42);
        assert!(validate(&decoded));
        let ready_direct = json!({"type": "signal", "signal": "ready-direct", "tick": 7});
        let decoded = server
            .decode_client(&client.encode(&ready_direct).unwrap())
            .unwrap();
        assert_eq!(decoded["signal"], "ready-direct");
        assert_eq!(decoded["tick"], 7);
        assert!(validate(&decoded));
    }
}

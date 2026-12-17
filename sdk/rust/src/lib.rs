#![no_std]
extern crate alloc;
pub mod binary;
pub mod mechanics;
pub use alloc::{string::String, vec::Vec};
pub use dlmalloc::GlobalDlmalloc;
pub use serde_json::{self, Value};
pub use spin::Mutex;
pub use wit_bindgen;

/// Canonical ABI allocation for a no_std wasm32-wasip2 reactor.
/// # Safety
/// A nonempty old region must come from this allocator with the given alignment.
#[cfg(target_family = "wasm")]
pub unsafe fn reallocate(ptr: *mut u8, old: usize, align: usize, new: usize) -> *mut u8 {
    use alloc::alloc::{alloc, dealloc, handle_alloc_error, realloc, Layout};
    let layout = Layout::from_size_align(if old == 0 { new } else { old }, align)
        .expect("invalid allocation layout");
    if new == 0 {
        if old != 0 {
            dealloc(ptr, layout);
        }
        return align as *mut u8;
    }
    let result = if old == 0 {
        alloc(layout)
    } else {
        realloc(ptr, layout, new)
    };
    if result.is_null() {
        handle_alloc_error(layout);
    }
    result
}

pub type RulesResult<T> = Result<T, String>;

pub trait Game: Sized {
    fn start(config: Value) -> RulesResult<Self>;
    fn advance(&mut self, now_ms: u64, dt_us: u32, events: &[Value]) -> RulesResult<Option<Value>>;
    fn view(&self, seat: u32) -> RulesResult<Value>;
    fn save(&self) -> RulesResult<Vec<u8>> {
        Err("recovery disabled".into())
    }
    fn restore(_data: &[u8]) -> RulesResult<Self> {
        Err("recovery disabled".into())
    }
}

pub fn encode_value(value: &Value) -> RulesResult<Vec<u8>> {
    binary::encode_value(value).map_err(|e| e.message().into())
}

pub fn decode_value(bytes: &[u8]) -> RulesResult<Value> {
    binary::decode_value(bytes).map_err(|e| e.message().into())
}

pub fn encode<T: serde::Serialize>(value: &T) -> RulesResult<Vec<u8>> {
    let value = serde_json::to_value(value).map_err(|_| "cannot encode game data")?;
    encode_value(&value)
}

pub fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> RulesResult<T> {
    let value = decode_value(bytes)?;
    serde_json::from_value(value).map_err(|_| "invalid game data".into())
}

#[cfg(target_family = "wasm")]
#[doc(hidden)]
pub mod bindings {
    wit_bindgen::generate!({path:"../../wit", world:"rules", pub_export_macro:true,
        default_bindings_module:"dg_match_sdk::bindings"});
}

#[cfg(target_family = "wasm")]
pub fn read_map(pointer: &str) -> RulesResult<Option<Value>> {
    bindings::mauri::match_rules::level::read(pointer)?
        .map(|bytes| decode_value(&bytes))
        .transpose()
}

/// Generate Component Model exports inside the guest cdylib. State belongs to
/// one Wasm instance. A native build can use the same Game implementation in tests.
#[macro_export]
macro_rules! export_rules {
    ($state:ty) => {
        #[cfg(target_family = "wasm")]
        mod component {
            use super::*;
            use $crate::bindings::Guest;
            use $crate::{Game, Mutex, RulesResult, Value, Vec};
            #[global_allocator]
            static ALLOCATOR: $crate::GlobalDlmalloc = $crate::GlobalDlmalloc;
            #[panic_handler]
            fn panic(_: &core::panic::PanicInfo) -> ! {
                core::arch::wasm32::unreachable()
            }
            // wasm32-wasip2 normally takes this export from std. These
            // no_std rules provide the same canonical ABI allocator directly.
            #[no_mangle]
            unsafe extern "C" fn cabi_realloc(
                ptr: *mut u8,
                old: usize,
                align: usize,
                new: usize,
            ) -> *mut u8 {
                $crate::reallocate(ptr, old, align, new)
            }
            static STATE: Mutex<Option<$state>> = Mutex::new(None);
            struct Component;
            impl Guest for Component {
                fn init(config: Vec<u8>) -> RulesResult<()> {
                    let mut state = STATE.lock();
                    if state.is_some() {
                        return Err("instance already initialized".into());
                    }
                    *state = Some(<$state>::start($crate::decode_value(&config)?)?);
                    Ok(())
                }
                fn advance(
                    now_ms: u64,
                    dt_us: u32,
                    events: Vec<u8>,
                ) -> RulesResult<Option<Vec<u8>>> {
                    let events = match $crate::decode_value(&events)? {
                        Value::Array(events) => events,
                        _ => return Err("expected event array".into()),
                    };
                    let mut state = STATE.lock();
                    state
                        .as_mut()
                        .ok_or("instance uninitialized")?
                        .advance(now_ms, dt_us, &events)?
                        .map(|value| $crate::encode_value(&value))
                        .transpose()
                }
                fn view(seat: u32) -> RulesResult<Vec<u8>> {
                    $crate::encode_value(
                        &STATE
                            .lock()
                            .as_ref()
                            .ok_or("instance uninitialized")?
                            .view(seat)?,
                    )
                }
                fn save() -> RulesResult<Vec<u8>> {
                    STATE
                        .lock()
                        .as_ref()
                        .ok_or("instance uninitialized")?
                        .save()
                }
                fn restore(bytes: Vec<u8>) -> RulesResult<()> {
                    *STATE.lock() = Some(<$state>::restore(&bytes)?);
                    Ok(())
                }
            }
            $crate::bindings::export!(Component);
        }
    };
}

// The bare rules component uses libc only for compiler-generated memory intrinsics.
#[cfg(target_os = "wasi")]
#[link(name = "c")]
extern "C" {}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Snapshot {
        round: u32,
        scores: Vec<i32>,
        label: String,
    }

    #[test]
    fn generic_codec_uses_msgpack_without_json_text() {
        let state = Snapshot {
            round: 3,
            scores: vec![10, -4],
            label: "alpha".into(),
        };
        let bytes = encode(&state).unwrap();
        assert_ne!(bytes.first().copied(), Some(b'{'));
        assert_eq!(
            decode_value(&bytes).unwrap(),
            json!({"label": "alpha", "round": 3, "scores": [10, -4]})
        );
        assert_eq!(decode::<Snapshot>(&bytes).unwrap(), state);
        assert!(decode::<Snapshot>(br#"{"round":3,"scores":[10,-4],"label":"alpha"}"#).is_err());
    }

    #[test]
    fn value_codec_roundtrips_hot_payloads() {
        let payload = json!([
            {"type": "input", "seat": 0, "seq": 1, "payload": {"dx": 0.5, "dy": -1}},
            {"type": "presence", "seat": 1, "online": true}
        ]);
        let bytes = encode_value(&payload).unwrap();
        assert_eq!(decode_value(&bytes).unwrap(), payload);
        assert!(decode_value(b"[1,2]").is_err());
    }
}

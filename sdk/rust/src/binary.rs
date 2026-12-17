//! Strict no_std + alloc MessagePack codec for the JSON subset of `serde_json::Value`.
use alloc::{string::String, vec::Vec};
use core::fmt;
use serde_json::{Map, Number, Value};

pub const MAX_DEPTH: usize = 40;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Truncated,
    TrailingBytes,
    DepthExceeded,
    LimitExceeded,
    LengthOverflow,
    UnsupportedType,
    NonFiniteFloat,
    InvalidUtf8,
    InvalidMapKey,
    DuplicateKey,
    UnsupportedValue,
}

impl Error {
    pub const fn message(self) -> &'static str {
        match self {
            Self::Truncated => "truncated msgpack",
            Self::TrailingBytes => "trailing msgpack bytes",
            Self::DepthExceeded => "msgpack depth exceeded",
            Self::LimitExceeded => "msgpack exceeds size budget",
            Self::LengthOverflow => "msgpack length overflow",
            Self::UnsupportedType => "unsupported msgpack type",
            Self::NonFiniteFloat => "non-finite msgpack float",
            Self::InvalidUtf8 => "invalid utf-8 in msgpack",
            Self::InvalidMapKey => "msgpack map key must be string",
            Self::DuplicateKey => "duplicate msgpack map key",
            Self::UnsupportedValue => "unsupported msgpack value",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

pub fn encode_value(value: &Value) -> Result<Vec<u8>, Error> {
    encode_value_limited(value, usize::MAX)
}

pub fn encode_value_limited(value: &Value, limit: usize) -> Result<Vec<u8>, Error> {
    let mut writer = Writer {
        out: Vec::new(),
        limit,
    };
    writer.write_value(value, 0)?;
    Ok(writer.out)
}

pub fn decode_value(bytes: &[u8]) -> Result<Value, Error> {
    let mut reader = Reader { bytes, pos: 0 };
    let value = reader.read_value(0)?;
    if reader.remaining() != 0 {
        return Err(Error::TrailingBytes);
    }
    Ok(value)
}

pub fn decode_value_limited(bytes: &[u8], limit: usize) -> Result<Value, Error> {
    if bytes.len() > limit {
        return Err(Error::LimitExceeded);
    }
    decode_value(bytes)
}

struct Writer {
    out: Vec<u8>,
    limit: usize,
}

impl Writer {
    fn remaining(&self) -> usize {
        self.limit - self.out.len()
    }

    fn ensure(&mut self, extra: usize) -> Result<(), Error> {
        if extra > self.remaining() {
            return Err(Error::LimitExceeded);
        }
        let need = self.out.len() + extra;
        if self.limit < usize::MAX && need > self.out.capacity() {
            let doubled = self.out.capacity().saturating_mul(2).max(64);
            let target = doubled.max(need).min(self.limit);
            self.out.reserve_exact(target - self.out.len());
        }
        Ok(())
    }

    fn write_u8(&mut self, byte: u8) -> Result<(), Error> {
        self.ensure(1)?;
        self.out.push(byte);
        Ok(())
    }

    fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.ensure(bytes.len())?;
        self.out.extend_from_slice(bytes);
        Ok(())
    }

    fn write_u64(&mut self, value: u64) -> Result<(), Error> {
        if value <= 0x7f {
            self.write_u8(value as u8)
        } else if value <= u8::MAX as u64 {
            self.write_bytes(&[0xcc, value as u8])
        } else if value <= u16::MAX as u64 {
            let be = (value as u16).to_be_bytes();
            self.write_bytes(&[0xcd, be[0], be[1]])
        } else if value <= u32::MAX as u64 {
            let be = (value as u32).to_be_bytes();
            self.write_bytes(&[0xce, be[0], be[1], be[2], be[3]])
        } else {
            let be = value.to_be_bytes();
            self.write_bytes(&[0xcf, be[0], be[1], be[2], be[3], be[4], be[5], be[6], be[7]])
        }
    }

    fn write_i64(&mut self, value: i64) -> Result<(), Error> {
        if value >= 0 {
            return self.write_u64(value as u64);
        }
        if value >= -32 {
            self.write_u8(value as i8 as u8)
        } else if value >= i8::MIN as i64 {
            self.write_bytes(&[0xd0, value as i8 as u8])
        } else if value >= i16::MIN as i64 {
            let be = (value as i16).to_be_bytes();
            self.write_bytes(&[0xd1, be[0], be[1]])
        } else if value >= i32::MIN as i64 {
            let be = (value as i32).to_be_bytes();
            self.write_bytes(&[0xd2, be[0], be[1], be[2], be[3]])
        } else {
            let be = value.to_be_bytes();
            self.write_bytes(&[0xd3, be[0], be[1], be[2], be[3], be[4], be[5], be[6], be[7]])
        }
    }

    fn write_f64(&mut self, value: f64) -> Result<(), Error> {
        if !value.is_finite() {
            return Err(Error::NonFiniteFloat);
        }
        let be = value.to_be_bytes();
        self.write_bytes(&[0xcb, be[0], be[1], be[2], be[3], be[4], be[5], be[6], be[7]])
    }

    fn write_str(&mut self, text: &str) -> Result<(), Error> {
        let bytes = text.as_bytes();
        let len = bytes.len();
        let mut header = [0u8; 5];
        let header_len: usize = if len <= 31 {
            header[0] = 0xa0 | (len as u8);
            1
        } else if len <= u8::MAX as usize {
            header[0] = 0xd9;
            header[1] = len as u8;
            2
        } else if len <= u16::MAX as usize {
            let be = (len as u16).to_be_bytes();
            header[0] = 0xda;
            header[1] = be[0];
            header[2] = be[1];
            3
        } else if let Ok(n) = u32::try_from(len) {
            let be = n.to_be_bytes();
            header[0] = 0xdb;
            header[1..5].copy_from_slice(&be);
            5
        } else {
            return Err(Error::LengthOverflow);
        };
        let total = header_len.checked_add(len).ok_or(Error::LimitExceeded)?;
        self.ensure(total)?;
        self.out.extend_from_slice(&header[..header_len]);
        self.out.extend_from_slice(bytes);
        Ok(())
    }

    fn write_value(&mut self, value: &Value, depth: usize) -> Result<(), Error> {
        if depth > MAX_DEPTH {
            return Err(Error::DepthExceeded);
        }
        match value {
            Value::Null => self.write_u8(0xc0),
            Value::Bool(false) => self.write_u8(0xc2),
            Value::Bool(true) => self.write_u8(0xc3),
            Value::Number(number) => {
                if let Some(u) = number.as_u64() {
                    self.write_u64(u)
                } else if let Some(i) = number.as_i64() {
                    self.write_i64(i)
                } else if let Some(f) = number.as_f64() {
                    self.write_f64(f)
                } else {
                    Err(Error::UnsupportedValue)
                }
            }
            Value::String(text) => self.write_str(text),
            Value::Array(items) => {
                if depth >= MAX_DEPTH {
                    return Err(Error::DepthExceeded);
                }
                let len = items.len();
                let mut header = [0u8; 5];
                let header_len: usize = if len <= 15 {
                    header[0] = 0x90 | (len as u8);
                    1
                } else if len <= u16::MAX as usize {
                    let be = (len as u16).to_be_bytes();
                    header[0] = 0xdc;
                    header[1] = be[0];
                    header[2] = be[1];
                    3
                } else if let Ok(n) = u32::try_from(len) {
                    let be = n.to_be_bytes();
                    header[0] = 0xdd;
                    header[1..5].copy_from_slice(&be);
                    5
                } else {
                    return Err(Error::LengthOverflow);
                };
                match header_len.checked_add(len) {
                    Some(min_total) if min_total <= self.remaining() => {}
                    _ => return Err(Error::LimitExceeded),
                }
                self.write_bytes(&header[..header_len])?;
                for item in items {
                    self.write_value(item, depth + 1)?;
                }
                Ok(())
            }
            Value::Object(map) => {
                if depth >= MAX_DEPTH {
                    return Err(Error::DepthExceeded);
                }
                let len = map.len();
                let mut header = [0u8; 5];
                let header_len: usize = if len <= 15 {
                    header[0] = 0x80 | (len as u8);
                    1
                } else if len <= u16::MAX as usize {
                    let be = (len as u16).to_be_bytes();
                    header[0] = 0xde;
                    header[1] = be[0];
                    header[2] = be[1];
                    3
                } else if let Ok(n) = u32::try_from(len) {
                    let be = n.to_be_bytes();
                    header[0] = 0xdf;
                    header[1..5].copy_from_slice(&be);
                    5
                } else {
                    return Err(Error::LengthOverflow);
                };
                match len.checked_mul(2).and_then(|n| header_len.checked_add(n)) {
                    Some(min_total) if min_total <= self.remaining() => {}
                    _ => return Err(Error::LimitExceeded),
                }
                self.write_bytes(&header[..header_len])?;
                for (key, val) in map {
                    self.write_str(key)?;
                    self.write_value(val, depth + 1)?;
                }
                Ok(())
            }
        }
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn remaining(&self) -> usize {
        self.bytes.len() - self.pos
    }

    fn read_array_bytes<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        if N > self.remaining() {
            return Err(Error::Truncated);
        }
        let slice = &self.bytes[self.pos..self.pos + N];
        self.pos += N;
        let mut out = [0u8; N];
        out.copy_from_slice(slice);
        Ok(out)
    }

    fn read_u8(&mut self) -> Result<u8, Error> {
        Ok(self.read_array_bytes::<1>()?[0])
    }

    fn read_u16(&mut self) -> Result<u16, Error> {
        Ok(u16::from_be_bytes(self.read_array_bytes::<2>()?))
    }

    fn read_u32(&mut self) -> Result<u32, Error> {
        Ok(u32::from_be_bytes(self.read_array_bytes::<4>()?))
    }

    fn read_u64(&mut self) -> Result<u64, Error> {
        Ok(u64::from_be_bytes(self.read_array_bytes::<8>()?))
    }

    fn read_str_payload(&mut self, len: usize) -> Result<String, Error> {
        if len > self.remaining() {
            return Err(Error::Truncated);
        }
        let slice = &self.bytes[self.pos..self.pos + len];
        self.pos += len;
        let text = core::str::from_utf8(slice).map_err(|_| Error::InvalidUtf8)?;
        Ok(String::from(text))
    }

    fn read_map_key(&mut self) -> Result<String, Error> {
        let b = self.read_u8()?;
        let len = match b {
            0xa0..=0xbf => (b & 0x1f) as usize,
            0xd9 => self.read_u8()? as usize,
            0xda => self.read_u16()? as usize,
            0xdb => usize::try_from(self.read_u32()?).map_err(|_| Error::LengthOverflow)?,
            _ => return Err(Error::InvalidMapKey),
        };
        self.read_str_payload(len)
    }

    fn read_array(&mut self, count: usize, depth: usize) -> Result<Value, Error> {
        if depth >= MAX_DEPTH {
            return Err(Error::DepthExceeded);
        }
        if count > self.remaining() {
            return Err(Error::Truncated);
        }
        let mut out = Vec::with_capacity(count.min(1024));
        for _ in 0..count {
            out.push(self.read_value(depth + 1)?);
        }
        Ok(Value::Array(out))
    }

    fn read_map(&mut self, count: usize, depth: usize) -> Result<Value, Error> {
        if depth >= MAX_DEPTH {
            return Err(Error::DepthExceeded);
        }
        if count > self.remaining() / 2 {
            return Err(Error::Truncated);
        }
        let mut map = Map::new();
        for _ in 0..count {
            let key = self.read_map_key()?;
            if map.contains_key(&key) {
                return Err(Error::DuplicateKey);
            }
            let val = self.read_value(depth + 1)?;
            map.insert(key, val);
        }
        Ok(Value::Object(map))
    }

    fn read_value(&mut self, depth: usize) -> Result<Value, Error> {
        if depth > MAX_DEPTH {
            return Err(Error::DepthExceeded);
        }
        let b = self.read_u8()?;
        match b {
            0x00..=0x7f => Ok(Value::Number(Number::from(b))),
            0x80..=0x8f => self.read_map((b & 0x0f) as usize, depth),
            0x90..=0x9f => self.read_array((b & 0x0f) as usize, depth),
            0xa0..=0xbf => self
                .read_str_payload((b & 0x1f) as usize)
                .map(Value::String),
            0xc0 => Ok(Value::Null),
            0xc2 => Ok(Value::Bool(false)),
            0xc3 => Ok(Value::Bool(true)),
            0xca => {
                let f = f32::from_be_bytes(self.read_array_bytes::<4>()?) as f64;
                if !f.is_finite() {
                    return Err(Error::NonFiniteFloat);
                }
                Number::from_f64(f)
                    .map(Value::Number)
                    .ok_or(Error::NonFiniteFloat)
            }
            0xcb => {
                let f = f64::from_be_bytes(self.read_array_bytes::<8>()?);
                if !f.is_finite() {
                    return Err(Error::NonFiniteFloat);
                }
                Number::from_f64(f)
                    .map(Value::Number)
                    .ok_or(Error::NonFiniteFloat)
            }
            0xcc => Ok(Value::Number(Number::from(self.read_u8()?))),
            0xcd => Ok(Value::Number(Number::from(self.read_u16()?))),
            0xce => Ok(Value::Number(Number::from(self.read_u32()?))),
            0xcf => Ok(Value::Number(Number::from(self.read_u64()?))),
            0xd0 => Ok(Value::Number(Number::from(self.read_u8()? as i8))),
            0xd1 => Ok(Value::Number(Number::from(i16::from_be_bytes(
                self.read_array_bytes::<2>()?,
            )))),
            0xd2 => Ok(Value::Number(Number::from(i32::from_be_bytes(
                self.read_array_bytes::<4>()?,
            )))),
            0xd3 => Ok(Value::Number(Number::from(i64::from_be_bytes(
                self.read_array_bytes::<8>()?,
            )))),
            0xd9 => {
                let len = self.read_u8()? as usize;
                self.read_str_payload(len).map(Value::String)
            }
            0xda => {
                let len = self.read_u16()? as usize;
                self.read_str_payload(len).map(Value::String)
            }
            0xdb => {
                let len = usize::try_from(self.read_u32()?).map_err(|_| Error::LengthOverflow)?;
                self.read_str_payload(len).map(Value::String)
            }
            0xdc => {
                let count = self.read_u16()? as usize;
                self.read_array(count, depth)
            }
            0xdd => {
                let count = usize::try_from(self.read_u32()?).map_err(|_| Error::LengthOverflow)?;
                self.read_array(count, depth)
            }
            0xde => {
                let count = self.read_u16()? as usize;
                self.read_map(count, depth)
            }
            0xdf => {
                let count = usize::try_from(self.read_u32()?).map_err(|_| Error::LengthOverflow)?;
                self.read_map(count, depth)
            }
            0xe0..=0xff => Ok(Value::Number(Number::from(b as i8))),
            0xc1 | 0xc4..=0xc9 | 0xd4..=0xd8 => Err(Error::UnsupportedType),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::{format, vec};
    use serde_json::json;

    #[test]
    fn primitives_and_integer_boundaries_roundtrip() {
        assert_eq!(encode_value(&json!(null)).unwrap(), vec![0xc0]);
        assert_eq!(encode_value(&json!(false)).unwrap(), vec![0xc2]);
        assert_eq!(encode_value(&json!(true)).unwrap(), vec![0xc3]);

        assert_eq!(encode_value(&json!(0)).unwrap(), vec![0x00]);
        assert_eq!(encode_value(&json!(127)).unwrap(), vec![0x7f]);
        assert_eq!(encode_value(&json!(128)).unwrap(), vec![0xcc, 0x80]);
        assert_eq!(encode_value(&json!(255)).unwrap(), vec![0xcc, 0xff]);
        assert_eq!(encode_value(&json!(256)).unwrap(), vec![0xcd, 0x01, 0x00]);
        assert_eq!(
            encode_value(&json!(65535)).unwrap(),
            vec![0xcd, 0xff, 0xff]
        );
        assert_eq!(
            encode_value(&json!(65536)).unwrap(),
            vec![0xce, 0x00, 0x01, 0x00, 0x00]
        );
        assert_eq!(
            encode_value(&json!(u32::MAX)).unwrap(),
            vec![0xce, 0xff, 0xff, 0xff, 0xff]
        );
        assert_eq!(
            encode_value(&json!(u64::MAX)).unwrap(),
            vec![0xcf, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]
        );

        assert_eq!(encode_value(&json!(-1)).unwrap(), vec![0xff]);
        assert_eq!(encode_value(&json!(-32)).unwrap(), vec![0xe0]);
        assert_eq!(encode_value(&json!(-33)).unwrap(), vec![0xd0, 0xdf]);
        assert_eq!(encode_value(&json!(-128)).unwrap(), vec![0xd0, 0x80]);
        assert_eq!(encode_value(&json!(-129)).unwrap(), vec![0xd1, 0xff, 0x7f]);
        assert_eq!(
            encode_value(&json!(-32768)).unwrap(),
            vec![0xd1, 0x80, 0x00]
        );
        assert_eq!(
            encode_value(&json!(-32769)).unwrap(),
            vec![0xd2, 0xff, 0xff, 0x7f, 0xff]
        );
        assert_eq!(
            encode_value(&json!(i32::MIN)).unwrap(),
            vec![0xd2, 0x80, 0x00, 0x00, 0x00]
        );
        assert_eq!(
            encode_value(&json!(i64::MIN)).unwrap(),
            vec![0xd3, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]
        );

        let samples = vec![
            json!(null),
            json!(false),
            json!(true),
            json!(0),
            json!(127),
            json!(128),
            json!(255),
            json!(256),
            json!(65535),
            json!(65536),
            json!(u32::MAX),
            json!(u32::MAX as u64 + 1),
            json!(u64::MAX),
            json!(-1),
            json!(-32),
            json!(-33),
            json!(-128),
            json!(-129),
            json!(-32768),
            json!(-32769),
            json!(i32::MIN),
            json!(i32::MIN as i64 - 1),
            json!(i64::MIN),
            json!(0.5),
            json!(-12.25),
            json!(""),
            json!("hello"),
            json!([1, "two", {"three": [true, null, -4.5]}]),
        ];
        for sample in samples {
            let bytes = encode_value(&sample).unwrap();
            assert_eq!(decode_value(&bytes).unwrap(), sample);
        }

        // Non-minimal signed/unsigned integers and float32 decode cleanly.
        assert_eq!(decode_value(&[0xd0, 0x05]).unwrap(), json!(5));
        assert_eq!(
            decode_value(&[0xcf, 0, 0, 0, 0, 0, 0, 0, 1]).unwrap(),
            json!(1)
        );
        let mut f32_bytes = vec![0xca];
        f32_bytes.extend_from_slice(&1.5_f32.to_be_bytes());
        assert_eq!(decode_value(&f32_bytes).unwrap(), json!(1.5));
    }

    #[test]
    fn containers_cover_16_and_32_bit_headers() {
        let s32 = "a".repeat(32);
        let s256 = "b".repeat(256);
        assert_eq!(encode_value(&json!(s32)).unwrap()[0], 0xd9);
        assert_eq!(encode_value(&json!(s256)).unwrap()[0], 0xda);
        assert_eq!(decode_value(&encode_value(&json!(s32)).unwrap()).unwrap(), json!(s32));
        assert_eq!(decode_value(&encode_value(&json!(s256)).unwrap()).unwrap(), json!(s256));

        let mut str32 = vec![0xdb, 0, 0, 0, 2];
        str32.extend_from_slice(b"hi");
        assert_eq!(decode_value(&str32).unwrap(), json!("hi"));

        let arr16 = Value::Array((0..16).map(Value::from).collect());
        let encoded_arr16 = encode_value(&arr16).unwrap();
        assert_eq!(encoded_arr16[0], 0xdc);
        assert_eq!(decode_value(&encoded_arr16).unwrap(), arr16);

        let arr32 = vec![0xdd, 0, 0, 0, 2, 0x01, 0x02];
        assert_eq!(decode_value(&arr32).unwrap(), json!([1, 2]));

        let mut map16 = Map::new();
        for i in 0..16 {
            map16.insert(format!("k{i}"), Value::from(i));
        }
        let map16_val = Value::Object(map16);
        let encoded_map16 = encode_value(&map16_val).unwrap();
        assert_eq!(encoded_map16[0], 0xde);
        assert_eq!(decode_value(&encoded_map16).unwrap(), map16_val);

        let map32 = vec![0xdf, 0, 0, 0, 1, 0xa1, b'a', 0x07];
        assert_eq!(decode_value(&map32).unwrap(), json!({"a": 7}));
    }

    #[test]
    fn rejects_malformed_and_unsupported_inputs() {
        assert_eq!(decode_value(&[]), Err(Error::Truncated));
        assert_eq!(decode_value(&[0xa3, b'a', b'b']), Err(Error::Truncated));
        assert_eq!(decode_value(&[0xc0, 0xc0]), Err(Error::TrailingBytes));
        assert_eq!(decode_value(&[0xc1]), Err(Error::UnsupportedType));
        assert_eq!(decode_value(&[0xc4, 0x01, 0x00]), Err(Error::UnsupportedType));
        assert_eq!(decode_value(&[0xd4, 0x01, 0x00]), Err(Error::UnsupportedType));

        // Non-finite floats (f32 and f64 NaN, +Inf, -Inf)
        for f in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let mut bytes = vec![0xca];
            bytes.extend_from_slice(&f.to_be_bytes());
            assert_eq!(decode_value(&bytes), Err(Error::NonFiniteFloat));
        }
        for f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut bytes = vec![0xcb];
            bytes.extend_from_slice(&f.to_be_bytes());
            assert_eq!(decode_value(&bytes), Err(Error::NonFiniteFloat));
        }

        // Strict UTF-8
        assert_eq!(decode_value(&[0xa1, 0xff]), Err(Error::InvalidUtf8));
        assert_eq!(
            decode_value(&[0x81, 0xa1, 0x80, 0x01]),
            Err(Error::InvalidUtf8)
        );

        // Non-string map keys and duplicate keys
        assert_eq!(
            decode_value(&[0x81, 0x01, 0x02]),
            Err(Error::InvalidMapKey)
        );
        assert_eq!(
            decode_value(&[0x82, 0xa1, b'k', 0x01, 0xa1, b'k', 0x02]),
            Err(Error::DuplicateKey)
        );
        assert_eq!(
            decode_value(&[0xde, 0x00, 0x02, 0xa1, b'k', 0x01, 0xa1, b'k', 0x02]),
            Err(Error::DuplicateKey)
        );

        // Declared counts/lengths checked against remaining bytes
        assert_eq!(
            decode_value(&[0xdb, 0xff, 0xff, 0xff, 0xff]),
            Err(Error::Truncated)
        );
        assert_eq!(
            decode_value(&[0xdd, 0xff, 0xff, 0xff, 0xff]),
            Err(Error::Truncated)
        );
        assert_eq!(
            decode_value(&[0xdf, 0xff, 0xff, 0xff, 0xff]),
            Err(Error::Truncated)
        );
        assert_eq!(decode_value(&[0x81, 0xa0]), Err(Error::Truncated));
        assert_eq!(decode_value(&[0x92, 0x01]), Err(Error::Truncated));
    }

    #[test]
    fn enforces_nested_depth_limit() {
        let wrap_array = |levels: usize, inner: Value| -> Value {
            let mut v = inner;
            for _ in 0..levels {
                v = Value::Array(vec![v]);
            }
            v
        };
        let wrap_map = |levels: usize, inner: Value| -> Value {
            let mut v = inner;
            for _ in 0..levels {
                let mut m = Map::new();
                m.insert(String::from("k"), v);
                v = Value::Object(m);
            }
            v
        };

        let ok_arr = wrap_array(MAX_DEPTH, json!(1));
        let bytes = encode_value(&ok_arr).unwrap();
        assert_eq!(decode_value(&bytes).unwrap(), ok_arr);

        let ok_empty = wrap_array(MAX_DEPTH - 1, Value::Array(vec![]));
        let bytes = encode_value(&ok_empty).unwrap();
        assert_eq!(decode_value(&bytes).unwrap(), ok_empty);

        let ok_map = wrap_map(MAX_DEPTH, json!(1));
        let bytes = encode_value(&ok_map).unwrap();
        assert_eq!(decode_value(&bytes).unwrap(), ok_map);

        let bad_arr = wrap_array(MAX_DEPTH + 1, json!(1));
        assert_eq!(encode_value(&bad_arr), Err(Error::DepthExceeded));

        let bad_empty = wrap_array(MAX_DEPTH, Value::Array(vec![]));
        assert_eq!(encode_value(&bad_empty), Err(Error::DepthExceeded));

        let bad_map = wrap_map(MAX_DEPTH + 1, json!(1));
        assert_eq!(encode_value(&bad_map), Err(Error::DepthExceeded));

        let raw_bad_arr = vec![0x91; MAX_DEPTH + 1];
        assert_eq!(decode_value(&raw_bad_arr), Err(Error::DepthExceeded));

        let mut raw_bad_map = Vec::new();
        for _ in 0..=MAX_DEPTH {
            raw_bad_map.push(0x81);
            raw_bad_map.push(0xa0);
        }
        raw_bad_map.push(0xc0);
        assert_eq!(decode_value(&raw_bad_map), Err(Error::DepthExceeded));
    }

    #[test]
    fn enforces_limited_encode_and_decode() {
        let value = json!({"name": "arena", "scores": [10, 20, 30]});
        let full = encode_value(&value).unwrap();
        assert_eq!(encode_value_limited(&value, full.len()).unwrap(), full);
        assert_eq!(
            encode_value_limited(&value, full.len() - 1),
            Err(Error::LimitExceeded)
        );
        assert_eq!(decode_value_limited(&full, full.len()).unwrap(), value);
        assert_eq!(
            decode_value_limited(&full, full.len() - 1),
            Err(Error::LimitExceeded)
        );

        let huge_str = Value::String("x".repeat(1024));
        assert_eq!(
            encode_value_limited(&huge_str, 64),
            Err(Error::LimitExceeded)
        );
    }
}

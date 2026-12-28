//! Recover a bounded tail of packed control axes from standard padded base64.

use base64::{
    Engine, alphabet,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};

const MIN_COUNT: usize = 3;
const MAX_COUNT: usize = 8;
const MAX_FRAMES: usize = 90;
const AXES: usize = 4;

const STRICT: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::RequireCanonical)
        .with_decode_allow_trailing_bits(false),
);

fn row_bytes(count: usize) -> usize {
    AXES * count * 2
}

fn max_encoded_len(count: usize) -> usize {
    let max_bytes = row_bytes(count) * MAX_FRAMES;
    max_bytes.div_ceil(3) * 4
}

fn valid_axis(offset: usize, value: i32) -> bool {
    match offset % AXES {
        0 | 1 => (-1000..=1000).contains(&value),
        _ => (0..=1000).contains(&value),
    }
}

pub(crate) fn decode_tail(data: &str, count: usize) -> Option<Vec<Vec<i32>>> {
    if !(MIN_COUNT..=MAX_COUNT).contains(&count) {
        return None;
    }
    if data.len() > max_encoded_len(count) || data.len() % 4 != 0 {
        return None;
    }
    let bytes = STRICT.decode(data.as_bytes()).ok()?;
    let stride = row_bytes(count);
    if bytes.len() % stride != 0 {
        return None;
    }
    let frames = bytes.len() / stride;
    if frames > MAX_FRAMES {
        return None;
    }
    let width = AXES * count;
    let mut rows = Vec::with_capacity(frames);
    for frame in bytes.chunks_exact(stride) {
        let mut row = Vec::with_capacity(width);
        for (offset, pair) in frame.chunks_exact(2).enumerate() {
            let value = i16::from_le_bytes([pair[0], pair[1]]) as i32;
            if !valid_axis(offset, value) {
                return None;
            }
            row.push(value);
        }
        rows.push(row);
    }
    Some(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;

    fn pack(rows: &[Vec<i16>]) -> String {
        let mut bytes = Vec::new();
        for row in rows {
            for value in row {
                bytes.extend_from_slice(&value.to_le_bytes());
            }
        }
        STANDARD.encode(bytes)
    }

    fn idle_row(count: usize) -> Vec<i16> {
        vec![0; AXES * count]
    }

    #[test]
    fn empty_tail_is_allowed_for_valid_counts() {
        assert_eq!(decode_tail("", 3), Some(vec![]));
        assert_eq!(decode_tail("", 8), Some(vec![]));
        assert!(decode_tail("", 2).is_none());
        assert!(decode_tail("", 9).is_none());
    }

    #[test]
    fn packed_little_endian_rows_round_trip() {
        let row = vec![-1000, 1000, 0, 1000, 12, -7, 250, 640, 1, 0, 0, 0];
        let encoded = pack(&[row.clone()]);
        let decoded = decode_tail(&encoded, 3).unwrap();
        assert_eq!(
            decoded,
            vec![row.into_iter().map(i32::from).collect::<Vec<_>>()]
        );

        let wide = idle_row(8);
        assert_eq!(decode_tail(&pack(&[wide.clone()]), 8).unwrap()[0].len(), 32);

        // 0x0100 must decode as 256, not as a big-endian 1.
        let mut le = idle_row(3);
        le[0] = 256;
        let mut bytes = Vec::new();
        for value in &le {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        assert_eq!(&bytes[..2], &[0x00, 0x01]);
        assert_eq!(decode_tail(&STANDARD.encode(&bytes), 3).unwrap()[0][0], 256);
    }

    #[test]
    fn ninety_frames_are_accepted_and_ninety_one_are_not() {
        let rows: Vec<_> = (0..90).map(|_| idle_row(3)).collect();
        let decoded = decode_tail(&pack(&rows), 3).unwrap();
        assert_eq!(decoded.len(), 90);
        let too_many: Vec<_> = (0..91).map(|_| idle_row(3)).collect();
        assert!(decode_tail(&pack(&too_many), 3).is_none());
    }

    #[test]
    fn oversized_input_is_rejected_before_decode() {
        let over = "A".repeat(max_encoded_len(3) + 4);
        assert!(decode_tail(&over, 3).is_none());
        let over_max_count = "A".repeat(max_encoded_len(8) + 4);
        assert!(decode_tail(&over_max_count, 8).is_none());
    }

    #[test]
    fn count_and_row_width_are_enforced() {
        let encoded = pack(&[idle_row(3)]);
        assert!(decode_tail(&encoded, 4).is_none());
        assert!(decode_tail(&encoded, 2).is_none());
        assert!(decode_tail(&encoded, 9).is_none());
        let truncated = STANDARD.encode([0u8; 22]);
        assert!(decode_tail(&truncated, 3).is_none());
    }

    #[test]
    fn axes_are_range_checked() {
        assert!(
            decode_tail(
                &pack(&[vec![-1000, 1000, 0, 1000, 0, 0, 0, 0, 0, 0, 0, 0]]),
                3
            )
            .is_some()
        );
        assert!(decode_tail(&pack(&[vec![1001, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]]), 3).is_none());
        assert!(decode_tail(&pack(&[vec![-1001, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]]), 3).is_none());
        assert!(decode_tail(&pack(&[vec![0, 1001, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]]), 3).is_none());
        assert!(decode_tail(&pack(&[vec![0, 0, -1, 0, 0, 0, 0, 0, 0, 0, 0, 0]]), 3).is_none());
        assert!(decode_tail(&pack(&[vec![0, 0, 1001, 0, 0, 0, 0, 0, 0, 0, 0, 0]]), 3).is_none());
        assert!(decode_tail(&pack(&[vec![0, 0, 0, -1, 0, 0, 0, 0, 0, 0, 0, 0]]), 3).is_none());
        assert!(decode_tail(&pack(&[vec![0, 0, 0, 1001, 0, 0, 0, 0, 0, 0, 0, 0]]), 3).is_none());
    }

    #[test]
    fn strict_standard_padded_base64_is_required() {
        // Five seats pack 40 bytes, so the canonical form ends with `==`.
        let encoded = pack(&[idle_row(5)]);
        assert!(encoded.ends_with("=="));
        assert!(decode_tail(&encoded, 5).is_some());
        assert!(decode_tail(encoded.trim_end_matches('='), 5).is_none());
        assert!(decode_tail(&(encoded.clone() + "\n"), 5).is_none());

        let mut url_safe = encoded.clone().into_bytes();
        url_safe[0] = b'-';
        assert!(decode_tail(std::str::from_utf8(&url_safe).unwrap(), 5).is_none());
        url_safe[0] = b'_';
        assert!(decode_tail(std::str::from_utf8(&url_safe).unwrap(), 5).is_none());
        assert!(decode_tail("!!!!", 5).is_none());

        let mut trailing = encoded.into_bytes();
        let last = trailing.len() - 3;
        assert_eq!(trailing[last], b'A');
        trailing[last] = b'B';
        assert!(decode_tail(std::str::from_utf8(&trailing).unwrap(), 5).is_none());
    }
}

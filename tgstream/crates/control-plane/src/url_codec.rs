//! Exact URL codec matching `Backend/helper/encrypt.py`:
//! `base62(zlib.compress(json, Z_BEST_COMPRESSION))`
//!
//! Alphabet: `0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ`
//! Big-endian unsigned integer <-> bytes conversion identical to Python's
//! `int.from_bytes(data, 'big')` and `num.to_bytes((num.bit_length() + 7) // 8, 'big') or b'\0'`.

use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use flate2::Compression;
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use thiserror::Error;

/// Exact Base62 alphabet used by `Backend/helper/encrypt.py`.
pub const BASE62_ALPHABET: &[u8; 62] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

#[derive(Debug, Error)]
pub enum UrlCodecError {
    #[error("invalid base62 character: {0}")]
    InvalidBase62Char(char),
    #[error("zlib compression failed: {0}")]
    Compress(#[source] std::io::Error),
    #[error("zlib decompression failed: {0}")]
    Decompress(#[source] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

/// Decoded/encoded stream reference payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRef {
    pub chat_id: i64,
    pub msg_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quality_id: Option<String>,
}

/// Expand a channel `chat_id` without the `-100` prefix into full Bot API/MTProto `-100{chat_id}`.
/// If `chat_id` is already negative (e.g. `-1001234567890`), it is returned unchanged.
pub fn normalize_chat_id(chat_id: i64) -> i64 {
    if chat_id < 0 {
        return chat_id;
    }
    format!("-100{chat_id}").parse::<i64>().unwrap_or(chat_id)
}

/// Strip the `-100` supergroup/channel prefix if present, returning the bare positive ID.
pub fn strip_chat_id_prefix(chat_id: i64) -> i64 {
    let s = chat_id.to_string();
    if let Some(rest) = s.strip_prefix("-100") {
        rest.parse::<i64>().unwrap_or(chat_id)
    } else {
        chat_id
    }
}

/// Encode arbitrary bytes using big-endian base256 -> base62, matching `encrypt.py::base62_encode`.
pub fn base62_encode(data: &[u8]) -> String {
    // Strip leading zero bytes (equivalent to Python int.from_bytes(data, 'big')).
    let first_nonzero = data.iter().position(|&b| b != 0);
    let Some(start) = first_nonzero else {
        return "0".to_string();
    };
    let mut num = data[start..].to_vec();
    let mut out = Vec::with_capacity(num.len() * 2);

    while !num.is_empty() {
        let mut rem: u32 = 0;
        let mut next = Vec::with_capacity(num.len());
        for &byte in &num {
            let acc = (rem << 8) | u32::from(byte);
            let q = acc / 62;
            rem = acc % 62;
            if !next.is_empty() || q != 0 {
                next.push(q as u8);
            }
        }
        out.push(BASE62_ALPHABET[rem as usize]);
        num = next;
    }

    out.reverse();
    // Safe: BASE62_ALPHABET contains only ASCII bytes.
    String::from_utf8(out).expect("base62 alphabet is valid ASCII")
}

/// Decode a base62 string to big-endian bytes, matching `encrypt.py::base62_decode`.
pub fn base62_decode(encoded: &str) -> Result<Vec<u8>, UrlCodecError> {
    let mut num: Vec<u8> = Vec::new(); // big-endian, no leading zeros

    for ch in encoded.chars() {
        let digit = BASE62_ALPHABET
            .iter()
            .position(|&b| char::from(b) == ch)
            .ok_or(UrlCodecError::InvalidBase62Char(ch))? as u32;

        // Multiply current big-endian number by 62 and add `digit`.
        let mut carry = digit;
        for byte in num.iter_mut().rev() {
            let acc = u32::from(*byte) * 62 + carry;
            *byte = (acc & 0xFF) as u8;
            carry = acc >> 8;
        }
        while carry > 0 {
            num.insert(0, (carry & 0xFF) as u8);
            carry >>= 8;
        }
    }

    if num.is_empty() {
        Ok(vec![0])
    } else {
        Ok(num)
    }
}

/// Compress raw bytes with zlib `Z_BEST_COMPRESSION` (level 9) and base62-encode.
pub fn encode_json_bytes(json_bytes: &[u8]) -> Result<String, UrlCodecError> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(json_bytes).map_err(UrlCodecError::Compress)?;
    let compressed = encoder.finish().map_err(UrlCodecError::Compress)?;
    Ok(base62_encode(&compressed))
}

/// Base62-decode and zlib-decompress back to raw JSON bytes.
pub fn decode_json_bytes(encoded: &str) -> Result<Vec<u8>, UrlCodecError> {
    let compressed = base62_decode(encoded)?;
    let mut decoder = ZlibDecoder::new(compressed.as_slice());
    let mut out = Vec::new();
    decoder.read_to_end(&mut out).map_err(UrlCodecError::Decompress)?;
    Ok(out)
}

/// Encode any `Serialize` payload using `base62(zlib.compress(json, Z_BEST_COMPRESSION))`.
pub fn encode_json<T: Serialize>(value: &T) -> Result<String, UrlCodecError> {
    let json = serde_json::to_vec(value)?;
    encode_json_bytes(&json)
}

/// Decode a `base62(zlib.compress(json, Z_BEST_COMPRESSION))` string into `T`.
pub fn decode_json<T: for<'de> Deserialize<'de>>(encoded: &str) -> Result<T, UrlCodecError> {
    let json_bytes = decode_json_bytes(encoded)?;
    Ok(serde_json::from_slice(&json_bytes)?)
}

/// Encode a `StreamRef`, normalizing `chat_id` to `-100{chat_id}` if needed.
pub fn encode_stream_ref(stream_ref: &StreamRef) -> Result<String, UrlCodecError> {
    let normalized = StreamRef {
        chat_id: normalize_chat_id(stream_ref.chat_id),
        msg_id: stream_ref.msg_id,
        quality_id: stream_ref.quality_id.clone(),
    };
    encode_json(&normalized)
}

/// Decode a `StreamRef`, normalizing `chat_id` to `-100{chat_id}` when a bare channel ID is stored.
pub fn decode_stream_ref(encoded: &str) -> Result<StreamRef, UrlCodecError> {
    let mut decoded: StreamRef = decode_json(encoded)?;
    decoded.chat_id = normalize_chat_id(decoded.chat_id);
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_python_encrypt_py_vectors_exactly() {
        // Generated directly via Backend/helper/encrypt.py:
        // {"chat_id": -1001234567890, "msg_id": 42}
        let v1 = "3aELkE05sxXonAi1rxkjEaKiV3jkEDpEDqLq1nVSQXBWvcy9ChRj0gP3YDKGB";
        let d1 = decode_stream_ref(v1).unwrap();
        assert_eq!(d1.chat_id, -1001234567890);
        assert_eq!(d1.msg_id, 42);
        assert_eq!(d1.quality_id, None);

        // {"chat_id": 1234567890, "msg_id": 42, "quality_id": "q1"}
        let v2 = "jaydtnY2gTM2OEDHnZrnjXIhUYJcnGf3k7rzSat6nldhop0hdMCCtfnopl5Ql7nECgXIBLvFA4";
        let d2 = decode_stream_ref(v2).unwrap();
        assert_eq!(d2.chat_id, -1001234567890);
        assert_eq!(d2.msg_id, 42);
        assert_eq!(d2.quality_id.as_deref(), Some("q1"));
    }

    #[test]
    fn encodes_python_json_bytes_compatibly_and_roundtrips() {
        let py_json = br#"{"chat_id": -1001234567890, "msg_id": 42}"#;
        let encoded = encode_json_bytes(py_json).unwrap();
        // Decode back to exact original bytes regardless of zlib header/deflate implementation details.
        let decoded = decode_json_bytes(&encoded).unwrap();
        assert_eq!(decoded, py_json);

        let r = StreamRef {
            chat_id: 1234567890,
            msg_id: 99,
            quality_id: Some("1080p".to_string()),
        };
        let tok = encode_stream_ref(&r).unwrap();
        let back = decode_stream_ref(&tok).unwrap();
        assert_eq!(back.chat_id, -1001234567890);
        assert_eq!(back.msg_id, 99);
        assert_eq!(back.quality_id.as_deref(), Some("1080p"));
    }

    #[test]
    fn base62_zero_and_invalid_char() {
        assert_eq!(base62_encode(&[0]), "0");
        assert_eq!(base62_decode("0").unwrap(), vec![0]);
        assert!(base62_decode("abc!").is_err());
    }

    #[test]
    fn chat_id_prefix_helpers() {
        assert_eq!(normalize_chat_id(1234567890), -1001234567890);
        assert_eq!(normalize_chat_id(-1001234567890), -1001234567890);
        assert_eq!(strip_chat_id_prefix(-1001234567890), 1234567890);
        assert_eq!(strip_chat_id_prefix(1234567890), 1234567890);
    }
}

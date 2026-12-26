//! Decrypted MTProto `upload.file` response framing (Erratum E-3).
//!
//! Handles all 6 wire branches:
//! 1. Standard `0xfe` + 3-byte LE length (`>= 254 B`) -> payload at offset `84`
//! 2. Short EOF (`< 254 B`) -> 1-byte length prefix -> payload at offset `81` (`-3 B` shift)
//! 3. `upload.fileCdnRedirect` constructor detection (gated behind `cdn_supported`)
//! 4. `msg_container#73f1f8dc` wrapper unwrapping
//! 5. `gzip_packed#3072cfa1` bounded inflation (max `2 MiB` bomb guard)
//! 6. `rpc_error#2144ca19` parsing (`FLOOD_WAIT_X`, `FLOOD_PREMIUM_WAIT_X`,
//!    `FILE_REFERENCE_EXPIRED`, `FILE_MIGRATE_X`, `AUTH_KEY_UNREGISTERED`)

use std::io::Read;

use flate2::read::GzDecoder;
use thiserror::Error;

pub const TL_UPLOAD_FILE: u32 = 0x096a_18d5;
pub const TL_UPLOAD_FILE_CDN_REDIRECT: u32 = 0xf18c_da44;
pub const TL_RPC_RESULT: u32 = 0xf35c_6d01;
pub const TL_RPC_ERROR: u32 = 0x2144_ca19;
pub const TL_MSG_CONTAINER: u32 = 0x73f1_f8dc;
pub const TL_GZIP_PACKED: u32 = 0x3072_cfa1;

/// Size of the outer MTProto envelope (`auth_key_id[8] + msg_key[16]`).
pub const MTPROTO_ENVELOPE_LEN: usize = 24;

/// Payload offset for standard (`>= 254 B`) `upload.file` responses in a slab
/// starting at `auth_key_id`.
pub const STANDARD_FILE_PAYLOAD_OFFSET: usize = 84;

/// Payload offset for short EOF (`< 254 B`) `upload.file` responses (`-3 B` shift).
pub const SHORT_FILE_PAYLOAD_OFFSET: usize = 81;

/// Maximum inflated size for `gzip_packed` frames (2 MiB bomb guard).
pub const MAX_GZIP_INFLATE_BYTES: usize = 2 * 1024 * 1024;

const MAX_NESTING_DEPTH: usize = 4;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FrameError {
    #[error("frame truncated: needed {needed} bytes, have {available}")]
    Truncated { needed: usize, available: usize },
    #[error("unsupported or unexpected TL constructor 0x{0:08x}")]
    UnexpectedConstructor(u32),
    #[error("nested container/gzip depth exceeded {MAX_NESTING_DEPTH}")]
    MaxDepthExceeded,
    #[error("gzip_packed decompression failed: {0}")]
    GzipDecode(String),
    #[error("gzip_packed inflated size exceeded {max_bytes} byte limit")]
    GzipBombExceeded { max_bytes: usize },
    #[error("invalid UTF-8 in TL string")]
    InvalidUtf8,
    #[error("slab too small to shift short EOF payload of {payload_len} bytes to offset {STANDARD_FILE_PAYLOAD_OFFSET}")]
    SlabTooSmall { payload_len: usize },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcErrorKind {
    FloodWait(u32),
    FloodPremiumWait(u32),
    FileReferenceExpired,
    FileMigrate(u8),
    AuthKeyUnregistered,
    Other { code: i32, message: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedFrame {
    File {
        req_msg_id: i64,
        file_type_ctor: u32,
        mtime: i32,
        payload_offset: usize,
        payload_len: usize,
        is_short_eof: bool,
    },
    CdnRedirect {
        req_msg_id: i64,
        dc_id: i32,
        file_token: Vec<u8>,
        encryption_key: Vec<u8>,
        encryption_iv: Vec<u8>,
        supported: bool,
    },
    RpcError {
        req_msg_id: i64,
        error: RpcErrorKind,
        raw_code: i32,
        raw_message: String,
    },
    Container(Vec<ParsedFrame>),
    Gzipped(Box<ParsedFrame>),
}

/// Parse a decrypted MTProto frame starting at the 24-byte envelope
/// (`auth_key_id[8] + msg_key[16] + salt[8] + session_id[8] + msg_id[8] + seq_no[4] + len[4] + body`).
pub fn parse_decrypted_frame(frame: &[u8], cdn_supported: bool) -> Result<ParsedFrame, FrameError> {
    // 24 (envelope) + 32 (salt+session_id+msg_id+seq_no+len) = 56
    if frame.len() < MTPROTO_ENVELOPE_LEN + 32 {
        return Err(FrameError::Truncated {
            needed: MTPROTO_ENVELOPE_LEN + 32,
            available: frame.len(),
        });
    }
    let body_start = MTPROTO_ENVELOPE_LEN + 32;
    let body_len = read_u32_le(frame, MTPROTO_ENVELOPE_LEN + 28)? as usize;
    let body_end = body_start
        .checked_add(body_len)
        .filter(|&end| end <= frame.len())
        .ok_or(FrameError::Truncated {
            needed: body_start.saturating_add(body_len),
            available: frame.len(),
        })?;

    parse_tl_object(&frame[body_start..body_end], body_start, cdn_supported, 0)
}

/// Erratum E-3 helper: shift a short EOF (`< 254 B`) payload from offset `81`
/// onto the standard aligned offset `84` inside a mutable slab buffer.
pub fn shift_short_eof_to_aligned(slab: &mut [u8], payload_len: usize) -> Result<(), FrameError> {
    let dst_end = STANDARD_FILE_PAYLOAD_OFFSET
        .checked_add(payload_len)
        .filter(|&e| e <= slab.len())
        .ok_or(FrameError::SlabTooSmall { payload_len })?;
    let _ = dst_end;
    slab.copy_within(
        SHORT_FILE_PAYLOAD_OFFSET..SHORT_FILE_PAYLOAD_OFFSET + payload_len,
        STANDARD_FILE_PAYLOAD_OFFSET,
    );
    Ok(())
}

fn parse_tl_object(
    data: &[u8],
    base_offset: usize,
    cdn_supported: bool,
    depth: usize,
) -> Result<ParsedFrame, FrameError> {
    if depth > MAX_NESTING_DEPTH {
        return Err(FrameError::MaxDepthExceeded);
    }
    let ctor = read_u32_le(data, 0)?;
    match ctor {
        TL_RPC_RESULT => {
            let req_msg_id = read_i64_le(data, 4)?;
            let inner = &data[12..];
            parse_rpc_result_inner(inner, base_offset + 12, req_msg_id, cdn_supported, depth + 1)
        }
        TL_MSG_CONTAINER => parse_msg_container(&data[4..], base_offset + 4, cdn_supported, depth + 1),
        TL_GZIP_PACKED => parse_gzip_packed(&data[4..], cdn_supported, depth + 1),
        TL_RPC_ERROR => parse_rpc_error(data, 0),
        other => Err(FrameError::UnexpectedConstructor(other)),
    }
}

fn parse_rpc_result_inner(
    inner: &[u8],
    base_offset: usize,
    req_msg_id: i64,
    cdn_supported: bool,
    depth: usize,
) -> Result<ParsedFrame, FrameError> {
    if depth > MAX_NESTING_DEPTH {
        return Err(FrameError::MaxDepthExceeded);
    }
    let ctor = read_u32_le(inner, 0)?;
    match ctor {
        TL_UPLOAD_FILE => {
            let file_type_ctor = read_u32_le(inner, 4)?;
            let mtime = read_i32_le(inner, 8)?;
            let (rel_data_off, payload_len, is_short_eof) = read_tl_bytes_header(inner, 12)?;
            Ok(ParsedFrame::File {
                req_msg_id,
                file_type_ctor,
                mtime,
                payload_offset: base_offset + rel_data_off,
                payload_len,
                is_short_eof,
            })
        }
        TL_UPLOAD_FILE_CDN_REDIRECT => {
            let dc_id = read_i32_le(inner, 4)?;
            let mut pos = 8;
            let (file_token, next) = read_tl_bytes_owned(inner, pos)?;
            pos = next;
            let (encryption_key, next) = read_tl_bytes_owned(inner, pos)?;
            pos = next;
            let (encryption_iv, _) = read_tl_bytes_owned(inner, pos)?;
            Ok(ParsedFrame::CdnRedirect {
                req_msg_id,
                dc_id,
                file_token,
                encryption_key,
                encryption_iv,
                supported: cdn_supported,
            })
        }
        TL_RPC_ERROR => parse_rpc_error(inner, req_msg_id),
        TL_GZIP_PACKED => parse_gzip_packed(&inner[4..], cdn_supported, depth + 1),
        TL_MSG_CONTAINER => {
            parse_msg_container(&inner[4..], base_offset + 4, cdn_supported, depth + 1)
        }
        other => Err(FrameError::UnexpectedConstructor(other)),
    }
}

fn parse_msg_container(
    data: &[u8],
    base_offset: usize,
    cdn_supported: bool,
    depth: usize,
) -> Result<ParsedFrame, FrameError> {
    let count = read_u32_le(data, 0)? as usize;
    let mut pos = 4;
    let mut items = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        // message# msg_id:long seqno:int bytes:int body:Object
        if pos + 16 > data.len() {
            return Err(FrameError::Truncated {
                needed: pos + 16,
                available: data.len(),
            });
        }
        let _msg_id = read_i64_le(data, pos)?;
        let _seq_no = read_i32_le(data, pos + 8)?;
        let body_len = read_u32_le(data, pos + 12)? as usize;
        pos += 16;
        let body_end = pos
            .checked_add(body_len)
            .filter(|&e| e <= data.len())
            .ok_or(FrameError::Truncated {
                needed: pos.saturating_add(body_len),
                available: data.len(),
            })?;
        items.push(parse_tl_object(
            &data[pos..body_end],
            base_offset + pos,
            cdn_supported,
            depth,
        )?);
        pos = body_end;
    }
    Ok(ParsedFrame::Container(items))
}

fn parse_gzip_packed(
    data: &[u8],
    cdn_supported: bool,
    depth: usize,
) -> Result<ParsedFrame, FrameError> {
    let (data_off, data_len, _) = read_tl_bytes_header(data, 0)?;
    let compressed = &data[data_off..data_off + data_len];
    let decoder = GzDecoder::new(compressed);
    let mut limited = decoder.take((MAX_GZIP_INFLATE_BYTES + 1) as u64);
    let mut inflated = Vec::new();
    limited
        .read_to_end(&mut inflated)
        .map_err(|e| FrameError::GzipDecode(e.to_string()))?;
    if inflated.len() > MAX_GZIP_INFLATE_BYTES {
        return Err(FrameError::GzipBombExceeded {
            max_bytes: MAX_GZIP_INFLATE_BYTES,
        });
    }
    let inner = parse_tl_object(&inflated, 0, cdn_supported, depth)?;
    Ok(ParsedFrame::Gzipped(Box::new(inner)))
}

fn parse_rpc_error(data: &[u8], req_msg_id: i64) -> Result<ParsedFrame, FrameError> {
    let code = read_i32_le(data, 4)?;
    let (msg_bytes, _) = read_tl_bytes_owned(data, 8)?;
    let message = String::from_utf8(msg_bytes).map_err(|_| FrameError::InvalidUtf8)?;
    let error = classify_rpc_error(code, &message);
    Ok(ParsedFrame::RpcError {
        req_msg_id,
        error,
        raw_code: code,
        raw_message: message,
    })
}

fn classify_rpc_error(code: i32, message: &str) -> RpcErrorKind {
    if let Some(secs) = message
        .strip_prefix("FLOOD_PREMIUM_WAIT_")
        .and_then(|s| s.parse::<u32>().ok())
    {
        return RpcErrorKind::FloodPremiumWait(secs);
    }
    if let Some(secs) = message
        .strip_prefix("FLOOD_WAIT_")
        .and_then(|s| s.parse::<u32>().ok())
    {
        return RpcErrorKind::FloodWait(secs);
    }
    if message == "FILE_REFERENCE_EXPIRED" {
        return RpcErrorKind::FileReferenceExpired;
    }
    if let Some(dc) = message
        .strip_prefix("FILE_MIGRATE_")
        .and_then(|s| s.parse::<u8>().ok())
    {
        return RpcErrorKind::FileMigrate(dc);
    }
    if message == "AUTH_KEY_UNREGISTERED" {
        return RpcErrorKind::AuthKeyUnregistered;
    }
    RpcErrorKind::Other {
        code,
        message: message.to_owned(),
    }
}

/// Returns `(payload_start_offset, payload_len, is_short_eof)`.
fn read_tl_bytes_header(data: &[u8], pos: usize) -> Result<(usize, usize, bool), FrameError> {
    if pos >= data.len() {
        return Err(FrameError::Truncated {
            needed: pos + 1,
            available: data.len(),
        });
    }
    let first = data[pos];
    let (header_len, len, is_short) = if first == 0xfe {
        if pos + 4 > data.len() {
            return Err(FrameError::Truncated {
                needed: pos + 4,
                available: data.len(),
            });
        }
        let n = (data[pos + 1] as usize)
            | ((data[pos + 2] as usize) << 8)
            | ((data[pos + 3] as usize) << 16);
        (4, n, false)
    } else {
        (1, first as usize, true)
    };
    let start = pos + header_len;
    let end = start
        .checked_add(len)
        .filter(|&e| e <= data.len())
        .ok_or(FrameError::Truncated {
            needed: start.saturating_add(len),
            available: data.len(),
        })?;
    let _ = end;
    Ok((start, len, is_short))
}

/// Returns `(owned_bytes, next_4byte_aligned_pos)`.
fn read_tl_bytes_owned(data: &[u8], pos: usize) -> Result<(Vec<u8>, usize), FrameError> {
    let (start, len, is_short) = read_tl_bytes_header(data, pos)?;
    let prefix_len = if is_short { 1 } else { 4 };
    let total = prefix_len + len;
    let pad = (4 - (total % 4)) % 4;
    let next = pos + total + pad;
    if next > data.len() {
        return Err(FrameError::Truncated {
            needed: next,
            available: data.len(),
        });
    }
    Ok((data[start..start + len].to_vec(), next))
}

#[inline]
fn read_u32_le(data: &[u8], pos: usize) -> Result<u32, FrameError> {
    let end = pos + 4;
    let slice = data.get(pos..end).ok_or(FrameError::Truncated {
        needed: end,
        available: data.len(),
    })?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

#[inline]
fn read_i32_le(data: &[u8], pos: usize) -> Result<i32, FrameError> {
    read_u32_le(data, pos).map(|v| v as i32)
}

#[inline]
fn read_i64_le(data: &[u8], pos: usize) -> Result<i64, FrameError> {
    let end = pos + 8;
    let slice = data.get(pos..end).ok_or(FrameError::Truncated {
        needed: end,
        available: data.len(),
    })?;
    Ok(i64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;

    fn encode_tl_bytes(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        if payload.len() < 254 {
            out.push(payload.len() as u8);
        } else {
            out.push(0xfe);
            let n = payload.len();
            out.push((n & 0xff) as u8);
            out.push(((n >> 8) & 0xff) as u8);
            out.push(((n >> 16) & 0xff) as u8);
        }
        out.extend_from_slice(payload);
        let pad = (4 - (out.len() % 4)) % 4;
        out.resize(out.len() + pad, 0);
        out
    }

    fn wrap_mtproto_frame(body: &[u8]) -> Vec<u8> {
        let mut frame = vec![0u8; MTPROTO_ENVELOPE_LEN + 32];
        // message_data_length at envelope + 28
        frame[MTPROTO_ENVELOPE_LEN + 28..MTPROTO_ENVELOPE_LEN + 32]
            .copy_from_slice(&(body.len() as u32).to_le_bytes());
        frame.extend_from_slice(body);
        frame
    }

    fn build_rpc_result(req_msg_id: i64, inner: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&TL_RPC_RESULT.to_le_bytes());
        body.extend_from_slice(&req_msg_id.to_le_bytes());
        body.extend_from_slice(inner);
        body
    }

    fn build_upload_file_inner(file_type: u32, mtime: i32, payload: &[u8]) -> Vec<u8> {
        let mut inner = Vec::new();
        inner.extend_from_slice(&TL_UPLOAD_FILE.to_le_bytes());
        inner.extend_from_slice(&file_type.to_le_bytes());
        inner.extend_from_slice(&mtime.to_le_bytes());
        inner.extend_from_slice(&encode_tl_bytes(payload));
        inner
    }

    #[test]
    fn branch1_standard_upload_file_offset_84() {
        let payload: Vec<u8> = (0..512).map(|i| (i & 0xff) as u8).collect();
        let inner = build_upload_file_inner(0x02a8_7a59, 1_700_000_000, &payload);
        let frame = wrap_mtproto_frame(&build_rpc_result(99, &inner));

        match parse_decrypted_frame(&frame, false).unwrap() {
            ParsedFrame::File {
                req_msg_id,
                mtime,
                payload_offset,
                payload_len,
                is_short_eof,
                ..
            } => {
                assert_eq!(req_msg_id, 99);
                assert_eq!(mtime, 1_700_000_000);
                assert_eq!(payload_offset, STANDARD_FILE_PAYLOAD_OFFSET);
                assert_eq!(payload_len, 512);
                assert!(!is_short_eof);
                assert_eq!(&frame[payload_offset..payload_offset + payload_len], &payload[..]);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn branch2_short_eof_offset_81_and_shift() {
        let payload: Vec<u8> = (0..100u8).collect();
        let inner = build_upload_file_inner(0x02a8_7a59, 123, &payload);
        let mut frame = wrap_mtproto_frame(&build_rpc_result(7, &inner));

        match parse_decrypted_frame(&frame, false).unwrap() {
            ParsedFrame::File {
                payload_offset,
                payload_len,
                is_short_eof,
                ..
            } => {
                assert_eq!(payload_offset, SHORT_FILE_PAYLOAD_OFFSET);
                assert_eq!(payload_len, 100);
                assert!(is_short_eof);
                // Ensure slab has room for the +3B shift onto offset 84.
                frame.resize(STANDARD_FILE_PAYLOAD_OFFSET + payload_len, 0);
                shift_short_eof_to_aligned(&mut frame, payload_len).unwrap();
                assert_eq!(
                    &frame[STANDARD_FILE_PAYLOAD_OFFSET..STANDARD_FILE_PAYLOAD_OFFSET + payload_len],
                    &payload[..]
                );
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn branch3_cdn_redirect_detection() {
        let mut inner = Vec::new();
        inner.extend_from_slice(&TL_UPLOAD_FILE_CDN_REDIRECT.to_le_bytes());
        inner.extend_from_slice(&203i32.to_le_bytes());
        inner.extend_from_slice(&encode_tl_bytes(b"tok"));
        inner.extend_from_slice(&encode_tl_bytes(&[1u8; 32]));
        inner.extend_from_slice(&encode_tl_bytes(&[2u8; 16]));
        let frame = wrap_mtproto_frame(&build_rpc_result(55, &inner));

        match parse_decrypted_frame(&frame, false).unwrap() {
            ParsedFrame::CdnRedirect {
                req_msg_id,
                dc_id,
                file_token,
                supported,
                ..
            } => {
                assert_eq!(req_msg_id, 55);
                assert_eq!(dc_id, 203);
                assert_eq!(file_token, b"tok");
                assert!(!supported);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn branch4_msg_container_unwrap() {
        let err_inner = {
            let mut v = Vec::new();
            v.extend_from_slice(&TL_RPC_ERROR.to_le_bytes());
            v.extend_from_slice(&420i32.to_le_bytes());
            v.extend_from_slice(&encode_tl_bytes(b"FLOOD_WAIT_12"));
            v
        };
        let msg_body = build_rpc_result(101, &err_inner);

        let mut container = Vec::new();
        container.extend_from_slice(&TL_MSG_CONTAINER.to_le_bytes());
        container.extend_from_slice(&1u32.to_le_bytes());
        container.extend_from_slice(&1000i64.to_le_bytes());
        container.extend_from_slice(&1i32.to_le_bytes());
        container.extend_from_slice(&(msg_body.len() as u32).to_le_bytes());
        container.extend_from_slice(&msg_body);

        let frame = wrap_mtproto_frame(&container);
        match parse_decrypted_frame(&frame, false).unwrap() {
            ParsedFrame::Container(items) => {
                assert_eq!(items.len(), 1);
                assert!(matches!(
                    &items[0],
                    ParsedFrame::RpcError {
                        req_msg_id: 101,
                        error: RpcErrorKind::FloodWait(12),
                        ..
                    }
                ));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn branch5_gzip_packed_and_bomb_guard() {
        let payload = vec![0xabu8; 300];
        let rpc = build_rpc_result(88, &build_upload_file_inner(1, 2, &payload));
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(&rpc).unwrap();
        let gz = enc.finish().unwrap();

        let mut packed = Vec::new();
        packed.extend_from_slice(&TL_GZIP_PACKED.to_le_bytes());
        packed.extend_from_slice(&encode_tl_bytes(&gz));
        let frame = wrap_mtproto_frame(&packed);

        match parse_decrypted_frame(&frame, false).unwrap() {
            ParsedFrame::Gzipped(inner) => {
                assert!(matches!(*inner, ParsedFrame::File { payload_len: 300, .. }));
            }
            other => panic!("unexpected variant: {other:?}"),
        }

        // Bomb guard: 2 MiB + 1 KiB of zeros compresses tiny but must be rejected.
        let mut bomb_enc = GzEncoder::new(Vec::new(), Compression::fast());
        bomb_enc
            .write_all(&vec![0u8; MAX_GZIP_INFLATE_BYTES + 1024])
            .unwrap();
        let bomb_gz = bomb_enc.finish().unwrap();
        let mut bomb_packed = Vec::new();
        bomb_packed.extend_from_slice(&TL_GZIP_PACKED.to_le_bytes());
        bomb_packed.extend_from_slice(&encode_tl_bytes(&bomb_gz));
        let bomb_frame = wrap_mtproto_frame(&bomb_packed);
        assert_eq!(
            parse_decrypted_frame(&bomb_frame, false),
            Err(FrameError::GzipBombExceeded {
                max_bytes: MAX_GZIP_INFLATE_BYTES
            })
        );
    }

    #[test]
    fn branch6_rpc_error_variants() {
        let cases = [
            (420, "FLOOD_WAIT_30", RpcErrorKind::FloodWait(30)),
            (420, "FLOOD_PREMIUM_WAIT_15", RpcErrorKind::FloodPremiumWait(15)),
            (400, "FILE_REFERENCE_EXPIRED", RpcErrorKind::FileReferenceExpired),
            (303, "FILE_MIGRATE_4", RpcErrorKind::FileMigrate(4)),
            (401, "AUTH_KEY_UNREGISTERED", RpcErrorKind::AuthKeyUnregistered),
        ];
        for (code, msg, expected) in cases {
            let mut inner = Vec::new();
            inner.extend_from_slice(&TL_RPC_ERROR.to_le_bytes());
            inner.extend_from_slice(&(code as i32).to_le_bytes());
            inner.extend_from_slice(&encode_tl_bytes(msg.as_bytes()));
            let frame = wrap_mtproto_frame(&build_rpc_result(1, &inner));
            match parse_decrypted_frame(&frame, false).unwrap() {
                ParsedFrame::RpcError { error, .. } => assert_eq!(error, expected),
                other => panic!("unexpected variant: {other:?}"),
            }
        }
    }
}

//! Zero-unsafe Type Language (TL) reader/writer and core MTProto RPC
//! constructors/decoders for bot-client file streaming.

use thiserror::Error;

use crate::framing::{RpcErrorKind, TL_RPC_ERROR, TL_UPLOAD_FILE};

/// `upload.getFile#be5335be`
pub const TL_UPLOAD_GET_FILE: u32 = 0xbe53_35be;
/// `inputDocumentFileLocation#bad07584`
pub const TL_INPUT_DOCUMENT_FILE_LOCATION: u32 = 0xbad0_7584;
/// `inputPeerChannel#27bcbbfc`
pub const TL_INPUT_PEER_CHANNEL: u32 = 0x27bc_bbfc;
/// `channels.getMessages#ad8c9a23`
pub const TL_CHANNELS_GET_MESSAGES: u32 = 0xad8c_9a23;
/// `messages.getMessages#63c66506`
pub const TL_MESSAGES_GET_MESSAGES: u32 = 0x63c6_6506;
/// `inputMessageID#a676a322`
pub const TL_INPUT_MESSAGE_ID: u32 = 0xa676_a322;
/// `vector#1cb5c415`
pub const TL_VECTOR: u32 = 0x1cb5_c415;

/// Flag bit 0 of `upload.getFile`: request precise alignment handling.
pub const UPLOAD_GET_FILE_FLAG_PRECISE: u32 = 1 << 0;
/// Flag bit 1 of `upload.getFile`: indicate client supports CDN redirects.
pub const UPLOAD_GET_FILE_FLAG_CDN_SUPPORTED: u32 = 1 << 1;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TlError {
    #[error("TL buffer truncated: needed {needed} bytes, have {available}")]
    UnexpectedEof { needed: usize, available: usize },
    #[error("unexpected TL constructor 0x{actual:08x}, expected 0x{expected:08x}")]
    UnexpectedConstructor { expected: u32, actual: u32 },
    #[error("TL string is not valid UTF-8")]
    InvalidUtf8,
    #[error("TL byte string length {0} exceeds 24-bit wire limit")]
    BytesTooLong(usize),
}

/// Zero-unsafe little-endian TL writer with exact MTProto 4-byte padding.
#[derive(Debug, Default, Clone)]
pub struct TlWriter {
    buf: Vec<u8>,
}

impl TlWriter {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
        }
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    #[inline]
    pub fn into_vec(self) -> Vec<u8> {
        self.buf
    }

    #[inline]
    pub fn write_constructor(&mut self, ctor: u32) {
        self.write_u32(ctor);
    }

    #[inline]
    pub fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    #[inline]
    pub fn write_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    #[inline]
    pub fn write_u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    #[inline]
    pub fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    #[inline]
    pub fn write_raw(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// Encode a TL byte string:
    /// - `len < 254`: 1-byte length prefix + bytes + zero padding to 4-byte boundary.
    /// - `len >= 254`: `0xfe` + 3-byte LE length + bytes + zero padding to 4-byte boundary.
    pub fn write_bytes(&mut self, data: &[u8]) -> Result<(), TlError> {
        let len = data.len();
        if len > 0x00ff_ffff {
            return Err(TlError::BytesTooLong(len));
        }

        let header_len = if len < 254 {
            self.buf.push(len as u8);
            1
        } else {
            self.buf.push(0xfe);
            self.buf.push((len & 0xff) as u8);
            self.buf.push(((len >> 8) & 0xff) as u8);
            self.buf.push(((len >> 16) & 0xff) as u8);
            4
        };

        self.buf.extend_from_slice(data);
        let pad = (4 - ((header_len + len) % 4)) % 4;
        if pad > 0 {
            self.buf.resize(self.buf.len() + pad, 0);
        }
        Ok(())
    }

    /// Encode a UTF-8 TL string using `write_bytes`.
    pub fn write_string(&mut self, s: &str) -> Result<(), TlError> {
        self.write_bytes(s.as_bytes())
    }
}

/// Zero-unsafe little-endian TL reader borrowing from an input slice.
#[derive(Debug, Clone)]
pub struct TlReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> TlReader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    pub fn position(&self) -> usize {
        self.pos
    }

    #[inline]
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.remaining() == 0
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], TlError> {
        let end = self.pos.checked_add(n).ok_or(TlError::UnexpectedEof {
            needed: usize::MAX,
            available: self.buf.len(),
        })?;
        if end > self.buf.len() {
            return Err(TlError::UnexpectedEof {
                needed: end,
                available: self.buf.len(),
            });
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub fn read_u32(&mut self) -> Result<u32, TlError> {
        let s = self.take(4)?;
        Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }

    pub fn read_i32(&mut self) -> Result<i32, TlError> {
        self.read_u32().map(|v| v as i32)
    }

    pub fn read_u64(&mut self) -> Result<u64, TlError> {
        let s = self.take(8)?;
        Ok(u64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    pub fn read_i64(&mut self) -> Result<i64, TlError> {
        self.read_u64().map(|v| v as i64)
    }

    pub fn expect_constructor(&mut self, expected: u32) -> Result<(), TlError> {
        let actual = self.read_u32()?;
        if actual != expected {
            return Err(TlError::UnexpectedConstructor { expected, actual });
        }
        Ok(())
    }

    /// Zero-copy decode of a TL byte string, advancing past its 4-byte alignment padding.
    pub fn read_bytes(&mut self) -> Result<&'a [u8], TlError> {
        let first = self.take(1)?[0];
        let (header_len, len) = if first == 0xfe {
            let ext = self.take(3)?;
            let n = (ext[0] as usize) | ((ext[1] as usize) << 8) | ((ext[2] as usize) << 16);
            (4, n)
        } else {
            (1, first as usize)
        };

        let payload = self.take(len)?;
        let pad = (4 - ((header_len + len) % 4)) % 4;
        if pad > 0 {
            let _ = self.take(pad)?;
        }
        Ok(payload)
    }

    pub fn read_bytes_owned(&mut self) -> Result<Vec<u8>, TlError> {
        Ok(self.read_bytes()?.to_vec())
    }

    pub fn read_string(&mut self) -> Result<String, TlError> {
        let bytes = self.read_bytes()?;
        String::from_utf8(bytes.to_vec()).map_err(|_| TlError::InvalidUtf8)
    }
}

/// `inputDocumentFileLocation#bad07584`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputDocumentFileLocation {
    pub id: i64,
    pub access_hash: i64,
    pub file_reference: Vec<u8>,
    pub thumb_size: String,
}

impl InputDocumentFileLocation {
    pub fn encode(&self, w: &mut TlWriter) -> Result<(), TlError> {
        w.write_constructor(TL_INPUT_DOCUMENT_FILE_LOCATION);
        w.write_i64(self.id);
        w.write_i64(self.access_hash);
        w.write_bytes(&self.file_reference)?;
        w.write_string(&self.thumb_size)?;
        Ok(())
    }

    pub fn decode(r: &mut TlReader<'_>) -> Result<Self, TlError> {
        r.expect_constructor(TL_INPUT_DOCUMENT_FILE_LOCATION)?;
        Ok(Self {
            id: r.read_i64()?,
            access_hash: r.read_i64()?,
            file_reference: r.read_bytes_owned()?,
            thumb_size: r.read_string()?,
        })
    }
}

/// `inputPeerChannel#27bcbbfc`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputPeerChannel {
    pub channel_id: i64,
    pub access_hash: i64,
}

impl InputPeerChannel {
    pub fn encode(&self, w: &mut TlWriter) {
        w.write_constructor(TL_INPUT_PEER_CHANNEL);
        w.write_i64(self.channel_id);
        w.write_i64(self.access_hash);
    }

    pub fn decode(r: &mut TlReader<'_>) -> Result<Self, TlError> {
        r.expect_constructor(TL_INPUT_PEER_CHANNEL)?;
        Ok(Self {
            channel_id: r.read_i64()?,
            access_hash: r.read_i64()?,
        })
    }
}

/// `upload.getFile#be5335be`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadGetFile {
    pub precise: bool,
    pub cdn_supported: bool,
    pub location: InputDocumentFileLocation,
    pub offset: i64,
    pub limit: i32,
}

impl UploadGetFile {
    #[inline]
    pub fn flags(&self) -> u32 {
        let mut f = 0u32;
        if self.precise {
            f |= UPLOAD_GET_FILE_FLAG_PRECISE;
        }
        if self.cdn_supported {
            f |= UPLOAD_GET_FILE_FLAG_CDN_SUPPORTED;
        }
        f
    }

    pub fn encode(&self, w: &mut TlWriter) -> Result<(), TlError> {
        w.write_constructor(TL_UPLOAD_GET_FILE);
        w.write_u32(self.flags());
        self.location.encode(w)?;
        w.write_i64(self.offset);
        w.write_i32(self.limit);
        Ok(())
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, TlError> {
        let mut w = TlWriter::with_capacity(64 + self.location.file_reference.len());
        self.encode(&mut w)?;
        Ok(w.into_vec())
    }
}

/// `channels.getMessages#ad8c9a23`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelsGetMessages {
    pub channel: InputPeerChannel,
    pub message_ids: Vec<i32>,
}

impl ChannelsGetMessages {
    pub fn encode(&self, w: &mut TlWriter) {
        w.write_constructor(TL_CHANNELS_GET_MESSAGES);
        self.channel.encode(w);
        w.write_constructor(TL_VECTOR);
        w.write_u32(self.message_ids.len() as u32);
        for &msg_id in &self.message_ids {
            w.write_constructor(TL_INPUT_MESSAGE_ID);
            w.write_i32(msg_id);
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut w = TlWriter::with_capacity(32 + self.message_ids.len() * 8);
        self.encode(&mut w);
        w.into_vec()
    }
}

/// `messages.getMessages#63c66506`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessagesGetMessages {
    pub message_ids: Vec<i32>,
}

impl MessagesGetMessages {
    pub fn encode(&self, w: &mut TlWriter) {
        w.write_constructor(TL_MESSAGES_GET_MESSAGES);
        w.write_constructor(TL_VECTOR);
        w.write_u32(self.message_ids.len() as u32);
        for &msg_id in &self.message_ids {
            w.write_constructor(TL_INPUT_MESSAGE_ID);
            w.write_i32(msg_id);
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut w = TlWriter::with_capacity(16 + self.message_ids.len() * 8);
        self.encode(&mut w);
        w.into_vec()
    }
}

/// Decoded `upload.file#096a18d5` response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadFileResponse {
    pub file_type_ctor: u32,
    pub mtime: i32,
    pub bytes: Vec<u8>,
}

impl UploadFileResponse {
    pub fn decode(data: &[u8]) -> Result<Self, TlError> {
        let mut r = TlReader::new(data);
        Self::decode_from(&mut r)
    }

    pub fn decode_from(r: &mut TlReader<'_>) -> Result<Self, TlError> {
        r.expect_constructor(TL_UPLOAD_FILE)?;
        let file_type_ctor = r.read_u32()?;
        let mtime = r.read_i32()?;
        let bytes = r.read_bytes_owned()?;
        Ok(Self {
            file_type_ctor,
            mtime,
            bytes,
        })
    }
}

/// Decoded `rpc_error#2144ca19` response with classified `RpcErrorKind`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcErrorResponse {
    pub code: i32,
    pub message: String,
    pub kind: RpcErrorKind,
}

impl RpcErrorResponse {
    pub fn decode(data: &[u8]) -> Result<Self, TlError> {
        let mut r = TlReader::new(data);
        Self::decode_from(&mut r)
    }

    pub fn decode_from(r: &mut TlReader<'_>) -> Result<Self, TlError> {
        r.expect_constructor(TL_RPC_ERROR)?;
        let code = r.read_i32()?;
        let message = r.read_string()?;
        let kind = classify_rpc_error_message(code, &message);
        Ok(Self {
            code,
            message,
            kind,
        })
    }
}

/// Classify a Telegram RPC error message string into `RpcErrorKind`.
pub fn classify_rpc_error_message(code: i32, message: &str) -> RpcErrorKind {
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

/// Decode a bare TL response that is either `upload.file` or `rpc_error`.
pub fn decode_upload_response(
    data: &[u8],
) -> Result<Result<UploadFileResponse, RpcErrorResponse>, TlError> {
    let mut r = TlReader::new(data);
    let ctor = r.read_u32()?;
    match ctor {
        TL_UPLOAD_FILE => {
            let file_type_ctor = r.read_u32()?;
            let mtime = r.read_i32()?;
            let bytes = r.read_bytes_owned()?;
            Ok(Ok(UploadFileResponse {
                file_type_ctor,
                mtime,
                bytes,
            }))
        }
        TL_RPC_ERROR => {
            let code = r.read_i32()?;
            let message = r.read_string()?;
            let kind = classify_rpc_error_message(code, &message);
            Ok(Err(RpcErrorResponse {
                code,
                message,
                kind,
            }))
        }
        other => Err(TlError::UnexpectedConstructor {
            expected: TL_UPLOAD_FILE,
            actual: other,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tl_bytes_padding_short_and_long() {
        // Test every alignment remainder mod 4 for short (< 254) and long (>= 254).
        for len in [0usize, 1, 2, 3, 4, 5, 253, 254, 255, 256, 257, 512] {
            let payload: Vec<u8> = (0..len).map(|i| (i & 0xff) as u8).collect();
            let mut w = TlWriter::new();
            w.write_bytes(&payload).unwrap();
            assert_eq!(w.len() % 4, 0, "encoded TL bytes must be 4-byte aligned for len={len}");

            let mut r = TlReader::new(w.as_slice());
            let decoded = r.read_bytes().unwrap();
            assert_eq!(decoded, payload.as_slice());
            assert!(r.is_empty());
        }
    }

    #[test]
    fn upload_get_file_serialization_and_flags() {
        let req = UploadGetFile {
            precise: true,
            cdn_supported: false,
            location: InputDocumentFileLocation {
                id: 9876543210,
                access_hash: -123456789,
                file_reference: vec![0x01, 0x02, 0x03, 0x04, 0x05],
                thumb_size: String::new(),
            },
            offset: 1_048_576,
            limit: 524_288,
        };
        let bytes = req.to_bytes().unwrap();
        assert_eq!(bytes.len() % 4, 0);

        let mut r = TlReader::new(&bytes);
        assert_eq!(r.read_u32().unwrap(), TL_UPLOAD_GET_FILE);
        assert_eq!(r.read_u32().unwrap(), UPLOAD_GET_FILE_FLAG_PRECISE);
        let loc = InputDocumentFileLocation::decode(&mut r).unwrap();
        assert_eq!(loc, req.location);
        assert_eq!(r.read_i64().unwrap(), 1_048_576);
        assert_eq!(r.read_i32().unwrap(), 524_288);
        assert!(r.is_empty());
    }

    #[test]
    fn channels_and_messages_get_messages_serialization() {
        let req = ChannelsGetMessages {
            channel: InputPeerChannel {
                channel_id: 2_000_123_456,
                access_hash: -42,
            },
            message_ids: vec![10, 20],
        };
        let bytes = req.to_bytes();
        let mut r = TlReader::new(&bytes);
        assert_eq!(r.read_u32().unwrap(), TL_CHANNELS_GET_MESSAGES);
        assert_eq!(InputPeerChannel::decode(&mut r).unwrap(), req.channel);
        assert_eq!(r.read_u32().unwrap(), TL_VECTOR);
        assert_eq!(r.read_u32().unwrap(), 2);
        assert_eq!(r.read_u32().unwrap(), TL_INPUT_MESSAGE_ID);
        assert_eq!(r.read_i32().unwrap(), 10);
        assert_eq!(r.read_u32().unwrap(), TL_INPUT_MESSAGE_ID);
        assert_eq!(r.read_i32().unwrap(), 20);
        assert!(r.is_empty());

        let mreq = MessagesGetMessages {
            message_ids: vec![7],
        };
        let mbytes = mreq.to_bytes();
        let mut mr = TlReader::new(&mbytes);
        assert_eq!(mr.read_u32().unwrap(), TL_MESSAGES_GET_MESSAGES);
        assert_eq!(mr.read_u32().unwrap(), TL_VECTOR);
        assert_eq!(mr.read_u32().unwrap(), 1);
        assert_eq!(mr.read_u32().unwrap(), TL_INPUT_MESSAGE_ID);
        assert_eq!(mr.read_i32().unwrap(), 7);
        assert!(mr.is_empty());
    }

    #[test]
    fn upload_file_and_rpc_error_decoding() {
        let payload: Vec<u8> = (0..300).map(|i| (i & 0xff) as u8).collect();
        let mut w = TlWriter::new();
        w.write_constructor(TL_UPLOAD_FILE);
        w.write_u32(0x02a8_7a59); // storage.filePartial
        w.write_i32(1_700_000_042);
        w.write_bytes(&payload).unwrap();

        match decode_upload_response(w.as_slice()).unwrap() {
            Ok(resp) => {
                assert_eq!(resp.file_type_ctor, 0x02a8_7a59);
                assert_eq!(resp.mtime, 1_700_000_042);
                assert_eq!(resp.bytes, payload);
            }
            Err(e) => panic!("expected upload.file, got rpc_error: {e:?}"),
        }

        let cases = [
            (420, "FLOOD_WAIT_42", RpcErrorKind::FloodWait(42)),
            (303, "FILE_MIGRATE_4", RpcErrorKind::FileMigrate(4)),
            (400, "FILE_REFERENCE_EXPIRED", RpcErrorKind::FileReferenceExpired),
        ];
        for (code, msg, expected_kind) in cases {
            let mut ew = TlWriter::new();
            ew.write_constructor(TL_RPC_ERROR);
            ew.write_i32(code);
            ew.write_string(msg).unwrap();
            match decode_upload_response(ew.as_slice()).unwrap() {
                Err(err) => {
                    assert_eq!(err.code, code);
                    assert_eq!(err.message, msg);
                    assert_eq!(err.kind, expected_kind);
                }
                Ok(ok) => panic!("expected rpc_error, got upload.file: {ok:?}"),
            }
        }
    }
}

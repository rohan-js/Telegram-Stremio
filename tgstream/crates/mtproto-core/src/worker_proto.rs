//! Fixed-width binary IPC protocol for the `tgstream` worker relay / Unix socket.
//!
//! - `WorkerRequestHeader`: 48 bytes (compile-time verified)
//! - `WorkerResponseHeader`: 16 bytes (compile-time verified)
//! - BLAKE3 keyed MAC challenge-response authentication (`subtle::ConstantTimeEq`)

use subtle::ConstantTimeEq;
use thiserror::Error;

pub const WORKER_PROTO_MAGIC: [u8; 4] = *b"TGSR";
pub const WORKER_PROTO_VERSION: u16 = 1;
pub const WORKER_REQ_HEADER_LEN: usize = 48;
pub const WORKER_RESP_HEADER_LEN: usize = 16;

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum ProtoError {
    #[error("invalid protocol magic")]
    BadMagic,
    #[error("unsupported protocol version {0}")]
    UnsupportedVersion(u16),
}

#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerOp {
    FetchChunk = 1,
    Ping = 2,
    AuthChallenge = 3,
}

#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStatus {
    Ok = 0,
    ErrBadRequest = 1,
    ErrUnauthorized = 2,
    ErrFloodWait = 3,
    ErrNotFound = 4,
    ErrInternal = 5,
}

/// Fixed 48-byte request header (serialized explicitly as little-endian).
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerRequestHeader {
    pub magic: [u8; 4],
    pub version: u16,
    pub op: u16,
    pub req_id: u64,
    pub chat_id: i64,
    pub msg_id: i64,
    pub offset: u64,
    pub limit: u32,
    pub dc_id: u8,
    pub lane: u8,
    pub flags: u16,
}

const _: () = assert!(core::mem::size_of::<WorkerRequestHeader>() == WORKER_REQ_HEADER_LEN);

impl WorkerRequestHeader {
    pub fn new(
        op: WorkerOp,
        req_id: u64,
        chat_id: i64,
        msg_id: i64,
        offset: u64,
        limit: u32,
        dc_id: u8,
        lane: u8,
    ) -> Self {
        Self {
            magic: WORKER_PROTO_MAGIC,
            version: WORKER_PROTO_VERSION,
            op: op as u16,
            req_id,
            chat_id,
            msg_id,
            offset,
            limit,
            dc_id,
            lane,
            flags: 0,
        }
    }

    pub fn to_bytes(&self) -> [u8; WORKER_REQ_HEADER_LEN] {
        let mut out = [0u8; WORKER_REQ_HEADER_LEN];
        out[0..4].copy_from_slice(&self.magic);
        out[4..6].copy_from_slice(&self.version.to_le_bytes());
        out[6..8].copy_from_slice(&self.op.to_le_bytes());
        out[8..16].copy_from_slice(&self.req_id.to_le_bytes());
        out[16..24].copy_from_slice(&self.chat_id.to_le_bytes());
        out[24..32].copy_from_slice(&self.msg_id.to_le_bytes());
        out[32..40].copy_from_slice(&self.offset.to_le_bytes());
        out[40..44].copy_from_slice(&self.limit.to_le_bytes());
        out[44] = self.dc_id;
        out[45] = self.lane;
        out[46..48].copy_from_slice(&self.flags.to_le_bytes());
        out
    }

    pub fn from_bytes(buf: &[u8; WORKER_REQ_HEADER_LEN]) -> Result<Self, ProtoError> {
        let magic = [buf[0], buf[1], buf[2], buf[3]];
        if magic != WORKER_PROTO_MAGIC {
            return Err(ProtoError::BadMagic);
        }
        let version = u16::from_le_bytes([buf[4], buf[5]]);
        if version != WORKER_PROTO_VERSION {
            return Err(ProtoError::UnsupportedVersion(version));
        }
        Ok(Self {
            magic,
            version,
            op: u16::from_le_bytes([buf[6], buf[7]]),
            req_id: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            chat_id: i64::from_le_bytes(buf[16..24].try_into().unwrap()),
            msg_id: i64::from_le_bytes(buf[24..32].try_into().unwrap()),
            offset: u64::from_le_bytes(buf[32..40].try_into().unwrap()),
            limit: u32::from_le_bytes(buf[40..44].try_into().unwrap()),
            dc_id: buf[44],
            lane: buf[45],
            flags: u16::from_le_bytes([buf[46], buf[47]]),
        })
    }
}

/// Fixed 16-byte response header (serialized explicitly as little-endian).
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerResponseHeader {
    pub req_id: u64,
    pub payload_len: u32,
    pub status: u16,
    pub flags: u16,
}

const _: () = assert!(core::mem::size_of::<WorkerResponseHeader>() == WORKER_RESP_HEADER_LEN);

impl WorkerResponseHeader {
    pub fn new(req_id: u64, payload_len: u32, status: WorkerStatus) -> Self {
        Self {
            req_id,
            payload_len,
            status: status as u16,
            flags: 0,
        }
    }

    pub fn to_bytes(&self) -> [u8; WORKER_RESP_HEADER_LEN] {
        let mut out = [0u8; WORKER_RESP_HEADER_LEN];
        out[0..8].copy_from_slice(&self.req_id.to_le_bytes());
        out[8..12].copy_from_slice(&self.payload_len.to_le_bytes());
        out[12..14].copy_from_slice(&self.status.to_le_bytes());
        out[14..16].copy_from_slice(&self.flags.to_le_bytes());
        out
    }

    pub fn from_bytes(buf: &[u8; WORKER_RESP_HEADER_LEN]) -> Self {
        Self {
            req_id: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            payload_len: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
            status: u16::from_le_bytes([buf[12], buf[13]]),
            flags: u16::from_le_bytes([buf[14], buf[15]]),
        }
    }
}

/// Compute a keyed BLAKE3 MAC for worker challenge-response authentication.
pub fn compute_auth_mac(shared_key: &[u8; 32], challenge: &[u8; 32], context: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_keyed(shared_key);
    hasher.update(challenge);
    hasher.update(context);
    *hasher.finalize().as_bytes()
}

/// Verify a keyed BLAKE3 MAC in constant time.
pub fn verify_auth_mac(
    shared_key: &[u8; 32],
    challenge: &[u8; 32],
    context: &[u8],
    expected_tag: &[u8; 32],
) -> bool {
    let actual = compute_auth_mac(shared_key, challenge, context);
    actual.ct_eq(expected_tag).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_header_round_trip() {
        let hdr = WorkerRequestHeader::new(
            WorkerOp::FetchChunk,
            42,
            -1001234567890,
            777,
            1_048_576,
            524_288,
            4,
            1,
        );
        let bytes = hdr.to_bytes();
        assert_eq!(bytes.len(), 48);
        let decoded = WorkerRequestHeader::from_bytes(&bytes).unwrap();
        assert_eq!(decoded, hdr);
    }

    #[test]
    fn request_header_rejects_bad_magic_and_version() {
        let mut bytes = WorkerRequestHeader::new(WorkerOp::Ping, 1, 0, 0, 0, 0, 0, 0).to_bytes();
        bytes[0] = b'X';
        assert_eq!(WorkerRequestHeader::from_bytes(&bytes), Err(ProtoError::BadMagic));

        let mut bad_ver = WorkerRequestHeader::new(WorkerOp::Ping, 1, 0, 0, 0, 0, 0, 0).to_bytes();
        bad_ver[4..6].copy_from_slice(&99u16.to_le_bytes());
        assert_eq!(
            WorkerRequestHeader::from_bytes(&bad_ver),
            Err(ProtoError::UnsupportedVersion(99))
        );
    }

    #[test]
    fn response_header_round_trip() {
        let resp = WorkerResponseHeader::new(42, 524_288, WorkerStatus::Ok);
        let bytes = resp.to_bytes();
        assert_eq!(bytes.len(), 16);
        assert_eq!(WorkerResponseHeader::from_bytes(&bytes), resp);
    }

    #[test]
    fn blake3_mac_verify() {
        let key = [0x11u8; 32];
        let challenge = [0x22u8; 32];
        let mac = compute_auth_mac(&key, &challenge, b"box-b-relay");
        assert!(verify_auth_mac(&key, &challenge, b"box-b-relay", &mac));
        assert!(!verify_auth_mac(&key, &challenge, b"wrong-ctx", &mac));
        let mut bad = mac;
        bad[31] ^= 0xff;
        assert!(!verify_auth_mac(&key, &challenge, b"box-b-relay", &bad));
    }
}

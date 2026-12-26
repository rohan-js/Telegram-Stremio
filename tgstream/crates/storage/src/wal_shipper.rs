//! Compressed, authenticated WAL batch shipper and nightly scrub SQL helper.

use std::io::Cursor;

use serde::{Deserialize, Serialize};

use crate::{
    crypto_box::{derive_key, open_aead, seal_aead, DOMAIN_BACKUP_AEAD},
    StorageError,
};

/// Envelope schema version.
pub const WAL_ENVELOPE_VERSION: u8 = 1;

/// Default zstd compression level balanced for the 956 MiB Oracle Micro VPS.
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

/// Hard upper bound on a single decompressed WAL batch (64 MiB) to guard
/// against corrupted length fields or decompression bombs.
const MAX_WAL_BATCH_RAW_BYTES: u64 = 64 * 1024 * 1024;

/// Encrypted, zstd-compressed WAL batch tagged with a BLAKE3 digest of the
/// uncompressed payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalBatchEnvelope {
    pub version: u8,
    pub sequence: u64,
    pub timestamp_unix: u64,
    pub raw_len: u64,
    pub blake3_digest: [u8; 32],
    pub ciphertext: Vec<u8>,
}

impl WalBatchEnvelope {
    /// Deterministic Associated Authenticated Data binding envelope metadata
    /// to the AES-256-GCM tag.
    fn aad_bytes(&self) -> Vec<u8> {
        let mut aad = Vec::with_capacity(1 + 8 + 8 + 8 + 32);
        aad.push(self.version);
        aad.extend_from_slice(&self.sequence.to_be_bytes());
        aad.extend_from_slice(&self.timestamp_unix.to_be_bytes());
        aad.extend_from_slice(&self.raw_len.to_be_bytes());
        aad.extend_from_slice(&self.blake3_digest);
        aad
    }
}

/// Computes the BLAKE3 digest of `raw_bytes`, compresses them with `zstd`, and
/// seals the compressed payload using the HKDF-derived `backup_aead` key.
pub fn seal_wal_batch(
    master_key: &[u8],
    sequence: u64,
    timestamp_unix: u64,
    raw_bytes: &[u8],
    zstd_level: i32,
) -> Result<WalBatchEnvelope, StorageError> {
    let raw_len = raw_bytes.len() as u64;
    if raw_len > MAX_WAL_BATCH_RAW_BYTES {
        return Err(StorageError::WalIntegrity(format!(
            "raw wal batch exceeds max size ({raw_len} > {MAX_WAL_BATCH_RAW_BYTES})"
        )));
    }

    let digest = blake3::hash(raw_bytes);
    let compressed = zstd::encode_all(Cursor::new(raw_bytes), zstd_level)?;

    let mut envelope = WalBatchEnvelope {
        version: WAL_ENVELOPE_VERSION,
        sequence,
        timestamp_unix,
        raw_len,
        blake3_digest: *digest.as_bytes(),
        ciphertext: Vec::new(),
    };

    let aad = envelope.aad_bytes();
    let backup_key = derive_key(master_key, DOMAIN_BACKUP_AEAD)?;
    envelope.ciphertext = seal_aead(&backup_key, &compressed, &aad)?;
    Ok(envelope)
}

/// Authenticates an envelope with `backup_aead`, decompresses the `zstd`
/// stream, checks `raw_len`, and verifies the `blake3` digest matches.
pub fn open_and_verify_wal_batch(
    master_key: &[u8],
    envelope: &WalBatchEnvelope,
) -> Result<Vec<u8>, StorageError> {
    if envelope.version != WAL_ENVELOPE_VERSION {
        return Err(StorageError::WalIntegrity(format!(
            "unsupported wal envelope version {}",
            envelope.version
        )));
    }
    if envelope.raw_len > MAX_WAL_BATCH_RAW_BYTES {
        return Err(StorageError::WalIntegrity(format!(
            "declared raw_len exceeds max size ({} > {MAX_WAL_BATCH_RAW_BYTES})",
            envelope.raw_len
        )));
    }

    let aad = envelope.aad_bytes();
    let backup_key = derive_key(master_key, DOMAIN_BACKUP_AEAD)?;
    let compressed = open_aead(&backup_key, &envelope.ciphertext, &aad)?;

    let raw = zstd::decode_all(Cursor::new(compressed.as_slice()))?;
    if raw.len() as u64 != envelope.raw_len {
        return Err(StorageError::WalIntegrity(format!(
            "raw length mismatch: expected {}, got {}",
            envelope.raw_len,
            raw.len()
        )));
    }

    let actual_digest = blake3::hash(&raw);
    if actual_digest.as_bytes() != &envelope.blake3_digest {
        return Err(StorageError::WalIntegrity(
            "blake3 digest mismatch".to_string(),
        ));
    }

    Ok(raw)
}

/// Returns the SQL run against a cloned snapshot before nightly off-site
/// backup shipping so sensitive keys and encrypted settings are scrubbed.
pub fn nightly_scrub_sql() -> &'static str {
    "DELETE FROM bot_auth_keys; DELETE FROM settings WHERE is_encrypted = 1; VACUUM;"
}

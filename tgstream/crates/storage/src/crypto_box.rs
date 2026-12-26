//! HKDF-SHA256 domain-separated key derivation and AES-256-GCM AEAD envelope
//! helpers with automatic `zeroize` on drop — closing `CVE-2026-109426`.
//!
//! Wire format for sealed blobs:
//! `12-byte random nonce (OsRng) || ciphertext || 16-byte GCM authentication tag`.

use std::fmt;

use aes_gcm::{
    aead::{Aead, Payload},
    Aes256Gcm, KeyInit, Nonce,
};
use hkdf::Hkdf;
use rand::{rngs::OsRng, RngCore};
use sha2::Sha256;
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::StorageError;

/// Length of an AES-256 / HMAC-SHA256 derived key in bytes.
pub const KEY_LEN: usize = 32;

/// Length of the random AES-256-GCM nonce prefix in bytes.
pub const GCM_NONCE_LEN: usize = 12;

/// Length of the AES-256-GCM authentication tag suffix in bytes.
pub const GCM_TAG_LEN: usize = 16;

/// HKDF domain separation label for session/bot auth key AEAD sealing.
pub const DOMAIN_SESSION_AEAD: &[u8] = b"tgstream:v3:session_aead";

/// HKDF domain separation label for WAL backup archive AEAD sealing.
pub const DOMAIN_BACKUP_AEAD: &[u8] = b"tgstream:v3:backup_aead";

/// HKDF domain separation label for signed streaming URL HMAC keys.
pub const DOMAIN_URL_HMAC: &[u8] = b"tgstream:v3:url_hmac";

/// A 256-bit domain-separated key that is zeroized when dropped.
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct DerivedKey([u8; KEY_LEN]);

impl DerivedKey {
    /// Exposes the raw 32-byte key slice for cryptographic operations.
    pub fn as_bytes(&self) -> &[u8; KEY_LEN] {
        &self.0
    }
}

impl fmt::Debug for DerivedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DerivedKey([REDACTED])")
    }
}

/// Derives a 32-byte domain-separated subkey from `master_key` using
/// HKDF-SHA256 with empty salt and `domain` as the `info` context.
pub fn derive_key(master_key: &[u8], domain: &[u8]) -> Result<DerivedKey, StorageError> {
    if master_key.len() < KEY_LEN {
        return Err(StorageError::InvalidKeyLength {
            expected: KEY_LEN,
            actual: master_key.len(),
        });
    }
    let hk = Hkdf::<Sha256>::new(None, master_key);
    let mut okm = [0u8; KEY_LEN];
    hk.expand(domain, &mut okm)
        .map_err(|e| StorageError::Crypto(format!("hkdf expand failed: {e}")))?;
    Ok(DerivedKey(okm))
}

/// Seals `plaintext` with AES-256-GCM using a fresh 12-byte random nonce and
/// returns `nonce (12 B) || ciphertext || tag (16 B)`.
pub fn seal_aead(
    key: &DerivedKey,
    plaintext: &[u8],
    aad: &[u8],
) -> Result<Vec<u8>, StorageError> {
    let cipher = Aes256Gcm::new_from_slice(key.as_bytes())
        .map_err(|e| StorageError::Crypto(format!("cipher init failed: {e}")))?;

    let mut nonce_bytes = [0u8; GCM_NONCE_LEN];
    OsRng.fill_bytes(&mut nonce_bytes);
    let nonce = Nonce::from_slice(&nonce_bytes);

    let ciphertext = cipher
        .encrypt(
            nonce,
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|e| StorageError::Crypto(format!("aead encrypt failed: {e}")))?;

    let mut out = Vec::with_capacity(GCM_NONCE_LEN + ciphertext.len());
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Opens and authenticates a sealed blob produced by [`seal_aead`].
/// Returns plaintext wrapped in [`Zeroizing`] so memory is scrubbed on drop.
pub fn open_aead(
    key: &DerivedKey,
    sealed: &[u8],
    aad: &[u8],
) -> Result<Zeroizing<Vec<u8>>, StorageError> {
    let min_len = GCM_NONCE_LEN + GCM_TAG_LEN;
    if sealed.len() < min_len {
        return Err(StorageError::InvalidSealedPayload(format!(
            "expected at least {min_len} bytes, got {}",
            sealed.len()
        )));
    }

    let (nonce_bytes, ciphertext) = sealed.split_at(GCM_NONCE_LEN);
    let cipher = Aes256Gcm::new_from_slice(key.as_bytes())
        .map_err(|e| StorageError::Crypto(format!("cipher init failed: {e}")))?;
    let nonce = Nonce::from_slice(nonce_bytes);

    let plaintext = cipher
        .decrypt(
            nonce,
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| StorageError::Crypto("aead authentication failed".to_string()))?;

    Ok(Zeroizing::new(plaintext))
}

/// Convenience holder for the three domain-separated v3.0 keys.
#[derive(Debug)]
pub struct CryptoBox {
    session_key: DerivedKey,
    backup_key: DerivedKey,
    url_hmac_key: DerivedKey,
}

impl CryptoBox {
    /// Derives all three domain-separated keys from a master secret (>= 32 bytes).
    pub fn from_master_key(master_key: &[u8]) -> Result<Self, StorageError> {
        Ok(Self {
            session_key: derive_key(master_key, DOMAIN_SESSION_AEAD)?,
            backup_key: derive_key(master_key, DOMAIN_BACKUP_AEAD)?,
            url_hmac_key: derive_key(master_key, DOMAIN_URL_HMAC)?,
        })
    }

    pub fn session_key(&self) -> &DerivedKey {
        &self.session_key
    }

    pub fn backup_key(&self) -> &DerivedKey {
        &self.backup_key
    }

    pub fn url_hmac_key(&self) -> &DerivedKey {
        &self.url_hmac_key
    }

    pub fn seal_session(&self, plaintext: &[u8], aad: &[u8]) -> Result<Vec<u8>, StorageError> {
        seal_aead(&self.session_key, plaintext, aad)
    }

    pub fn open_session(&self, sealed: &[u8], aad: &[u8]) -> Result<Zeroizing<Vec<u8>>, StorageError> {
        open_aead(&self.session_key, sealed, aad)
    }

    pub fn seal_backup(&self, plaintext: &[u8], aad: &[u8]) -> Result<Vec<u8>, StorageError> {
        seal_aead(&self.backup_key, plaintext, aad)
    }

    pub fn open_backup(&self, sealed: &[u8], aad: &[u8]) -> Result<Zeroizing<Vec<u8>>, StorageError> {
        open_aead(&self.backup_key, sealed, aad)
    }
}

//! MTProto 2.0 cryptographic primitives and wire-aligned chunk keys.
//!
//! Includes a self-contained AES-256-IGE decryptor using x86_64 AES-NI
//! intrinsics (with `c_curr ^ rk0` precomputed off the critical path) and a
//! portable scalar equivalent-inverse-cipher fallback so we carry zero fragile
//! transitive crypto crate dependencies.

use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use thiserror::Error;

/// Telegram MTProto file offset / limit alignment in bytes (4 KiB).
pub const CHUNK_ALIGNMENT: u64 = 4096;

/// Telegram 1 MiB block boundary used for cache indexing and wire invariants.
pub const BLOCK_SIZE_1MIB: u32 = 1_048_576;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CryptoError {
    #[error("AES-IGE buffer length {0} is not a multiple of 16 bytes")]
    UnalignedLength(usize),
    #[error("chunk offset {0} is not 4096-byte aligned")]
    InvalidOffset(u64),
    #[error("chunk limit {0} must be non-zero, 4096-byte aligned, and divide 1 MiB")]
    InvalidLimit(u32),
    #[error("chunk request (offset={offset}, limit={limit}) crosses a 1 MiB boundary")]
    CrossesMegabyteBoundary { offset: u64, limit: u32 },
}

/// Wire-aligned 1 MiB chunk identity enforcing all 4 Telegram upload.getFile invariants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AlignedChunkKey {
    pub chat_id: i64,
    pub msg_id: i64,
    pub dc_id: u8,
    pub block_idx: u32,
}

impl AlignedChunkKey {
    /// Validate the 4 Telegram wire invariants:
    /// 1. `offset % 4096 == 0`
    /// 2. `limit > 0 && limit % 4096 == 0`
    /// 3. `1_048_576 % limit == 0`
    /// 4. `(offset >> 20) == ((offset + limit - 1) >> 20)`
    pub fn validate_request(offset: u64, limit: u32) -> Result<(), CryptoError> {
        if offset % CHUNK_ALIGNMENT != 0 {
            return Err(CryptoError::InvalidOffset(offset));
        }
        if limit == 0 || (limit as u64) % CHUNK_ALIGNMENT != 0 || BLOCK_SIZE_1MIB % limit != 0 {
            return Err(CryptoError::InvalidLimit(limit));
        }
        let end = offset
            .checked_add(limit as u64 - 1)
            .ok_or(CryptoError::CrossesMegabyteBoundary { offset, limit })?;
        if (offset >> 20) != (end >> 20) {
            return Err(CryptoError::CrossesMegabyteBoundary { offset, limit });
        }
        Ok(())
    }

    pub fn from_offset_limit(
        chat_id: i64,
        msg_id: i64,
        dc_id: u8,
        offset: u64,
        limit: u32,
    ) -> Result<Self, CryptoError> {
        Self::validate_request(offset, limit)?;
        let block_idx = u32::try_from(offset >> 20)
            .map_err(|_| CryptoError::InvalidOffset(offset))?;
        Ok(Self {
            chat_id,
            msg_id,
            dc_id,
            block_idx,
        })
    }

    #[inline]
    pub const fn offset_bytes(&self) -> u64 {
        (self.block_idx as u64) << 20
    }
}

/// Verify MTProto 2.0 `msg_key` for an incoming server message (`x = 8`).
///
/// Computes `SHA-256(auth_key[96..128] || plaintext)[8..24]` and compares in
/// constant time against `expected_msg_key`.
pub fn verify_msg_key(
    auth_key: &[u8; 256],
    plaintext: &[u8],
    expected_msg_key: &[u8; 16],
) -> bool {
    let mut hasher = Sha256::new();
    hasher.update(&auth_key[96..128]);
    hasher.update(plaintext);
    let digest = hasher.finalize();
    let computed: &[u8] = &digest[8..24];
    computed.ct_eq(expected_msg_key).into()
}

/// Derive MTProto 2.0 AES-256 key and 32-byte IGE IV from `auth_key` and `msg_key`.
pub fn derive_aes_key_iv(
    auth_key: &[u8; 256],
    msg_key: &[u8; 16],
    from_server: bool,
) -> ([u8; 32], [u8; 32]) {
    let x = if from_server { 8 } else { 0 };

    let mut h_a = Sha256::new();
    h_a.update(msg_key);
    h_a.update(&auth_key[x..x + 36]);
    let sha256_a = h_a.finalize();

    let mut h_b = Sha256::new();
    h_b.update(&auth_key[40 + x..40 + x + 36]);
    h_b.update(msg_key);
    let sha256_b = h_b.finalize();

    let mut aes_key = [0u8; 32];
    aes_key[0..8].copy_from_slice(&sha256_a[0..8]);
    aes_key[8..24].copy_from_slice(&sha256_b[8..24]);
    aes_key[24..32].copy_from_slice(&sha256_a[24..32]);

    let mut aes_iv = [0u8; 32];
    aes_iv[0..8].copy_from_slice(&sha256_b[0..8]);
    aes_iv[8..24].copy_from_slice(&sha256_a[8..24]);
    aes_iv[24..32].copy_from_slice(&sha256_b[24..32]);

    (aes_key, aes_iv)
}

/// Decrypt `buf` in-place using AES-256-IGE with equivalent-inverse-cipher round keys.
///
/// Dispatches to x86_64 AES-NI (`aes,sse2`) when supported at runtime and falls
/// back to a portable scalar implementation otherwise.
pub fn ige_decrypt_inplace(
    buf: &mut [u8],
    dec_rks_bytes: &[[u8; 16]; 15],
    iv: &[u8; 32],
) -> Result<(), CryptoError> {
    if buf.len() % 16 != 0 {
        return Err(CryptoError::UnalignedLength(buf.len()));
    }
    if buf.is_empty() {
        return Ok(());
    }

    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("aes") && is_x86_feature_detected!("sse2") {
            // SAFETY: Runtime check verified both `aes` and `sse2` CPU features.
            unsafe {
                ige_decrypt_inplace_aesni(buf, dec_rks_bytes, iv);
            }
            return Ok(());
        }
    }

    ige_decrypt_inplace_scalar(buf, dec_rks_bytes, iv);
    Ok(())
}

/// x86_64 AES-NI AES-256-IGE decryption loop.
///
/// Precomputes `c_curr ^ rk0` off the critical path so the serial dependency chain
/// across blocks is minimized on Zen 1 / x86_64 pipelines.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "aes,sse2")]
unsafe fn ige_decrypt_inplace_aesni(
    buf: &mut [u8],
    dec_rks_bytes: &[[u8; 16]; 15],
    iv: &[u8; 32],
) {
    use core::arch::x86_64::{
        __m128i, _mm_aesdec_si128, _mm_aesdeclast_si128, _mm_loadu_si128, _mm_storeu_si128,
        _mm_xor_si128,
    };

    let mut rks = [_mm_loadu_si128(dec_rks_bytes[0].as_ptr() as *const __m128i); 15];
    let mut i = 1;
    while i < 15 {
        rks[i] = _mm_loadu_si128(dec_rks_bytes[i].as_ptr() as *const __m128i);
        i += 1;
    }

    let rk0 = rks[0];
    let mut c_prev = _mm_loadu_si128(iv[0..16].as_ptr() as *const __m128i);
    let mut p_prev = _mm_loadu_si128(iv[16..32].as_ptr() as *const __m128i);

    let blocks = buf.len() / 16;
    let base = buf.as_mut_ptr();

    // Prime first block's ciphertext and `c_curr ^ rk0` before entering the loop.
    let mut c_curr = _mm_loadu_si128(base as *const __m128i);
    let mut c_xor_rk0 = _mm_xor_si128(c_curr, rk0);

    let mut idx = 0;
    while idx < blocks {
        let mut state = _mm_xor_si128(c_xor_rk0, p_prev);

        // Preload next block's `c_next ^ rk0` off the dependent AES chain.
        let next = if idx + 1 < blocks {
            let nc = _mm_loadu_si128(base.add((idx + 1) * 16) as *const __m128i);
            let nx = _mm_xor_si128(nc, rk0);
            Some((nc, nx))
        } else {
            None
        };

        state = _mm_aesdec_si128(state, rks[1]);
        state = _mm_aesdec_si128(state, rks[2]);
        state = _mm_aesdec_si128(state, rks[3]);
        state = _mm_aesdec_si128(state, rks[4]);
        state = _mm_aesdec_si128(state, rks[5]);
        state = _mm_aesdec_si128(state, rks[6]);
        state = _mm_aesdec_si128(state, rks[7]);
        state = _mm_aesdec_si128(state, rks[8]);
        state = _mm_aesdec_si128(state, rks[9]);
        state = _mm_aesdec_si128(state, rks[10]);
        state = _mm_aesdec_si128(state, rks[11]);
        state = _mm_aesdec_si128(state, rks[12]);
        state = _mm_aesdec_si128(state, rks[13]);
        state = _mm_aesdeclast_si128(state, rks[14]);

        let p_curr = _mm_xor_si128(state, c_prev);
        _mm_storeu_si128(base.add(idx * 16) as *mut __m128i, p_curr);

        c_prev = c_curr;
        p_prev = p_curr;

        if let Some((nc, nx)) = next {
            c_curr = nc;
            c_xor_rk0 = nx;
        }
        idx += 1;
    }
}

/// Portable scalar AES-256-IGE decryption using equivalent-inverse-cipher round keys.
pub fn ige_decrypt_inplace_scalar(
    buf: &mut [u8],
    dec_rks_bytes: &[[u8; 16]; 15],
    iv: &[u8; 32],
) {
    let mut c_prev = [0u8; 16];
    let mut p_prev = [0u8; 16];
    c_prev.copy_from_slice(&iv[0..16]);
    p_prev.copy_from_slice(&iv[16..32]);

    for chunk in buf.chunks_exact_mut(16) {
        let mut c_curr = [0u8; 16];
        c_curr.copy_from_slice(chunk);

        let mut state = [0u8; 16];
        for i in 0..16 {
            state[i] = c_curr[i] ^ dec_rks_bytes[0][i] ^ p_prev[i];
        }

        for rk in &dec_rks_bytes[1..14] {
            inv_shift_rows(&mut state);
            inv_sub_bytes(&mut state);
            inv_mix_columns(&mut state);
            xor_block(&mut state, rk);
        }

        inv_shift_rows(&mut state);
        inv_sub_bytes(&mut state);
        xor_block(&mut state, &dec_rks_bytes[14]);

        let mut p_curr = [0u8; 16];
        for i in 0..16 {
            p_curr[i] = state[i] ^ c_prev[i];
        }
        chunk.copy_from_slice(&p_curr);
        c_prev = c_curr;
        p_prev = p_curr;
    }
}

/// Expand a 256-bit AES key into equivalent-inverse-cipher decryption round keys
/// compatible with both `ige_decrypt_inplace_aesni` and `ige_decrypt_inplace_scalar`.
pub fn aes256_expand_dec_keys(key: &[u8; 32]) -> [[u8; 16]; 15] {
    let enc = aes256_expand_enc_keys(key);
    let mut dec = [[0u8; 16]; 15];
    dec[0] = enc[14];
    for i in 1..14 {
        let mut rk = enc[14 - i];
        inv_mix_columns(&mut rk);
        dec[i] = rk;
    }
    dec[14] = enc[0];
    dec
}

/// Standard AES-256 encryption key schedule (15 round keys of 16 bytes).
fn aes256_expand_enc_keys(key: &[u8; 32]) -> [[u8; 16]; 15] {
    let mut w = [[0u8; 4]; 60];
    for i in 0..8 {
        w[i] = [key[4 * i], key[4 * i + 1], key[4 * i + 2], key[4 * i + 3]];
    }
    const RCON: [u8; 8] = [0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80];
    for i in 8..60 {
        let mut temp = w[i - 1];
        if i % 8 == 0 {
            temp = [
                SBOX[temp[1] as usize] ^ RCON[(i / 8) - 1],
                SBOX[temp[2] as usize],
                SBOX[temp[3] as usize],
                SBOX[temp[0] as usize],
            ];
        } else if i % 8 == 4 {
            temp = [
                SBOX[temp[0] as usize],
                SBOX[temp[1] as usize],
                SBOX[temp[2] as usize],
                SBOX[temp[3] as usize],
            ];
        }
        w[i] = [
            w[i - 8][0] ^ temp[0],
            w[i - 8][1] ^ temp[1],
            w[i - 8][2] ^ temp[2],
            w[i - 8][3] ^ temp[3],
        ];
    }

    let mut rks = [[0u8; 16]; 15];
    for r in 0..15 {
        for c in 0..4 {
            rks[r][4 * c..4 * c + 4].copy_from_slice(&w[4 * r + c]);
        }
    }
    rks
}

#[inline]
fn xor_block(state: &mut [u8; 16], rk: &[u8; 16]) {
    for i in 0..16 {
        state[i] ^= rk[i];
    }
}

#[inline]
fn inv_sub_bytes(state: &mut [u8; 16]) {
    for b in state.iter_mut() {
        *b = INV_SBOX[*b as usize];
    }
}

#[inline]
fn inv_shift_rows(s: &mut [u8; 16]) {
    let t = *s;
    // Row 0 unchanged
    s[0] = t[0];
    s[4] = t[4];
    s[8] = t[8];
    s[12] = t[12];
    // Row 1 right shift by 1
    s[1] = t[13];
    s[5] = t[1];
    s[9] = t[5];
    s[13] = t[9];
    // Row 2 right shift by 2
    s[2] = t[10];
    s[6] = t[14];
    s[10] = t[2];
    s[14] = t[6];
    // Row 3 right shift by 3
    s[3] = t[7];
    s[7] = t[11];
    s[11] = t[15];
    s[15] = t[3];
}

#[inline]
fn gmul(mut a: u8, mut b: u8) -> u8 {
    let mut p = 0u8;
    for _ in 0..8 {
        if (b & 1) != 0 {
            p ^= a;
        }
        let hi = a & 0x80;
        a <<= 1;
        if hi != 0 {
            a ^= 0x1b;
        }
        b >>= 1;
    }
    p
}

#[inline]
fn inv_mix_columns(s: &mut [u8; 16]) {
    for c in 0..4 {
        let i = c * 4;
        let a0 = s[i];
        let a1 = s[i + 1];
        let a2 = s[i + 2];
        let a3 = s[i + 3];
        s[i] = gmul(a0, 14) ^ gmul(a1, 11) ^ gmul(a2, 13) ^ gmul(a3, 9);
        s[i + 1] = gmul(a0, 9) ^ gmul(a1, 14) ^ gmul(a2, 11) ^ gmul(a3, 13);
        s[i + 2] = gmul(a0, 13) ^ gmul(a1, 9) ^ gmul(a2, 14) ^ gmul(a3, 11);
        s[i + 3] = gmul(a0, 11) ^ gmul(a1, 13) ^ gmul(a2, 9) ^ gmul(a3, 14);
    }
}

const SBOX: [u8; 256] = [
    0x63, 0x7c, 0x77, 0x7b, 0xf2, 0x6b, 0x6f, 0xc5, 0x30, 0x01, 0x67, 0x2b, 0xfe, 0xd7, 0xab, 0x76,
    0xca, 0x82, 0xc9, 0x7d, 0xfa, 0x59, 0x47, 0xf0, 0xad, 0xd4, 0xa2, 0xaf, 0x9c, 0xa4, 0x72, 0xc0,
    0xb7, 0xfd, 0x93, 0x26, 0x36, 0x3f, 0xf7, 0xcc, 0x34, 0xa5, 0xe5, 0xf1, 0x71, 0xd8, 0x31, 0x15,
    0x04, 0xc7, 0x23, 0xc3, 0x18, 0x96, 0x05, 0x9a, 0x07, 0x12, 0x80, 0xe2, 0xeb, 0x27, 0xb2, 0x75,
    0x09, 0x83, 0x2c, 0x1a, 0x1b, 0x6e, 0x5a, 0xa0, 0x52, 0x3b, 0xd6, 0xb3, 0x29, 0xe3, 0x2f, 0x84,
    0x53, 0xd1, 0x00, 0xed, 0x20, 0xfc, 0xb1, 0x5b, 0x6a, 0xcb, 0xbe, 0x39, 0x4a, 0x4c, 0x58, 0xcf,
    0xd0, 0xef, 0xaa, 0xfb, 0x43, 0x4d, 0x33, 0x85, 0x45, 0xf9, 0x02, 0x7f, 0x50, 0x3c, 0x9f, 0xa8,
    0x51, 0xa3, 0x40, 0x8f, 0x92, 0x9d, 0x38, 0xf5, 0xbc, 0xb6, 0xda, 0x21, 0x10, 0xff, 0xf3, 0xd2,
    0xcd, 0x0c, 0x13, 0xec, 0x5f, 0x97, 0x44, 0x17, 0xc4, 0xa7, 0x7e, 0x3d, 0x64, 0x5d, 0x19, 0x73,
    0x60, 0x81, 0x4f, 0xdc, 0x22, 0x2a, 0x90, 0x88, 0x46, 0xee, 0xb8, 0x14, 0xde, 0x5e, 0x0b, 0xdb,
    0xe0, 0x32, 0x3a, 0x0a, 0x49, 0x06, 0x24, 0x5c, 0xc2, 0xd3, 0xac, 0x62, 0x91, 0x95, 0xe4, 0x79,
    0xe7, 0xc8, 0x37, 0x6d, 0x8d, 0xd5, 0x4e, 0xa9, 0x6c, 0x56, 0xf4, 0xea, 0x65, 0x7a, 0xae, 0x08,
    0xba, 0x78, 0x25, 0x2e, 0x1c, 0xa6, 0xb4, 0xc6, 0xe8, 0xdd, 0x74, 0x1f, 0x4b, 0xbd, 0x8b, 0x8a,
    0x70, 0x3e, 0xb5, 0x66, 0x48, 0x03, 0xf6, 0x0e, 0x61, 0x35, 0x57, 0xb9, 0x86, 0xc1, 0x1d, 0x9e,
    0xe1, 0xf8, 0x98, 0x11, 0x69, 0xd9, 0x8e, 0x94, 0x9b, 0x1e, 0x87, 0xe9, 0xce, 0x55, 0x28, 0xdf,
    0x8c, 0xa1, 0x89, 0x0d, 0xbf, 0xe6, 0x42, 0x68, 0x41, 0x99, 0x2d, 0x0f, 0xb0, 0x54, 0xbb, 0x16,
];

const INV_SBOX: [u8; 256] = [
    0x52, 0x09, 0x6a, 0xd5, 0x30, 0x36, 0xa5, 0x38, 0xbf, 0x40, 0xa3, 0x9e, 0x81, 0xf3, 0xd7, 0xfb,
    0x7c, 0xe3, 0x39, 0x82, 0x9b, 0x2f, 0xff, 0x87, 0x34, 0x8e, 0x43, 0x44, 0xc4, 0xde, 0xe9, 0xcb,
    0x54, 0x7b, 0x94, 0x32, 0xa6, 0xc2, 0x23, 0x3d, 0xee, 0x4c, 0x95, 0x0b, 0x42, 0xfa, 0xc3, 0x4e,
    0x08, 0x2e, 0xa1, 0x66, 0x28, 0xd9, 0x24, 0xb2, 0x76, 0x5b, 0xa2, 0x49, 0x6d, 0x8b, 0xd1, 0x25,
    0x72, 0xf8, 0xf6, 0x64, 0x86, 0x68, 0x98, 0x16, 0xd4, 0xa4, 0x5c, 0xcc, 0x5d, 0x65, 0xb6, 0x92,
    0x6c, 0x70, 0x48, 0x50, 0xfd, 0xed, 0xb9, 0xda, 0x5e, 0x15, 0x46, 0x57, 0xa7, 0x8d, 0x9d, 0x84,
    0x90, 0xd8, 0xab, 0x00, 0x8c, 0xbc, 0xd3, 0x0a, 0xf7, 0xe4, 0x58, 0x05, 0xb8, 0xb3, 0x45, 0x06,
    0xd0, 0x2c, 0x1e, 0x8f, 0xca, 0x3f, 0x0f, 0x02, 0xc1, 0xaf, 0xbd, 0x03, 0x01, 0x13, 0x8a, 0x6b,
    0x3a, 0x91, 0x11, 0x41, 0x4f, 0x67, 0xdc, 0xea, 0x97, 0xf2, 0xcf, 0xce, 0xf0, 0xb4, 0xe6, 0x73,
    0x96, 0xac, 0x74, 0x22, 0xe7, 0xad, 0x35, 0x85, 0xe2, 0xf9, 0x37, 0xe8, 0x1c, 0x75, 0xdf, 0x6e,
    0x47, 0xf1, 0x1a, 0x71, 0x1d, 0x29, 0xc5, 0x89, 0x6f, 0xb7, 0x62, 0x0e, 0xaa, 0x18, 0xbe, 0x1b,
    0xfc, 0x56, 0x3e, 0x4b, 0xc6, 0xd2, 0x79, 0x20, 0x9a, 0xdb, 0xc0, 0xfe, 0x78, 0xcd, 0x5a, 0xf4,
    0x1f, 0xdd, 0xa8, 0x33, 0x88, 0x07, 0xc7, 0x31, 0xb1, 0x12, 0x10, 0x59, 0x27, 0x80, 0xec, 0x5f,
    0x60, 0x51, 0x7f, 0xa9, 0x19, 0xb5, 0x4a, 0x0d, 0x2d, 0xe5, 0x7a, 0x9f, 0x93, 0xc9, 0x9c, 0xef,
    0xa0, 0xe0, 0x3b, 0x4d, 0xae, 0x2a, 0xf5, 0xb0, 0xc8, 0xeb, 0xbb, 0x3c, 0x83, 0x53, 0x99, 0x61,
    0x17, 0x2b, 0x04, 0x7e, 0xba, 0x77, 0xd6, 0x26, 0xe1, 0x69, 0x14, 0x63, 0x55, 0x21, 0x0c, 0x7d,
];

#[cfg(test)]
mod tests {
    use super::*;

    fn aes256_encrypt_block(block: &[u8; 16], key: &[u8; 32]) -> [u8; 16] {
        let rks = aes256_expand_enc_keys(key);
        let mut s = *block;
        xor_block(&mut s, &rks[0]);
        for rk in &rks[1..14] {
            for b in s.iter_mut() {
                *b = SBOX[*b as usize];
            }
            let t = s;
            s[1] = t[5];
            s[5] = t[9];
            s[9] = t[13];
            s[13] = t[1];
            s[2] = t[10];
            s[6] = t[14];
            s[10] = t[2];
            s[14] = t[6];
            s[3] = t[15];
            s[7] = t[3];
            s[11] = t[7];
            s[15] = t[11];
            for c in 0..4 {
                let i = c * 4;
                let (a0, a1, a2, a3) = (s[i], s[i + 1], s[i + 2], s[i + 3]);
                s[i] = gmul(a0, 2) ^ gmul(a1, 3) ^ a2 ^ a3;
                s[i + 1] = a0 ^ gmul(a1, 2) ^ gmul(a2, 3) ^ a3;
                s[i + 2] = a0 ^ a1 ^ gmul(a2, 2) ^ gmul(a3, 3);
                s[i + 3] = gmul(a0, 3) ^ a1 ^ a2 ^ gmul(a3, 2);
            }
            xor_block(&mut s, rk);
        }
        for b in s.iter_mut() {
            *b = SBOX[*b as usize];
        }
        let t = s;
        s[1] = t[5];
        s[5] = t[9];
        s[9] = t[13];
        s[13] = t[1];
        s[2] = t[10];
        s[6] = t[14];
        s[10] = t[2];
        s[14] = t[6];
        s[3] = t[15];
        s[7] = t[3];
        s[11] = t[7];
        s[15] = t[11];
        xor_block(&mut s, &rks[14]);
        s
    }

    fn ige_encrypt_ref(plaintext: &[u8], key: &[u8; 32], iv: &[u8; 32]) -> Vec<u8> {
        let mut out = vec![0u8; plaintext.len()];
        let mut c_prev = [0u8; 16];
        let mut p_prev = [0u8; 16];
        c_prev.copy_from_slice(&iv[0..16]);
        p_prev.copy_from_slice(&iv[16..32]);

        for (i, chunk) in plaintext.chunks_exact(16).enumerate() {
            let mut p = [0u8; 16];
            p.copy_from_slice(chunk);
            let mut x = [0u8; 16];
            for j in 0..16 {
                x[j] = p[j] ^ c_prev[j];
            }
            let e = aes256_encrypt_block(&x, key);
            let mut c = [0u8; 16];
            for j in 0..16 {
                c[j] = e[j] ^ p_prev[j];
            }
            out[i * 16..(i + 1) * 16].copy_from_slice(&c);
            c_prev = c;
            p_prev = p;
        }
        out
    }

    #[test]
    fn ige_scalar_and_dispatch_parity() {
        let key: [u8; 32] = core::array::from_fn(|i| (i as u8).wrapping_mul(7).wrapping_add(3));
        let iv: [u8; 32] = core::array::from_fn(|i| (i as u8).wrapping_mul(13).wrapping_add(11));
        let plaintext: Vec<u8> = (0..160u8).map(|i| i.wrapping_mul(29) ^ 0x5a).collect();

        let ct = ige_encrypt_ref(&plaintext, &key, &iv);
        let dec_rks = aes256_expand_dec_keys(&key);

        let mut buf_scalar = ct.clone();
        ige_decrypt_inplace_scalar(&mut buf_scalar, &dec_rks, &iv);
        assert_eq!(buf_scalar, plaintext);

        let mut buf_dispatch = ct;
        ige_decrypt_inplace(&mut buf_dispatch, &dec_rks, &iv).unwrap();
        assert_eq!(buf_dispatch, plaintext);
    }

    #[test]
    fn ige_rejects_unaligned_length() {
        let dec_rks = aes256_expand_dec_keys(&[0u8; 32]);
        let mut buf = [0u8; 15];
        assert_eq!(
            ige_decrypt_inplace(&mut buf, &dec_rks, &[0u8; 32]),
            Err(CryptoError::UnalignedLength(15))
        );
    }

    #[test]
    fn verify_msg_key_constant_time() {
        let auth_key = [0x42u8; 256];
        let plaintext = b"hello mtproto 2.0 payload";
        let mut hasher = Sha256::new();
        hasher.update(&auth_key[96..128]);
        hasher.update(plaintext);
        let digest = hasher.finalize();
        let mut expected = [0u8; 16];
        expected.copy_from_slice(&digest[8..24]);

        assert!(verify_msg_key(&auth_key, plaintext, &expected));
        expected[0] ^= 1;
        assert!(!verify_msg_key(&auth_key, plaintext, &expected));
    }

    #[test]
    fn aligned_chunk_key_invariants() {
        // Valid: 512 KiB at offset 0 and 512 KiB
        assert!(AlignedChunkKey::from_offset_limit(1, 2, 4, 0, 524_288).is_ok());
        let k = AlignedChunkKey::from_offset_limit(1, 2, 4, 524_288, 524_288).unwrap();
        assert_eq!(k.block_idx, 0);
        assert_eq!(k.offset_bytes(), 0);

        // Valid: 1 MiB at offset 2 MiB
        let k2 = AlignedChunkKey::from_offset_limit(1, 2, 5, 2 * 1_048_576, 1_048_576).unwrap();
        assert_eq!(k2.block_idx, 2);

        // Invariant 1: offset % 4096 != 0
        assert!(matches!(
            AlignedChunkKey::validate_request(4095, 4096),
            Err(CryptoError::InvalidOffset(4095))
        ));
        // Invariant 2: limit % 4096 != 0 or 0
        assert!(matches!(
            AlignedChunkKey::validate_request(0, 0),
            Err(CryptoError::InvalidLimit(0))
        ));
        assert!(matches!(
            AlignedChunkKey::validate_request(0, 8000),
            Err(CryptoError::InvalidLimit(8000))
        ));
        // Invariant 3: 1 MiB % limit != 0 (3 * 4096 = 12288)
        assert!(matches!(
            AlignedChunkKey::validate_request(0, 12_288),
            Err(CryptoError::InvalidLimit(12_288))
        ));
        // Invariant 4: crosses 1 MiB boundary
        assert!(matches!(
            AlignedChunkKey::validate_request(1_048_576 - 4096, 524_288),
            Err(CryptoError::CrossesMegabyteBoundary { .. })
        ));
    }
}

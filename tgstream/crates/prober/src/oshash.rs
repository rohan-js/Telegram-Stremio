//! OpenSubtitles 64-bit Hash (OSHash v2.0.0) with all 4 safety guards.
//!
//! Guards enforced before hashing:
//! 1. `file_size >= 131_072` (128 KiB minimum so head and tail 64 KiB windows do not overlap).
//! 2. `!is_split` (split-part archives must never be hashed individually).
//! 3. Exact verified offsets: `head_offset == 0` and `tail_offset == file_size - 65_536`,
//!    with both slices exactly `65_536` bytes.
//! 4. Reject all-zero 64 KiB head or tail slices (guards against sparse/corrupted/unfetched ranges).

use std::fmt;

/// Fixed 64 KiB window read from the start and end of the file.
pub const OSHASH_CHUNK_SIZE: usize = 65_536;

/// Minimum file size (128 KiB) required so head and tail slices are disjoint.
pub const OSHASH_MIN_FILE_SIZE: u64 = (OSHASH_CHUNK_SIZE as u64) * 2;

/// Errors returned by OSHash v2.0.0 validation and computation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OshashError {
    /// File is smaller than `OSHASH_MIN_FILE_SIZE` (128 KiB).
    FileTooSmall { file_size: u64, min_size: u64 },
    /// File is a split-part archive and cannot yield a valid whole-file OSHash.
    SplitArchive,
    /// Provided slice offset did not match the exact expected file offset.
    OffsetMismatch {
        label: &'static str,
        expected: u64,
        actual: u64,
    },
    /// Provided slice length was not exactly `OSHASH_CHUNK_SIZE` (64 KiB).
    InvalidSliceLen {
        label: &'static str,
        expected: usize,
        actual: usize,
    },
    /// Provided 64 KiB head or tail slice consists entirely of zero bytes.
    AllZeroSlice { label: &'static str },
}

impl fmt::Display for OshashError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FileTooSmall { file_size, min_size } => write!(
                f,
                "oshash: file size {file_size} is below minimum {min_size} bytes"
            ),
            Self::SplitArchive => write!(f, "oshash: split-part archive cannot be hashed"),
            Self::OffsetMismatch {
                label,
                expected,
                actual,
            } => write!(
                f,
                "oshash: {label} offset mismatch (expected {expected}, got {actual})"
            ),
            Self::InvalidSliceLen {
                label,
                expected,
                actual,
            } => write!(
                f,
                "oshash: {label} slice length mismatch (expected {expected}, got {actual})"
            ),
            Self::AllZeroSlice { label } => {
                write!(f, "oshash: {label} 64 KiB slice is entirely zero")
            }
        }
    }
}

impl std::error::Error for OshashError {}

/// Compute the 64-bit OpenSubtitles hash (v2.0.0) enforcing all 4 safety guards.
pub fn compute_oshash(
    file_size: u64,
    is_split: bool,
    head_offset: u64,
    head: &[u8],
    tail_offset: u64,
    tail: &[u8],
) -> Result<u64, OshashError> {
    // Guard 1: minimum file size (128 KiB).
    if file_size < OSHASH_MIN_FILE_SIZE {
        return Err(OshashError::FileTooSmall {
            file_size,
            min_size: OSHASH_MIN_FILE_SIZE,
        });
    }

    // Guard 2: reject split-part archives.
    if is_split {
        return Err(OshashError::SplitArchive);
    }

    // Guard 3: exact verified offsets and exact 64 KiB slice lengths.
    if head_offset != 0 {
        return Err(OshashError::OffsetMismatch {
            label: "head",
            expected: 0,
            actual: head_offset,
        });
    }
    let expected_tail_offset = file_size - (OSHASH_CHUNK_SIZE as u64);
    if tail_offset != expected_tail_offset {
        return Err(OshashError::OffsetMismatch {
            label: "tail",
            expected: expected_tail_offset,
            actual: tail_offset,
        });
    }
    if head.len() != OSHASH_CHUNK_SIZE {
        return Err(OshashError::InvalidSliceLen {
            label: "head",
            expected: OSHASH_CHUNK_SIZE,
            actual: head.len(),
        });
    }
    if tail.len() != OSHASH_CHUNK_SIZE {
        return Err(OshashError::InvalidSliceLen {
            label: "tail",
            expected: OSHASH_CHUNK_SIZE,
            actual: tail.len(),
        });
    }

    // Guard 4: reject all-zero 64 KiB head or tail slices.
    if head.iter().all(|&b| b == 0) {
        return Err(OshashError::AllZeroSlice { label: "head" });
    }
    if tail.iter().all(|&b| b == 0) {
        return Err(OshashError::AllZeroSlice { label: "tail" });
    }

    let mut hash = file_size;
    for chunk in head.chunks_exact(8) {
        let word = u64::from_le_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        hash = hash.wrapping_add(word);
    }
    for chunk in tail.chunks_exact(8) {
        let word = u64::from_le_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        hash = hash.wrapping_add(word);
    }

    Ok(hash)
}

/// Compute the lowercase 16-character hex OSHash string (v2.0.0).
pub fn compute_oshash_hex(
    file_size: u64,
    is_split: bool,
    head_offset: u64,
    head: &[u8],
    tail_offset: u64,
    tail: &[u8],
) -> Result<String, OshashError> {
    let hash = compute_oshash(file_size, is_split, head_offset, head, tail_offset, tail)?;
    Ok(format!("{hash:016x}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn non_zero_chunk(seed: u8) -> Vec<u8> {
        let mut buf = vec![0u8; OSHASH_CHUNK_SIZE];
        buf[0] = seed;
        buf[8] = seed.wrapping_add(1);
        buf
    }

    #[test]
    fn guard1_rejects_file_smaller_than_128kib() {
        let head = non_zero_chunk(1);
        let tail = non_zero_chunk(2);
        let err = compute_oshash(OSHASH_MIN_FILE_SIZE - 1, false, 0, &head, 65_535, &tail)
            .unwrap_err();
        assert_eq!(
            err,
            OshashError::FileTooSmall {
                file_size: OSHASH_MIN_FILE_SIZE - 1,
                min_size: OSHASH_MIN_FILE_SIZE,
            }
        );
    }

    #[test]
    fn guard2_rejects_split_archive() {
        let size = OSHASH_MIN_FILE_SIZE;
        let head = non_zero_chunk(1);
        let tail = non_zero_chunk(2);
        let err = compute_oshash(size, true, 0, &head, size - 65_536, &tail).unwrap_err();
        assert_eq!(err, OshashError::SplitArchive);
    }

    #[test]
    fn guard3_rejects_wrong_offsets_and_lengths() {
        let size = 262_144u64;
        let head = non_zero_chunk(1);
        let tail = non_zero_chunk(2);

        let err_head_off = compute_oshash(size, false, 16, &head, size - 65_536, &tail).unwrap_err();
        assert_eq!(
            err_head_off,
            OshashError::OffsetMismatch {
                label: "head",
                expected: 0,
                actual: 16,
            }
        );

        let err_tail_off = compute_oshash(size, false, 0, &head, size - 65_535, &tail).unwrap_err();
        assert_eq!(
            err_tail_off,
            OshashError::OffsetMismatch {
                label: "tail",
                expected: size - 65_536,
                actual: size - 65_535,
            }
        );

        let short_head = vec![1u8; OSHASH_CHUNK_SIZE - 1];
        let err_len = compute_oshash(size, false, 0, &short_head, size - 65_536, &tail).unwrap_err();
        assert_eq!(
            err_len,
            OshashError::InvalidSliceLen {
                label: "head",
                expected: OSHASH_CHUNK_SIZE,
                actual: OSHASH_CHUNK_SIZE - 1,
            }
        );
    }

    #[test]
    fn guard4_rejects_all_zero_head_or_tail() {
        let size = 262_144u64;
        let zeros = vec![0u8; OSHASH_CHUNK_SIZE];
        let valid = non_zero_chunk(5);

        assert_eq!(
            compute_oshash(size, false, 0, &zeros, size - 65_536, &valid).unwrap_err(),
            OshashError::AllZeroSlice { label: "head" }
        );
        assert_eq!(
            compute_oshash(size, false, 0, &valid, size - 65_536, &zeros).unwrap_err(),
            OshashError::AllZeroSlice { label: "tail" }
        );
    }

    #[test]
    fn computes_exact_wrapping_sum() {
        let size = OSHASH_MIN_FILE_SIZE;
        let mut head = vec![0u8; OSHASH_CHUNK_SIZE];
        let mut tail = vec![0u8; OSHASH_CHUNK_SIZE];
        head[0..8].copy_from_slice(&0x0102_0304_0506_0708u64.to_le_bytes());
        tail[0..8].copy_from_slice(&0x0000_0000_0000_0010u64.to_le_bytes());

        let expected = size
            .wrapping_add(0x0102_0304_0506_0708u64)
            .wrapping_add(0x10u64);
        let got = compute_oshash(size, false, 0, &head, size - 65_536, &tail).unwrap();
        assert_eq!(got, expected);

        let hex = compute_oshash_hex(size, false, 0, &head, size - 65_536, &tail).unwrap();
        assert_eq!(hex, format!("{expected:016x}"));
    }
}

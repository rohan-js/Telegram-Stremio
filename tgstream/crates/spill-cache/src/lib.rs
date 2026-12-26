//! `spill-cache`: contiguous 32.50 MiB slab arena, mmap extent bitset with sparse hole punching,
//! trailing page-cache eviction, and low-overhead `io_uring` configuration (Modules 2 & 5,
//! Errata E-1, E-2, E-5).

pub mod bitset;
pub mod slab;
pub mod uring;

pub use bitset::{
    align_inner_page_range, compute_fadvise_dontneed_range, fadvise_dontneed_trailing,
    punch_hole_range, BitsetHeader, ExtentBitset, BITSET_BLOCK_SIZE, BITSET_CRC_PREFIX_LEN,
    BITSET_HEADER_BYTES, BITSET_MAGIC, BITSET_VERSION, FADVISE_TRAIL_MARGIN_BYTES,
    PAGE_ALIGN_BYTES, PROTECTED_HEAD_BYTES, PROTECTED_TAIL_BYTES,
};
pub use slab::{
    SlabArena, SlabHeader, SlabState, SlabTier, MAX_SLABS_PER_STREAM, SLAB_ARENA_BYTES,
    SLAB_COUNT, SLAB_HEADROOM_BYTES, SLAB_PAYLOAD_BYTES, SLAB_STRIDE_BYTES, SLAB_TAILROOM_BYTES,
    TIER_EMERG_CAP, TIER_HEAD_CAP, TIER_SEEK_CAP, TIER_TAIL_CAP,
};
pub use uring::{SlabIoCmd, SlabIoOp, UringConfig, UringReactor, DEFAULT_URING_ENTRIES};

/// Error type returned by `spill-cache` operations.
#[derive(Debug, thiserror::Error)]
pub enum SpillError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("slab pool exhausted (all {SLAB_COUNT} slots in use)")]
    PoolExhausted,
    #[error("tier {tier} cap exceeded (max {cap})")]
    TierCapExceeded { tier: u8, cap: usize },
    #[error("stream {stream_id} slab cap exceeded (max {cap})")]
    StreamCapExceeded { stream_id: u32, cap: usize },
    #[error("invalid slab index: {0}")]
    InvalidSlabIndex(usize),
    #[error("slab {0} is not currently in use")]
    SlabNotInUse(usize),
    #[error("zero-copy frame window out of bounds (head_back={head_back}, len={len}, stride={stride})")]
    FrameBoundsExceeded {
        head_back: usize,
        len: usize,
        stride: usize,
    },
    #[error("invalid block size: {0}")]
    InvalidBlockSize(u32),
    #[error("file size {0} exceeds u32 block addressing")]
    FileTooLarge(u64),
    #[error("internal mutex poisoned")]
    LockPoisoned,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::OpenOptions;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_path(name: &str) -> PathBuf {
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "tgstream_spill_cache_{}_{}_{}",
            std::process::id(),
            name,
            seq
        ))
    }

    #[test]
    fn slab_constants_match_exact_arena_size() {
        assert_eq!(SLAB_HEADROOM_BYTES, 4_096);
        assert_eq!(SLAB_PAYLOAD_BYTES, 524_288);
        assert_eq!(SLAB_TAILROOM_BYTES, 4_096);
        assert_eq!(SLAB_STRIDE_BYTES, 532_480);
        assert_eq!(SLAB_COUNT, 64);
        assert_eq!(SLAB_ARENA_BYTES, 34_078_720);
        assert_eq!(std::mem::size_of::<SlabHeader>(), 64);
        assert_eq!(std::mem::align_of::<SlabHeader>(), 64);
    }

    #[test]
    fn slab_arena_64_slot_lifecycle_and_zero_copy_window() {
        let mut arena = SlabArena::new().expect("arena allocation should succeed");
        let mut acquired = Vec::with_capacity(SLAB_COUNT);

        for _ in 0..SLAB_COUNT {
            acquired.push(arena.acquire(SlabTier::General).expect("acquire slab"));
        }
        assert_eq!(arena.total_in_use(), SLAB_COUNT);
        assert!(matches!(
            arena.acquire(SlabTier::General),
            Err(SpillError::PoolExhausted)
        ));

        let first = acquired.pop().expect("non-empty");
        arena.release(first).expect("release slab");
        assert_eq!(arena.total_in_use(), SLAB_COUNT - 1);

        let reacquired = arena
            .acquire(SlabTier::General)
            .expect("reacquire after release");
        assert_eq!(reacquired, first);
        assert_eq!(arena.total_in_use(), SLAB_COUNT);

        // Verify -84 / -81 MTProto headroom zero-copy slice math.
        let win = arena
            .zero_copy_read_mut(reacquired, 84, 84 + 128)
            .expect("valid zero-copy window");
        win[0] = 0xAA;
        win[84] = 0x55;
        let payload = arena.payload_slice(reacquired).expect("payload slice");
        assert_eq!(payload[0], 0x55);
        assert_eq!(
            arena.frame_slice(reacquired).expect("frame slice")[SLAB_HEADROOM_BYTES - 84],
            0xAA
        );
        assert!(matches!(
            arena.zero_copy_read_mut(reacquired, SLAB_HEADROOM_BYTES + 1, 16),
            Err(SpillError::FrameBoundsExceeded { .. })
        ));

        arena.release(reacquired).expect("release reacquired");
        for idx in acquired {
            arena.release(idx).expect("release remaining");
        }
        assert_eq!(arena.total_in_use(), 0);
    }

    #[test]
    fn slab_arena_enforces_tier_and_per_stream_caps() {
        let arena = SlabArena::new().expect("arena allocation");

        let mut head = Vec::new();
        for _ in 0..TIER_HEAD_CAP {
            head.push(arena.acquire(SlabTier::Head).expect("acquire head"));
        }
        assert!(matches!(
            arena.acquire(SlabTier::Head),
            Err(SpillError::TierCapExceeded { .. })
        ));
        for idx in head {
            arena.release(idx).expect("release head");
        }

        let mut stream_slabs = Vec::new();
        for _ in 0..MAX_SLABS_PER_STREAM {
            stream_slabs.push(
                arena
                    .acquire_for_stream(SlabTier::General, 42)
                    .expect("acquire for stream 42"),
            );
        }
        assert_eq!(arena.stream_in_use(42), MAX_SLABS_PER_STREAM);
        assert!(matches!(
            arena.acquire_for_stream(SlabTier::General, 42),
            Err(SpillError::StreamCapExceeded { stream_id: 42, .. })
        ));
        let other = arena
            .acquire_for_stream(SlabTier::General, 99)
            .expect("different stream allowed");
        arena.release(other).expect("release other");
        for idx in stream_slabs {
            arena.release(idx).expect("release stream slab");
        }
        assert_eq!(arena.stream_in_use(42), 0);
    }

    #[test]
    fn bitset_header_crc_and_range_checks() {
        assert_eq!(std::mem::size_of::<BitsetHeader>(), 64);

        let path = temp_path("bitset_crc.tgspidx");
        let file_size = 200u64 * BITSET_BLOCK_SIZE as u64; // 200 blocks (spans 4 u64 words)
        let bitset =
            ExtentBitset::create_or_open(&path, file_size, BITSET_BLOCK_SIZE).expect("create");

        assert_eq!(bitset.total_blocks(), 200);
        assert!(bitset.header().is_valid());
        assert_eq!(bitset.header().magic, *BITSET_MAGIC);

        let raw_prefix: [u8; BITSET_CRC_PREFIX_LEN] = bitset.raw_header_bytes()
            [..BITSET_CRC_PREFIX_LEN]
            .try_into()
            .expect("prefix len");
        let orig_crc = BitsetHeader::compute_crc_bytes(&raw_prefix);
        assert_eq!(orig_crc, bitset.header().header_crc32);

        // Mutating a byte inside [0..28] must invalidate the CRC.
        let mut tampered = raw_prefix;
        tampered[20] ^= 0x01;
        assert_ne!(BitsetHeader::compute_crc_bytes(&tampered), orig_crc);

        // Setting blocks updates mutable header atomics without altering immutable CRC.
        assert!(bitset.is_range_cached(0, 0));
        assert!(!bitset.is_range_cached(0, 1));
        assert!(!bitset.is_range_cached(199, 201)); // out of bounds

        for b in 60..135 {
            assert!(bitset.set_block(b));
        }
        assert_eq!(bitset.cached_blocks(), 75);
        assert_eq!(bitset.header().header_crc32, orig_crc);
        assert!(bitset.is_range_cached(60, 64)); // single-word tail
        assert!(bitset.is_range_cached(60, 70)); // cross-word boundary
        assert!(bitset.is_range_cached(60, 135)); // multi-word span
        assert!(!bitset.is_range_cached(59, 135));
        assert!(!bitset.is_range_cached(60, 136));

        bitset.flush_sync().expect("sync flush");
        drop(bitset);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn clear_before_punch_and_alignment_math() {
        let idx_path = temp_path("punch.tgspidx");
        let data_path = temp_path("punch.bin");
        let file_size = 16u64 * BITSET_BLOCK_SIZE as u64;

        let bitset = ExtentBitset::create_or_open(&idx_path, file_size, BITSET_BLOCK_SIZE)
            .expect("create bitset");
        let data_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&data_path)
            .expect("create data file");
        data_file.set_len(file_size).expect("set data file len");

        for b in 2..8 {
            bitset.set_block(b);
        }
        assert!(bitset.is_range_cached(2, 8));

        let punched = bitset
            .clear_and_punch_blocks(&data_file, 3, 6)
            .expect("clear and punch");
        assert_eq!(punched, 3 * BITSET_BLOCK_SIZE as u64);
        assert!(bitset.is_block_cached(2));
        assert!(!bitset.is_block_cached(3));
        assert!(!bitset.is_block_cached(4));
        assert!(!bitset.is_block_cached(5));
        assert!(bitset.is_block_cached(6));
        assert!(bitset.is_block_cached(7));
        assert_eq!(bitset.cached_blocks(), 3);

        // Verify inward 4 KiB alignment rounding.
        assert_eq!(align_inner_page_range(100, 1_000), None);
        assert_eq!(
            align_inner_page_range(100, 10_000),
            Some((4_096, 4_096))
        );
        assert_eq!(
            align_inner_page_range(4_096, 8_192),
            Some((4_096, 8_192))
        );

        let _ = std::fs::remove_file(&idx_path);
        let _ = std::fs::remove_file(&data_path);
    }

    #[test]
    fn fadvise_protects_head_tail_and_reader_trail() {
        const MIB: u64 = 1024 * 1024;
        // File <= 4 MiB: completely protected.
        assert_eq!(compute_fadvise_dontneed_range(4 * MIB, 4 * MIB), None);
        assert_eq!(compute_fadvise_dontneed_range(3 * MIB, 100 * MIB), None);

        // 100 MiB file, slowest reader at 10 MiB (< 32 MiB + 2 MiB): nothing evictable.
        assert_eq!(compute_fadvise_dontneed_range(100 * MIB, 10 * MIB), None);
        assert_eq!(compute_fadvise_dontneed_range(100 * MIB, 34 * MIB), None);

        // Reader at 40 MiB: evict [2 MiB, 8 MiB) (len = 6 MiB).
        assert_eq!(
            compute_fadvise_dontneed_range(100 * MIB, 40 * MIB),
            Some((2 * MIB, 6 * MIB))
        );

        // Reader at 100 MiB: ceiling is 68 MiB (< 98 MiB tail guard) => [2 MiB, 68 MiB).
        assert_eq!(
            compute_fadvise_dontneed_range(100 * MIB, 100 * MIB),
            Some((2 * MIB, 66 * MIB))
        );

        // Reader far past EOF: clamped to protected tail start (98 MiB) => [2 MiB, 98 MiB).
        assert_eq!(
            compute_fadvise_dontneed_range(100 * MIB, 200 * MIB),
            Some((2 * MIB, 96 * MIB))
        );
    }

    #[test]
    fn uring_descriptor_and_config_defaults() {
        assert_eq!(std::mem::size_of::<SlabIoCmd>(), 16);
        let cfg = UringConfig::default();
        assert!(cfg.single_issuer);
        assert!(cfg.defer_taskrun);
        assert!(cfg.coop_taskrun);
        let cmd = SlabIoCmd::new(SlabIoOp::Read, 3, 7, 12, SLAB_PAYLOAD_BYTES as u32);
        assert_eq!(cmd.op, SlabIoOp::Read as u8);
        assert_eq!(cmd.fd_slot, 3);
        assert_eq!(cmd.buf_idx, 7);
        assert_eq!(cmd.block_idx, 12);
        assert_eq!(cmd.len, SLAB_PAYLOAD_BYTES as u32);
    }
}

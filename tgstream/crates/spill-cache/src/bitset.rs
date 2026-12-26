//! Memory-mapped extent bitset index, sparse hole punching, and trailing page-cache eviction
//! (Errata E-2 & E-5).
//!
//! Durability rule (Erratum E-2): do **not** run a periodic 2s `MS_ASYNC` timer. Call
//! [`ExtentBitset::flush_sync`] on `SIGTERM` / graceful shutdown only.

use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crc32fast::Hasher;
use memmap2::MmapMut;

use crate::SpillError;

/// Magic header identifying a TGStream extent bitset index file.
pub const BITSET_MAGIC: &[u8; 8] = b"TGSPIDX1";
/// On-disk bitset header version.
pub const BITSET_VERSION: u32 = 1;
/// Default block granularity (512 KiB).
pub const BITSET_BLOCK_SIZE: u32 = 524_288;
/// Byte length of the immutable CRC-protected header prefix (`[0..28]`).
pub const BITSET_CRC_PREFIX_LEN: usize = 28;
/// Total header size in bytes (exact 64 bytes).
pub const BITSET_HEADER_BYTES: usize = 64;

/// OS page size used to align `FALLOC_FL_PUNCH_HOLE` and `POSIX_FADV_DONTNEED` ranges.
pub const PAGE_ALIGN_BYTES: u64 = 4_096;
/// Protected head region retained in page cache (2 MiB, Erratum E-5).
pub const PROTECTED_HEAD_BYTES: u64 = 2 * 1024 * 1024;
/// Protected tail region retained in page cache (2 MiB, Erratum E-5).
pub const PROTECTED_TAIL_BYTES: u64 = 2 * 1024 * 1024;
/// Minimum distance behind the slowest active reader before issuing `DONTNEED` (32 MiB, Erratum E-5).
pub const FADVISE_TRAIL_MARGIN_BYTES: u64 = 32 * 1024 * 1024;

/// On-disk header at offset 0 of a `.tgspidx` mmap file (exact 64 bytes).
#[repr(C)]
pub struct BitsetHeader {
    pub magic: [u8; 8],
    pub version: u32,
    pub block_size: u32,
    pub file_size: u64,
    pub total_blocks: u32,
    pub header_crc32: u32,
    pub cached_blocks: AtomicU32,
    pub pin_flags: AtomicU32,
    pub last_touch_sec: AtomicU64,
    pub _reserved: [u8; 16],
}

const _: () = assert!(std::mem::size_of::<BitsetHeader>() == BITSET_HEADER_BYTES);

impl BitsetHeader {
    /// Computes CRC32 over the immutable `[0..28]` prefix fields.
    pub fn compute_crc(
        magic: &[u8; 8],
        version: u32,
        block_size: u32,
        file_size: u64,
        total_blocks: u32,
    ) -> u32 {
        let mut buf = [0u8; BITSET_CRC_PREFIX_LEN];
        buf[0..8].copy_from_slice(magic);
        buf[8..12].copy_from_slice(&version.to_le_bytes());
        buf[12..16].copy_from_slice(&block_size.to_le_bytes());
        buf[16..24].copy_from_slice(&file_size.to_le_bytes());
        buf[24..28].copy_from_slice(&total_blocks.to_le_bytes());
        let mut hasher = Hasher::new();
        hasher.update(&buf);
        hasher.finalize()
    }

    /// Computes CRC32 directly over the raw 28-byte immutable prefix.
    pub fn compute_crc_bytes(prefix: &[u8; BITSET_CRC_PREFIX_LEN]) -> u32 {
        let mut hasher = Hasher::new();
        hasher.update(prefix);
        hasher.finalize()
    }

    /// Validates magic, version, and CRC32 over immutable `[0..28]`.
    pub fn is_valid(&self) -> bool {
        if &self.magic != BITSET_MAGIC || self.version != BITSET_VERSION || self.block_size == 0 {
            return false;
        }
        let expected = Self::compute_crc(
            &self.magic,
            self.version,
            self.block_size,
            self.file_size,
            self.total_blocks,
        );
        self.header_crc32 == expected
    }
}

fn unix_now_sec() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn blocks_for_file(file_size: u64, block_size: u32) -> Result<u32, SpillError> {
    if block_size == 0 {
        return Err(SpillError::InvalidBlockSize(block_size));
    }
    if file_size == 0 {
        return Ok(0);
    }
    let bs = block_size as u64;
    let blocks = file_size
        .checked_add(bs - 1)
        .map(|v| v / bs)
        .unwrap_or_else(|| file_size / bs + 1);
    u32::try_from(blocks).map_err(|_| SpillError::FileTooLarge(file_size))
}

fn word_count_for_blocks(total_blocks: u32) -> usize {
    if total_blocks == 0 {
        0
    } else {
        (total_blocks as usize - 1) / 64 + 1
    }
}

/// Memory-mapped atomic bitset tracking cached 512 KiB blocks for a single sparse spill file.
pub struct ExtentBitset {
    mmap: MmapMut,
    total_blocks: u32,
    word_count: usize,
}

// SAFETY: Header mutable fields and bitmap words use atomic operations exclusively.
unsafe impl Send for ExtentBitset {}
unsafe impl Sync for ExtentBitset {}

impl ExtentBitset {
    /// Creates a new extent bitset or opens and validates an existing one at `path`.
    pub fn create_or_open(
        path: &Path,
        file_size: u64,
        block_size: u32,
    ) -> Result<Self, SpillError> {
        let total_blocks = blocks_for_file(file_size, block_size)?;
        let word_count = word_count_for_blocks(total_blocks);
        let required_len = BITSET_HEADER_BYTES + word_count * std::mem::size_of::<u64>();

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;

        let existing_len = file.metadata()?.len();
        let mut need_init = existing_len != required_len as u64;

        if !need_init {
            let mmap = unsafe { MmapMut::map_mut(&file)? };
            debug_assert_eq!(mmap.as_ptr() as usize % std::mem::align_of::<BitsetHeader>(), 0);
            let hdr = unsafe { &*(mmap.as_ptr() as *const BitsetHeader) };
            if hdr.is_valid()
                && hdr.file_size == file_size
                && hdr.block_size == block_size
                && hdr.total_blocks == total_blocks
            {
                let bitset = Self {
                    mmap,
                    total_blocks,
                    word_count,
                };
                // Reconcile cached_blocks counter with actual set bits on reopen.
                let actual = bitset.count_set_bits();
                bitset.header().cached_blocks.store(actual, Ordering::Release);
                bitset.header().last_touch_sec.store(unix_now_sec(), Ordering::Relaxed);
                return Ok(bitset);
            }
            need_init = true;
        }

        if need_init {
            file.set_len(required_len as u64)?;
        }

        let mut mmap = unsafe { MmapMut::map_mut(&file)? };
        debug_assert_eq!(mmap.as_ptr() as usize % std::mem::align_of::<BitsetHeader>(), 0);
        mmap.fill(0);

        let crc = BitsetHeader::compute_crc(
            BITSET_MAGIC,
            BITSET_VERSION,
            block_size,
            file_size,
            total_blocks,
        );
        let now = unix_now_sec();
        unsafe {
            let hdr = &mut *(mmap.as_mut_ptr() as *mut BitsetHeader);
            hdr.magic = *BITSET_MAGIC;
            hdr.version = BITSET_VERSION;
            hdr.block_size = block_size;
            hdr.file_size = file_size;
            hdr.total_blocks = total_blocks;
            hdr.header_crc32 = crc;
            hdr.cached_blocks = AtomicU32::new(0);
            hdr.pin_flags = AtomicU32::new(0);
            hdr.last_touch_sec = AtomicU64::new(now);
            hdr._reserved = [0u8; 16];
        }

        Ok(Self {
            mmap,
            total_blocks,
            word_count,
        })
    }

    /// Returns a reference to the mapped [`BitsetHeader`].
    #[inline]
    pub fn header(&self) -> &BitsetHeader {
        unsafe { &*(self.mmap.as_ptr() as *const BitsetHeader) }
    }

    /// Returns the total number of blocks tracked by this bitset.
    #[inline]
    pub fn total_blocks(&self) -> u32 {
        self.total_blocks
    }

    /// Returns the cached block counter (updated atomically on set/clear).
    #[inline]
    pub fn cached_blocks(&self) -> u32 {
        self.header().cached_blocks.load(Ordering::Acquire)
    }

    /// Returns the raw byte slice of the mapped header (`[0..64]`), useful for CRC verification.
    #[inline]
    pub fn raw_header_bytes(&self) -> &[u8] {
        &self.mmap[..BITSET_HEADER_BYTES]
    }

    #[inline]
    fn words(&self) -> &[AtomicU64] {
        if self.word_count == 0 {
            return &[];
        }
        unsafe {
            let ptr = self.mmap.as_ptr().add(BITSET_HEADER_BYTES) as *const AtomicU64;
            std::slice::from_raw_parts(ptr, self.word_count)
        }
    }

    /// Marks `block_idx` as cached using `AtomicU64::fetch_or(Release)`.
    /// Returns `true` if the bit transitioned from 0 to 1.
    pub fn set_block(&self, block_idx: u32) -> bool {
        if block_idx >= self.total_blocks {
            return false;
        }
        let word_idx = (block_idx / 64) as usize;
        let bit = block_idx % 64;
        let mask = 1u64 << bit;
        let prev = self.words()[word_idx].fetch_or(mask, Ordering::Release);
        if prev & mask == 0 {
            self.header().cached_blocks.fetch_add(1, Ordering::Relaxed);
            self.header()
                .last_touch_sec
                .store(unix_now_sec(), Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Clears `block_idx` using `AtomicU64::fetch_and(Release)`.
    /// Returns `true` if the bit transitioned from 1 to 0.
    pub fn clear_block(&self, block_idx: u32) -> bool {
        if block_idx >= self.total_blocks {
            return false;
        }
        let word_idx = (block_idx / 64) as usize;
        let bit = block_idx % 64;
        let mask = 1u64 << bit;
        let prev = self.words()[word_idx].fetch_and(!mask, Ordering::Release);
        if prev & mask != 0 {
            self.header().cached_blocks.fetch_sub(1, Ordering::Relaxed);
            self.header()
                .last_touch_sec
                .store(unix_now_sec(), Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Returns `true` if `block_idx` is currently marked cached.
    #[inline]
    pub fn is_block_cached(&self, block_idx: u32) -> bool {
        if block_idx >= self.total_blocks {
            return false;
        }
        let word_idx = (block_idx / 64) as usize;
        let bit = block_idx % 64;
        let word = self.words()[word_idx].load(Ordering::Acquire);
        (word & (1u64 << bit)) != 0
    }

    /// Checks whether every block in the half-open range `[start_block, end_block)` is cached
    /// using O(1) word-mask arithmetic per 64-bit word.
    pub fn is_range_cached(&self, start_block: u32, end_block: u32) -> bool {
        if start_block >= end_block {
            return true;
        }
        if end_block > self.total_blocks {
            return false;
        }

        let words = self.words();
        let first_word = (start_block / 64) as usize;
        let last_word = ((end_block - 1) / 64) as usize;
        let start_bit = start_block % 64;
        let end_bit = (end_block - 1) % 64;

        if first_word == last_word {
            let width = end_bit - start_bit + 1;
            let mask = if width == 64 {
                u64::MAX
            } else {
                ((1u64 << width) - 1) << start_bit
            };
            return (words[first_word].load(Ordering::Acquire) & mask) == mask;
        }

        let head_mask = u64::MAX << start_bit;
        if (words[first_word].load(Ordering::Acquire) & head_mask) != head_mask {
            return false;
        }

        for word in &words[(first_word + 1)..last_word] {
            if word.load(Ordering::Acquire) != u64::MAX {
                return false;
            }
        }

        let tail_width = end_bit + 1;
        let tail_mask = if tail_width == 64 {
            u64::MAX
        } else {
            (1u64 << tail_width) - 1
        };
        (words[last_word].load(Ordering::Acquire) & tail_mask) == tail_mask
    }

    /// Synchronously flushes the mmap to disk (`msync(MS_SYNC)`).
    ///
    /// Per Erratum E-2, call on `SIGTERM` / graceful shutdown **only** — do not invoke on a
    /// periodic 2s `MS_ASYNC` timer.
    pub fn flush_sync(&self) -> Result<(), SpillError> {
        self.mmap.flush()?;
        Ok(())
    }

    /// Clears bits in `[start_block, end_block)` **before** punching the backing file hole,
    /// guaranteeing readers never observe a cleared hole as still cached.
    pub fn clear_and_punch_blocks(
        &self,
        file: &File,
        start_block: u32,
        end_block: u32,
    ) -> Result<u64, SpillError> {
        if start_block >= end_block {
            return Ok(0);
        }
        let clamped_end = end_block.min(self.total_blocks);
        // Step 1: clear bits FIRST (Release ordering).
        for b in start_block..clamped_end {
            self.clear_block(b);
        }
        // Step 2: punch backing storage hole aligned to 4 KiB.
        let bs = self.header().block_size as u64;
        let offset = (start_block as u64) * bs;
        let len = ((clamped_end - start_block) as u64) * bs;
        punch_hole_range(file, offset, len)
    }

    fn count_set_bits(&self) -> u32 {
        let mut count = 0u32;
        for w in self.words() {
            count = count.saturating_add(w.load(Ordering::Acquire).count_ones());
        }
        count
    }
}

/// Computes the inner 4 KiB-aligned range `(aligned_offset, aligned_len)` strictly contained
/// within `[offset, offset + len)`. Returns `None` if no full page fits.
#[inline]
pub fn align_inner_page_range(offset: u64, len: u64) -> Option<(u64, u64)> {
    if len == 0 {
        return None;
    }
    let end = offset.saturating_add(len);
    let mask = PAGE_ALIGN_BYTES - 1;
    let aligned_start = (offset.saturating_add(mask)) & !mask;
    let aligned_end = end & !mask;
    if aligned_end > aligned_start {
        Some((aligned_start, aligned_end - aligned_start))
    } else {
        None
    }
}

/// Punches a sparse hole over the 4 KiB-aligned subrange inside `[offset, offset + len)`.
/// Returns the number of bytes punched.
///
/// Callers must clear corresponding [`ExtentBitset`] bits *before* calling this function.
#[cfg(target_os = "linux")]
pub fn punch_hole_range(file: &File, offset: u64, len: u64) -> Result<u64, SpillError> {
    use std::os::unix::io::AsRawFd;

    let Some((aligned_off, aligned_len)) = align_inner_page_range(offset, len) else {
        return Ok(0);
    };
    let rc = unsafe {
        libc::fallocate(
            file.as_raw_fd(),
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            aligned_off as libc::off_t,
            aligned_len as libc::off_t,
        )
    };
    if rc != 0 {
        return Err(SpillError::Io(std::io::Error::last_os_error()));
    }
    Ok(aligned_len)
}

/// Portable non-Linux stub returning the aligned hole length that would be punched.
#[cfg(not(target_os = "linux"))]
pub fn punch_hole_range(_file: &File, offset: u64, len: u64) -> Result<u64, SpillError> {
    Ok(align_inner_page_range(offset, len)
        .map(|(_, aligned_len)| aligned_len)
        .unwrap_or(0))
}

/// Computes the page-cache eviction range per Erratum E-5:
/// - Protects head `[0, 2 MiB)`
/// - Protects tail `[file_size - 2 MiB, file_size)`
/// - Targets only the clean interior strictly `> 32 MiB` behind `slowest_reader_off`
/// - Aligned inward to 4 KiB page boundaries.
pub fn compute_fadvise_dontneed_range(
    file_size: u64,
    slowest_reader_off: u64,
) -> Option<(u64, u64)> {
    let protected_tail_start = file_size.saturating_sub(PROTECTED_TAIL_BYTES);
    if protected_tail_start <= PROTECTED_HEAD_BYTES {
        return None;
    }
    let trailing_ceiling = slowest_reader_off.saturating_sub(FADVISE_TRAIL_MARGIN_BYTES);
    let raw_start = PROTECTED_HEAD_BYTES;
    let raw_end = trailing_ceiling.min(protected_tail_start);
    if raw_end <= raw_start {
        return None;
    }
    align_inner_page_range(raw_start, raw_end - raw_start)
}

/// Advises the kernel to drop clean trailing interior page-cache pages (`POSIX_FADV_DONTNEED`)
/// while strictly protecting the first 2 MiB, last 2 MiB, and 32 MiB behind the slowest reader
/// (Erratum E-5).
#[cfg(target_os = "linux")]
pub fn fadvise_dontneed_trailing(
    file: &File,
    file_size: u64,
    slowest_reader_off: u64,
) -> Result<Option<(u64, u64)>, SpillError> {
    use std::os::unix::io::AsRawFd;

    let Some((off, len)) = compute_fadvise_dontneed_range(file_size, slowest_reader_off) else {
        return Ok(None);
    };
    // posix_fadvise returns 0 on success or a positive errno value directly.
    let rc = unsafe {
        libc::posix_fadvise(
            file.as_raw_fd(),
            off as libc::off_t,
            len as libc::off_t,
            libc::POSIX_FADV_DONTNEED,
        )
    };
    if rc != 0 {
        return Err(SpillError::Io(std::io::Error::from_raw_os_error(rc)));
    }
    Ok(Some((off, len)))
}

/// Portable non-Linux stub returning the range that would be passed to `POSIX_FADV_DONTNEED`.
#[cfg(not(target_os = "linux"))]
pub fn fadvise_dontneed_trailing(
    _file: &File,
    file_size: u64,
    slowest_reader_off: u64,
) -> Result<Option<(u64, u64)>, SpillError> {
    Ok(compute_fadvise_dontneed_range(file_size, slowest_reader_off))
}

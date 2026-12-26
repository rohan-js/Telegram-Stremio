//! Contiguous 32.50 MiB slab arena for zero-copy MTProto reads and disk spill I/O (Erratum E-1).
//!
//! Each of the 64 slabs has a fixed stride of 532,480 bytes:
//! - 4 KiB headroom (for `-84` / `-81` MTProto zero-copy read offsets)
//! - 512 KiB aligned payload
//! - 4 KiB tailroom (for block-cipher/alignment padding)

use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;

use crate::SpillError;

/// Leading scratch space before payload for `-84` / `-81` MTProto zero-copy framing.
pub const SLAB_HEADROOM_BYTES: usize = 4_096;
/// Fixed payload capacity of each slab (512 KiB).
pub const SLAB_PAYLOAD_BYTES: usize = 524_288;
/// Trailing scratch space after payload for cipher/alignment padding.
pub const SLAB_TAILROOM_BYTES: usize = 4_096;
/// Total stride per slab (headroom + payload + tailroom = 532,480 bytes).
pub const SLAB_STRIDE_BYTES: usize = 532_480;
/// Total number of slabs in the arena (64 * 532,480 = 34,078,720 bytes = 32.50 MiB exact).
pub const SLAB_COUNT: usize = 64;
/// Exact total arena size in bytes (32.50 MiB).
pub const SLAB_ARENA_BYTES: usize = SLAB_STRIDE_BYTES * SLAB_COUNT;

/// Maximum number of slabs a single stream may hold concurrently.
pub const MAX_SLABS_PER_STREAM: usize = 10;
/// Tier reservation cap for head/moov/mkv-header blocks.
pub const TIER_HEAD_CAP: usize = 8;
/// Tier reservation cap for tail/seek-table blocks.
pub const TIER_TAIL_CAP: usize = 6;
/// Tier reservation cap for interactive seek blocks.
pub const TIER_SEEK_CAP: usize = 6;
/// Tier reservation cap for emergency recovery reads.
pub const TIER_EMERG_CAP: usize = 4;

const _: () = assert!(
    SLAB_HEADROOM_BYTES + SLAB_PAYLOAD_BYTES + SLAB_TAILROOM_BYTES == SLAB_STRIDE_BYTES
);
const _: () = assert!(SLAB_ARENA_BYTES == 34_078_720);

/// Lifecycle state stored inside [`SlabHeader::state`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SlabState {
    Free = 0,
    Acquired = 1,
    Reading = 2,
    Ready = 3,
    Writing = 4,
}

/// Priority / admission tier for slab acquisition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SlabTier {
    General = 0,
    Head = 1,
    Tail = 2,
    Seek = 3,
    Emergency = 4,
}

impl SlabTier {
    /// Returns the concurrency cap for this tier, or `None` for the general pool.
    #[inline]
    pub const fn cap(self) -> Option<usize> {
        match self {
            SlabTier::General => None,
            SlabTier::Head => Some(TIER_HEAD_CAP),
            SlabTier::Tail => Some(TIER_TAIL_CAP),
            SlabTier::Seek => Some(TIER_SEEK_CAP),
            SlabTier::Emergency => Some(TIER_EMERG_CAP),
        }
    }

    #[inline]
    const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(SlabTier::General),
            1 => Some(SlabTier::Head),
            2 => Some(SlabTier::Tail),
            3 => Some(SlabTier::Seek),
            4 => Some(SlabTier::Emergency),
            _ => None,
        }
    }
}

/// Cache-line-aligned per-slab metadata header (exact 64 bytes, 64-byte aligned).
#[repr(C, align(64))]
pub struct SlabHeader {
    pub state: AtomicU8,
    pub tier: u8,
    pub _pad0: u16,
    pub stream_id: u32,
    pub block_idx: u32,
    pub payload_len: u32,
    pub frame_head_off: u16,
    pub frame_tail_pad: u16,
    pub ref_count: AtomicU32,
    pub generation: AtomicU64,
    pub last_touch_ns: AtomicU64,
    pub _reserved: [u8; 24],
}

const _: () = assert!(
    std::mem::size_of::<SlabHeader>() == 64 && std::mem::align_of::<SlabHeader>() == 64
);

impl SlabHeader {
    pub const fn new() -> Self {
        Self {
            state: AtomicU8::new(SlabState::Free as u8),
            tier: SlabTier::General as u8,
            _pad0: 0,
            stream_id: 0,
            block_idx: 0,
            payload_len: 0,
            frame_head_off: 0,
            frame_tail_pad: 0,
            ref_count: AtomicU32::new(0),
            generation: AtomicU64::new(0),
            last_touch_ns: AtomicU64::new(0),
            _reserved: [0u8; 24],
        }
    }
}

impl Default for SlabHeader {
    fn default() -> Self {
        Self::new()
    }
}

struct ArenaBacking {
    ptr: *mut u8,
    total_len: usize,
    #[cfg(not(target_os = "linux"))]
    _storage: Vec<u8>,
}

// SAFETY: ArenaBacking owns its contiguous memory region exclusively and only exposes
// it through &SlabArena (immutable metadata) or &mut SlabArena (exclusive slice access).
unsafe impl Send for ArenaBacking {}
unsafe impl Sync for ArenaBacking {}

impl ArenaBacking {
    #[cfg(target_os = "linux")]
    fn allocate(total_len: usize) -> Result<Self, SpillError> {
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                total_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(SpillError::Io(std::io::Error::last_os_error()));
        }
        // Best-effort opt-out of transparent huge pages to avoid E2.1.Micro memory bloat.
        let rc = unsafe { libc::madvise(ptr, total_len, libc::MADV_NOHUGEPAGE) };
        if rc != 0 {
            tracing::debug!(
                error = %std::io::Error::last_os_error(),
                "madvise(MADV_NOHUGEPAGE) returned non-zero"
            );
        }
        Ok(Self {
            ptr: ptr as *mut u8,
            total_len,
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn allocate(total_len: usize) -> Result<Self, SpillError> {
        let align = SLAB_HEADROOM_BYTES;
        let mut storage = vec![0u8; total_len + align];
        let raw = storage.as_mut_ptr() as usize;
        let offset = (align - (raw % align)) % align;
        let ptr = unsafe { storage.as_mut_ptr().add(offset) };
        Ok(Self {
            ptr,
            total_len,
            _storage: storage,
        })
    }
}

#[cfg(target_os = "linux")]
impl Drop for ArenaBacking {
    fn drop(&mut self) {
        if !self.ptr.is_null() && self.total_len > 0 {
            unsafe {
                libc::munmap(self.ptr as *mut libc::c_void, self.total_len);
            }
        }
    }
}

struct SlotEntry {
    in_use: bool,
    tier: SlabTier,
    stream_id: u32,
}

struct ArenaBookkeeping {
    slots: [SlotEntry; SLAB_COUNT],
    free_list: Vec<usize>,
    tier_in_use: [usize; 5],
    total_in_use: usize,
}

impl ArenaBookkeeping {
    fn new() -> Self {
        let slots = std::array::from_fn(|_| SlotEntry {
            in_use: false,
            tier: SlabTier::General,
            stream_id: 0,
        });
        let free_list = (0..SLAB_COUNT).rev().collect();
        Self {
            slots,
            free_list,
            tier_in_use: [0; 5],
            total_in_use: 0,
        }
    }

    fn stream_in_use(&self, stream_id: u32) -> usize {
        self.slots
            .iter()
            .filter(|s| s.in_use && s.stream_id == stream_id)
            .count()
    }
}

/// Fixed-size 64-slot contiguous slab arena backing streaming and disk spill I/O.
pub struct SlabArena {
    backing: ArenaBacking,
    headers: Box<[SlabHeader; SLAB_COUNT]>,
    bookkeeping: Mutex<ArenaBookkeeping>,
}

impl SlabArena {
    /// Allocates a new 64-slot (`32.50 MiB`) contiguous slab arena.
    pub fn new() -> Result<Self, SpillError> {
        let backing = ArenaBacking::allocate(SLAB_ARENA_BYTES)?;
        let headers = Box::new(std::array::from_fn(|_| SlabHeader::new()));
        Ok(Self {
            backing,
            headers,
            bookkeeping: Mutex::new(ArenaBookkeeping::new()),
        })
    }

    /// Returns the page-aligned base pointer of the contiguous arena backing.
    #[inline]
    pub fn base_ptr(&self) -> *const u8 {
        self.backing.ptr
    }

    /// Returns the total arena size in bytes (`34,078,720` = 32.50 MiB).
    #[inline]
    pub const fn total_bytes(&self) -> usize {
        SLAB_ARENA_BYTES
    }

    /// Returns the header for slab `idx`, if in bounds.
    #[inline]
    pub fn header(&self, idx: usize) -> Option<&SlabHeader> {
        self.headers.get(idx)
    }

    /// Acquires a slab in `tier` without binding it to a specific stream quota.
    pub fn acquire(&self, tier: SlabTier) -> Result<usize, SpillError> {
        self.acquire_inner(tier, 0, false)
    }

    /// Acquires a slab in `tier` while enforcing [`MAX_SLABS_PER_STREAM`] for `stream_id`.
    pub fn acquire_for_stream(&self, tier: SlabTier, stream_id: u32) -> Result<usize, SpillError> {
        self.acquire_inner(tier, stream_id, true)
    }

    fn acquire_inner(
        &self,
        tier: SlabTier,
        stream_id: u32,
        enforce_stream_cap: bool,
    ) -> Result<usize, SpillError> {
        let mut bk = self
            .bookkeeping
            .lock()
            .map_err(|_| SpillError::LockPoisoned)?;

        if let Some(cap) = tier.cap() {
            if bk.tier_in_use[tier.index()] >= cap {
                return Err(SpillError::TierCapExceeded {
                    tier: tier as u8,
                    cap,
                });
            }
        }

        if enforce_stream_cap {
            let held = bk.stream_in_use(stream_id);
            if held >= MAX_SLABS_PER_STREAM {
                return Err(SpillError::StreamCapExceeded {
                    stream_id,
                    cap: MAX_SLABS_PER_STREAM,
                });
            }
        }

        let idx = bk.free_list.pop().ok_or(SpillError::PoolExhausted)?;
        bk.slots[idx] = SlotEntry {
            in_use: true,
            tier,
            stream_id,
        };
        bk.tier_in_use[tier.index()] += 1;
        bk.total_in_use += 1;

        let hdr = &self.headers[idx];
        hdr.state.store(SlabState::Acquired as u8, Ordering::Release);
        hdr.ref_count.store(1, Ordering::Release);
        hdr.generation.fetch_add(1, Ordering::AcqRel);
        // SAFETY: `idx` was popped exclusively from the free list; bookkeeping lock is held.
        let _ = SlabTier::from_u8(tier as u8);

        Ok(idx)
    }

    /// Releases slab `idx` back to the free list.
    pub fn release(&self, idx: usize) -> Result<(), SpillError> {
        if idx >= SLAB_COUNT {
            return Err(SpillError::InvalidSlabIndex(idx));
        }

        let mut bk = self
            .bookkeeping
            .lock()
            .map_err(|_| SpillError::LockPoisoned)?;

        if !bk.slots[idx].in_use {
            return Err(SpillError::SlabNotInUse(idx));
        }

        let tier = bk.slots[idx].tier;
        bk.slots[idx].in_use = false;
        bk.slots[idx].stream_id = 0;
        bk.slots[idx].tier = SlabTier::General;
        bk.tier_in_use[tier.index()] = bk.tier_in_use[tier.index()].saturating_sub(1);
        bk.total_in_use = bk.total_in_use.saturating_sub(1);
        bk.free_list.push(idx);

        let hdr = &self.headers[idx];
        hdr.ref_count.store(0, Ordering::Release);
        hdr.state.store(SlabState::Free as u8, Ordering::Release);

        Ok(())
    }

    /// Returns an immutable slice over the 512 KiB payload region of slab `idx`.
    pub fn payload_slice(&self, idx: usize) -> Result<&[u8], SpillError> {
        if idx >= SLAB_COUNT {
            return Err(SpillError::InvalidSlabIndex(idx));
        }
        let off = idx * SLAB_STRIDE_BYTES + SLAB_HEADROOM_BYTES;
        Ok(unsafe { std::slice::from_raw_parts(self.backing.ptr.add(off), SLAB_PAYLOAD_BYTES) })
    }

    /// Returns a mutable slice over the 512 KiB payload region of slab `idx`.
    pub fn payload_mut(&mut self, idx: usize) -> Result<&mut [u8], SpillError> {
        if idx >= SLAB_COUNT {
            return Err(SpillError::InvalidSlabIndex(idx));
        }
        let off = idx * SLAB_STRIDE_BYTES + SLAB_HEADROOM_BYTES;
        Ok(unsafe {
            std::slice::from_raw_parts_mut(self.backing.ptr.add(off), SLAB_PAYLOAD_BYTES)
        })
    }

    /// Returns an immutable slice over the full frame (headroom + payload + tailroom).
    pub fn frame_slice(&self, idx: usize) -> Result<&[u8], SpillError> {
        if idx >= SLAB_COUNT {
            return Err(SpillError::InvalidSlabIndex(idx));
        }
        let off = idx * SLAB_STRIDE_BYTES;
        Ok(unsafe { std::slice::from_raw_parts(self.backing.ptr.add(off), SLAB_STRIDE_BYTES) })
    }

    /// Returns a mutable slice over the full frame (headroom + payload + tailroom),
    /// enabling `-84` / `-81` MTProto zero-copy reads directly into headroom + payload.
    pub fn frame_mut(&mut self, idx: usize) -> Result<&mut [u8], SpillError> {
        if idx >= SLAB_COUNT {
            return Err(SpillError::InvalidSlabIndex(idx));
        }
        let off = idx * SLAB_STRIDE_BYTES;
        Ok(unsafe {
            std::slice::from_raw_parts_mut(self.backing.ptr.add(off), SLAB_STRIDE_BYTES)
        })
    }

    /// Returns a mutable zero-copy read window starting `head_back` bytes before payload
    /// (for `-84` / `-81` MTProto headers) and spanning `len` bytes into payload/tailroom.
    pub fn zero_copy_read_mut(
        &mut self,
        idx: usize,
        head_back: usize,
        len: usize,
    ) -> Result<&mut [u8], SpillError> {
        if idx >= SLAB_COUNT {
            return Err(SpillError::InvalidSlabIndex(idx));
        }
        if head_back > SLAB_HEADROOM_BYTES {
            return Err(SpillError::FrameBoundsExceeded {
                head_back,
                len,
                stride: SLAB_STRIDE_BYTES,
            });
        }
        let start_in_frame = SLAB_HEADROOM_BYTES - head_back;
        if start_in_frame.saturating_add(len) > SLAB_STRIDE_BYTES {
            return Err(SpillError::FrameBoundsExceeded {
                head_back,
                len,
                stride: SLAB_STRIDE_BYTES,
            });
        }
        let off = idx * SLAB_STRIDE_BYTES + start_in_frame;
        Ok(unsafe { std::slice::from_raw_parts_mut(self.backing.ptr.add(off), len) })
    }

    /// Returns the number of currently acquired slabs in `tier`.
    pub fn tier_in_use(&self, tier: SlabTier) -> usize {
        self.bookkeeping
            .lock()
            .map(|bk| bk.tier_in_use[tier.index()])
            .unwrap_or(0)
    }

    /// Returns the total number of currently acquired slabs across all tiers.
    pub fn total_in_use(&self) -> usize {
        self.bookkeeping
            .lock()
            .map(|bk| bk.total_in_use)
            .unwrap_or(0)
    }

    /// Returns the number of currently acquired slabs held by `stream_id`.
    pub fn stream_in_use(&self, stream_id: u32) -> usize {
        self.bookkeeping
            .lock()
            .map(|bk| bk.stream_in_use(stream_id))
            .unwrap_or(0)
    }
}

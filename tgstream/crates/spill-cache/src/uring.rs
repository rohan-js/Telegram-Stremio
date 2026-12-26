//! Low-overhead `io_uring` reactor configuration and 16-byte slab I/O descriptors.
//!
//! Strictly disables `SQPOLL` so the reactor never burns a spinning kernel thread on the
//! Oracle E2.1.Micro host. Uses `SINGLE_ISSUER | DEFER_TASKRUN | COOP_TASKRUN`.

use crate::SpillError;

/// Default submission queue depth for the spill-cache `io_uring` reactor.
pub const DEFAULT_URING_ENTRIES: u32 = 128;

/// Configuration for building the spill-cache `io_uring` reactor.
///
/// `SQPOLL` is intentionally absent and must **never** be enabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UringConfig {
    /// Submission queue size (power of two).
    pub entries: u32,
    /// Enable `IORING_SETUP_SINGLE_ISSUER`.
    pub single_issuer: bool,
    /// Enable `IORING_SETUP_DEFER_TASKRUN`.
    pub defer_taskrun: bool,
    /// Enable `IORING_SETUP_COOP_TASKRUN`.
    pub coop_taskrun: bool,
}

impl UringConfig {
    /// Returns the recommended low-overhead config (`SINGLE_ISSUER | DEFER_TASKRUN | COOP_TASKRUN`,
    /// strictly no `SQPOLL`).
    #[inline]
    pub const fn recommended() -> Self {
        Self {
            entries: DEFAULT_URING_ENTRIES,
            single_issuer: true,
            defer_taskrun: true,
            coop_taskrun: true,
        }
    }
}

impl Default for UringConfig {
    fn default() -> Self {
        Self::recommended()
    }
}

/// Operation tag encoded inside [`SlabIoCmd::op`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SlabIoOp {
    Read = 1,
    Write = 2,
    Fsync = 3,
    PunchHole = 4,
    FadviseDontNeed = 5,
}

/// Compact 16-byte submission/completion descriptor for slab-backed I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct SlabIoCmd {
    pub op: u8,
    pub flags: u8,
    pub fd_slot: u16,
    pub buf_idx: u16,
    pub _pad: u16,
    pub block_idx: u32,
    pub len: u32,
}

const _: () = assert!(std::mem::size_of::<SlabIoCmd>() == 16);

impl SlabIoCmd {
    /// Creates a new 16-byte slab I/O command descriptor.
    #[inline]
    pub const fn new(op: SlabIoOp, fd_slot: u16, buf_idx: u16, block_idx: u32, len: u32) -> Self {
        Self {
            op: op as u8,
            flags: 0,
            fd_slot,
            buf_idx,
            _pad: 0,
            block_idx,
            len,
        }
    }
}

/// Linux `io_uring` reactor wrapper configured with `SINGLE_ISSUER | DEFER_TASKRUN | COOP_TASKRUN`
/// and strictly without `SQPOLL`.
#[cfg(target_os = "linux")]
pub struct UringReactor {
    config: UringConfig,
    ring: io_uring::IoUring,
}

#[cfg(target_os = "linux")]
impl UringReactor {
    /// Builds a new `io_uring` instance with the requested config (no `SQPOLL`).
    pub fn new(config: UringConfig) -> Result<Self, SpillError> {
        let mut builder = io_uring::IoUring::builder();
        if config.single_issuer {
            builder.setup_single_issuer();
        }
        if config.defer_taskrun {
            builder.setup_defer_taskrun();
        }
        if config.coop_taskrun {
            builder.setup_coop_taskrun();
        }
        let ring = builder.build(config.entries)?;
        Ok(Self { config, ring })
    }

    /// Returns whether real `io_uring` support is compiled in on this platform.
    #[inline]
    pub const fn is_supported() -> bool {
        true
    }

    /// Returns the active [`UringConfig`].
    #[inline]
    pub const fn config(&self) -> &UringConfig {
        &self.config
    }

    /// Returns a shared reference to the underlying `io_uring::IoUring`.
    #[inline]
    pub fn ring(&self) -> &io_uring::IoUring {
        &self.ring
    }

    /// Returns a mutable reference to the underlying `io_uring::IoUring`.
    #[inline]
    pub fn ring_mut(&mut self) -> &mut io_uring::IoUring {
        &mut self.ring
    }
}

/// Portable stub for non-Linux development and unit tests.
#[cfg(not(target_os = "linux"))]
pub struct UringReactor {
    config: UringConfig,
}

#[cfg(not(target_os = "linux"))]
impl UringReactor {
    /// Creates a portable stub reactor storing `config`.
    pub fn new(config: UringConfig) -> Result<Self, SpillError> {
        Ok(Self { config })
    }

    /// Returns whether real `io_uring` support is compiled in on this platform.
    #[inline]
    pub const fn is_supported() -> bool {
        false
    }

    /// Returns the active [`UringConfig`].
    #[inline]
    pub const fn config(&self) -> &UringConfig {
        &self.config
    }
}

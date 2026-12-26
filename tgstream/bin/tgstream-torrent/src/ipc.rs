use std::mem::size_of;

/// Magic tag identifying a `TorrentIpcFrame` on the Unix socket wire.
pub const IPC_MAGIC: u32 = 0x5447_5452; // "TGTR"

/// Current IPC wire protocol version.
pub const IPC_VERSION: u16 = 1;

/// IPC status: success.
pub const IPC_STATUS_OK: u32 = 0;

/// IPC status: invalid frame (bad magic, version, or unknown opcode).
pub const IPC_STATUS_INVALID_FRAME: u32 = 1;

/// IPC status: out of bounds or rejected by worker state.
pub const IPC_STATUS_REJECTED: u32 = 2;

/// IPC opcode: liveness ping / echo.
pub const OP_PING: u16 = 1;

/// IPC opcode: query current `PieceWindowController` state.
pub const OP_STATUS: u16 = 2;

/// IPC opcode: reset in-flight readahead accounting to zero.
pub const OP_RESET_WINDOW: u16 = 3;

/// IPC opcode: update `PieceWindowController` max readahead bytes (`req.length`).
pub const OP_SET_WINDOW: u16 = 4;

/// IPC opcode: request clean worker shutdown.
pub const OP_SHUTDOWN: u16 = 5;

/// Auto-split ceiling for standard Telegram Bot API uploads (2,000 MiB).
pub const BOT_SPLIT_LIMIT_BYTES: u64 = 2_000 * 1024 * 1024;

/// Auto-split ceiling for Telegram Userbot (Premium) uploads (4,000 MiB).
pub const USERBOT_SPLIT_LIMIT_BYTES: u64 = 4_000 * 1024 * 1024;

/// Maximum readahead window allowed by `PieceWindowController` (16 MiB).
pub const MAX_READAHEAD_BYTES: usize = 16 * 1024 * 1024;

/// Fixed 64-byte IPC frame shared between `tgstream` and `tgstream-torrent`.
#[repr(C, align(8))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TorrentIpcFrame {
    /// Magic header (`IPC_MAGIC`).
    pub magic: u32,
    /// Protocol version (`IPC_VERSION`).
    pub version: u16,
    /// Opcode identifying the request/response kind.
    pub opcode: u16,
    /// Monotonic request correlation identifier.
    pub request_id: u64,
    /// File or torrent byte offset for the operation.
    pub offset: u64,
    /// Requested or returned byte length.
    pub length: u32,
    /// Flags bitfield (bit 0 = userbot split limit, bit 1 = sequential priority).
    pub flags: u32,
    /// Status code (0 = ok, 1 = invalid frame, 2 = out of bounds / rejected).
    pub status: u32,
    /// Reserved for future use (must be zeroed).
    pub reserved: u32,
    /// Truncated 20-byte SHA-1 info-hash (plus 4 bytes padding to reach 64 bytes).
    pub info_hash_prefix: [u8; 20],
    /// Trailing alignment padding.
    pub pad: u32,
}

// Compile-time layout assertions required by the IPC ABI.
const _: () = assert!(size_of::<TorrentIpcFrame>() == 64);
const _: () = assert!(core::mem::align_of::<TorrentIpcFrame>() == 8);

impl TorrentIpcFrame {
    /// Construct a new zero-padded IPC frame.
    pub const fn new(opcode: u16, request_id: u64, offset: u64, length: u32) -> Self {
        Self {
            magic: IPC_MAGIC,
            version: IPC_VERSION,
            opcode,
            request_id,
            offset,
            length,
            flags: 0,
            status: IPC_STATUS_OK,
            reserved: 0,
            info_hash_prefix: [0u8; 20],
            pad: 0,
        }
    }

    /// Encode this frame into a fixed 64-byte little-endian array.
    pub fn to_bytes(self) -> [u8; 64] {
        let mut out = [0u8; 64];
        out[0..4].copy_from_slice(&self.magic.to_le_bytes());
        out[4..6].copy_from_slice(&self.version.to_le_bytes());
        out[6..8].copy_from_slice(&self.opcode.to_le_bytes());
        out[8..16].copy_from_slice(&self.request_id.to_le_bytes());
        out[16..24].copy_from_slice(&self.offset.to_le_bytes());
        out[24..28].copy_from_slice(&self.length.to_le_bytes());
        out[28..32].copy_from_slice(&self.flags.to_le_bytes());
        out[32..36].copy_from_slice(&self.status.to_le_bytes());
        out[36..40].copy_from_slice(&self.reserved.to_le_bytes());
        out[40..60].copy_from_slice(&self.info_hash_prefix);
        out[60..64].copy_from_slice(&self.pad.to_le_bytes());
        out
    }

    /// Decode and validate a fixed 64-byte little-endian frame.
    pub fn from_bytes(buf: &[u8; 64]) -> Result<Self, IpcError> {
        let magic = u32::from_le_bytes(buf[0..4].try_into().expect("slice len 4"));
        if magic != IPC_MAGIC {
            return Err(IpcError::BadMagic(magic));
        }
        let version = u16::from_le_bytes(buf[4..6].try_into().expect("slice len 2"));
        if version != IPC_VERSION {
            return Err(IpcError::UnsupportedVersion(version));
        }
        let mut info_hash_prefix = [0u8; 20];
        info_hash_prefix.copy_from_slice(&buf[40..60]);

        Ok(Self {
            magic,
            version,
            opcode: u16::from_le_bytes(buf[6..8].try_into().expect("slice len 2")),
            request_id: u64::from_le_bytes(buf[8..16].try_into().expect("slice len 8")),
            offset: u64::from_le_bytes(buf[16..24].try_into().expect("slice len 8")),
            length: u32::from_le_bytes(buf[24..28].try_into().expect("slice len 4")),
            flags: u32::from_le_bytes(buf[28..32].try_into().expect("slice len 4")),
            status: u32::from_le_bytes(buf[32..36].try_into().expect("slice len 4")),
            reserved: u32::from_le_bytes(buf[36..40].try_into().expect("slice len 4")),
            info_hash_prefix,
            pad: u32::from_le_bytes(buf[60..64].try_into().expect("slice len 4")),
        })
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum IpcError {
    #[error("invalid IPC frame magic: 0x{0:08x}")]
    BadMagic(u32),
    #[error("unsupported IPC protocol version: {0}")]
    UnsupportedVersion(u16),
}

/// Calculates how many Telegram upload parts a file requires under Bot (`2,000 MiB`)
/// or Userbot (`4,000 MiB`) limits.
#[allow(dead_code)]
pub fn split_count_for_file(file_size_bytes: u64, is_userbot: bool) -> u32 {
    if file_size_bytes == 0 {
        return 1;
    }
    let limit = if is_userbot {
        USERBOT_SPLIT_LIMIT_BYTES
    } else {
        BOT_SPLIT_LIMIT_BYTES
    };
    let parts = file_size_bytes.div_ceil(limit);
    u32::try_from(parts).unwrap_or(u32::MAX)
}

/// Bounds in-flight torrent piece readahead memory to `MAX_READAHEAD_BYTES` (16 MiB).
#[derive(Debug, Clone)]
pub struct PieceWindowController {
    max_bytes: usize,
    in_flight_bytes: usize,
    piece_size: usize,
}

impl PieceWindowController {
    /// Creates a controller capped at `min(max_bytes, MAX_READAHEAD_BYTES)`.
    pub fn new(piece_size: usize, max_bytes: usize) -> Self {
        Self {
            max_bytes: max_bytes.min(MAX_READAHEAD_BYTES),
            in_flight_bytes: 0,
            piece_size: piece_size.max(1),
        }
    }

    /// Returns the hard ceiling for readahead bytes.
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Returns currently reserved readahead bytes.
    pub fn in_flight_bytes(&self) -> usize {
        self.in_flight_bytes
    }

    /// Returns how many additional whole pieces fit within the readahead window.
    pub fn available_pieces(&self) -> usize {
        self.max_bytes
            .saturating_sub(self.in_flight_bytes)
            / self.piece_size
    }

    /// Resets currently reserved in-flight readahead bytes to zero.
    pub fn reset(&mut self) {
        self.in_flight_bytes = 0;
    }

    /// Updates the maximum readahead window size.
    ///
    /// Rejects `0`, values above [`MAX_READAHEAD_BYTES`], or values smaller
    /// than the currently reserved `in_flight_bytes`.
    pub fn set_window(&mut self, max_bytes: usize) -> bool {
        if max_bytes == 0 || max_bytes > MAX_READAHEAD_BYTES || max_bytes < self.in_flight_bytes {
            return false;
        }
        self.max_bytes = max_bytes;
        true
    }

    /// Attempts to reserve `bytes` in the readahead window.
    #[allow(dead_code)]
    pub fn try_reserve(&mut self, bytes: usize) -> bool {
        let Some(next) = self.in_flight_bytes.checked_add(bytes) else {
            return false;
        };
        if next > self.max_bytes {
            return false;
        }
        self.in_flight_bytes = next;
        true
    }

    /// Releases `bytes` back to the readahead budget.
    #[allow(dead_code)]
    pub fn release(&mut self, bytes: usize) {
        self.in_flight_bytes = self.in_flight_bytes.saturating_sub(bytes);
    }
}

/// Dispatches a validated `TorrentIpcFrame` against the live [`PieceWindowController`].
///
/// Returns `(response_frame, should_shutdown)`.
pub fn dispatch_frame(
    req: &TorrentIpcFrame,
    window: &mut PieceWindowController,
) -> (TorrentIpcFrame, bool) {
    match req.opcode {
        OP_PING => {
            let mut resp = TorrentIpcFrame::new(OP_PING, req.request_id, req.offset, req.length);
            resp.info_hash_prefix = req.info_hash_prefix;
            resp.status = IPC_STATUS_OK;
            (resp, false)
        }
        OP_STATUS => {
            let max_len = u32::try_from(window.max_bytes()).unwrap_or(u32::MAX);
            let mut resp = TorrentIpcFrame::new(
                OP_STATUS,
                req.request_id,
                window.in_flight_bytes() as u64,
                max_len,
            );
            resp.flags = u32::try_from(window.available_pieces()).unwrap_or(u32::MAX);
            resp.status = IPC_STATUS_OK;
            (resp, false)
        }
        OP_RESET_WINDOW => {
            window.reset();
            let max_len = u32::try_from(window.max_bytes()).unwrap_or(u32::MAX);
            let mut resp = TorrentIpcFrame::new(OP_RESET_WINDOW, req.request_id, 0, max_len);
            resp.flags = u32::try_from(window.available_pieces()).unwrap_or(u32::MAX);
            resp.status = IPC_STATUS_OK;
            (resp, false)
        }
        OP_SET_WINDOW => {
            let ok = window.set_window(req.length as usize);
            let max_len = u32::try_from(window.max_bytes()).unwrap_or(u32::MAX);
            let mut resp = TorrentIpcFrame::new(
                OP_SET_WINDOW,
                req.request_id,
                window.in_flight_bytes() as u64,
                max_len,
            );
            resp.flags = u32::try_from(window.available_pieces()).unwrap_or(u32::MAX);
            resp.status = if ok {
                IPC_STATUS_OK
            } else {
                IPC_STATUS_REJECTED
            };
            (resp, false)
        }
        OP_SHUTDOWN => {
            let mut resp = TorrentIpcFrame::new(OP_SHUTDOWN, req.request_id, 0, 0);
            resp.status = IPC_STATUS_OK;
            (resp, true)
        }
        unknown => {
            let mut resp = TorrentIpcFrame::new(unknown, req.request_id, req.offset, req.length);
            resp.status = IPC_STATUS_INVALID_FRAME;
            (resp, false)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ipc_frame_is_64_bytes_and_round_trips() {
        assert_eq!(size_of::<TorrentIpcFrame>(), 64);
        let mut frame = TorrentIpcFrame::new(OP_PING, 42, 1024 * 1024, 512 * 1024);
        frame.flags = 0b11;
        frame.info_hash_prefix[0] = 0xab;
        frame.info_hash_prefix[19] = 0xcd;

        let encoded = frame.to_bytes();
        let decoded = TorrentIpcFrame::from_bytes(&encoded).unwrap();
        assert_eq!(decoded, frame);
    }

    #[test]
    fn from_bytes_rejects_bad_magic_and_version() {
        let mut raw = TorrentIpcFrame::new(OP_PING, 1, 0, 0).to_bytes();
        raw[0] = 0x00;
        assert!(matches!(
            TorrentIpcFrame::from_bytes(&raw),
            Err(IpcError::BadMagic(_))
        ));

        let mut raw = TorrentIpcFrame::new(OP_PING, 1, 0, 0).to_bytes();
        raw[4..6].copy_from_slice(&99u16.to_le_bytes());
        assert_eq!(
            TorrentIpcFrame::from_bytes(&raw),
            Err(IpcError::UnsupportedVersion(99))
        );
    }

    #[test]
    fn dispatch_handles_all_opcodes_and_updates_window() {
        let mut win = PieceWindowController::new(2 * 1024 * 1024, MAX_READAHEAD_BYTES);
        assert!(win.try_reserve(4 * 1024 * 1024));

        // PING
        let ping = TorrentIpcFrame::new(OP_PING, 10, 123, 456);
        let (resp, shutdown) = dispatch_frame(&ping, &mut win);
        assert!(!shutdown);
        assert_eq!(resp.opcode, OP_PING);
        assert_eq!(resp.request_id, 10);
        assert_eq!(resp.status, IPC_STATUS_OK);

        // STATUS reflects in-flight and max bytes.
        let status_req = TorrentIpcFrame::new(OP_STATUS, 11, 0, 0);
        let (resp, shutdown) = dispatch_frame(&status_req, &mut win);
        assert!(!shutdown);
        assert_eq!(resp.status, IPC_STATUS_OK);
        assert_eq!(resp.offset, 4 * 1024 * 1024);
        assert_eq!(resp.length, MAX_READAHEAD_BYTES as u32);
        assert_eq!(resp.flags, 6);

        // SET_WINDOW rejects 0, > MAX_READAHEAD_BYTES, and < in_flight_bytes.
        let (resp, _) = dispatch_frame(&TorrentIpcFrame::new(OP_SET_WINDOW, 12, 0, 0), &mut win);
        assert_eq!(resp.status, IPC_STATUS_REJECTED);

        let (resp, _) = dispatch_frame(
            &TorrentIpcFrame::new(OP_SET_WINDOW, 13, 0, (MAX_READAHEAD_BYTES + 1) as u32),
            &mut win,
        );
        assert_eq!(resp.status, IPC_STATUS_REJECTED);

        let (resp, _) = dispatch_frame(
            &TorrentIpcFrame::new(OP_SET_WINDOW, 14, 0, 2 * 1024 * 1024),
            &mut win,
        );
        assert_eq!(resp.status, IPC_STATUS_REJECTED);

        // SET_WINDOW accepts valid window >= in_flight_bytes.
        let (resp, _) = dispatch_frame(
            &TorrentIpcFrame::new(OP_SET_WINDOW, 15, 0, 8 * 1024 * 1024),
            &mut win,
        );
        assert_eq!(resp.status, IPC_STATUS_OK);
        assert_eq!(resp.length, 8 * 1024 * 1024);
        assert_eq!(resp.flags, 2);

        // RESET_WINDOW clears in-flight bytes.
        let (resp, _) = dispatch_frame(&TorrentIpcFrame::new(OP_RESET_WINDOW, 16, 0, 0), &mut win);
        assert_eq!(resp.status, IPC_STATUS_OK);
        assert_eq!(resp.offset, 0);
        assert_eq!(win.in_flight_bytes(), 0);
        assert_eq!(resp.flags, 4);

        // Unknown opcode returns IPC_STATUS_INVALID_FRAME.
        let (resp, shutdown) = dispatch_frame(&TorrentIpcFrame::new(999, 17, 0, 0), &mut win);
        assert!(!shutdown);
        assert_eq!(resp.opcode, 999);
        assert_eq!(resp.status, IPC_STATUS_INVALID_FRAME);

        // SHUTDOWN signals clean exit.
        let (resp, shutdown) = dispatch_frame(&TorrentIpcFrame::new(OP_SHUTDOWN, 18, 0, 0), &mut win);
        assert!(shutdown);
        assert_eq!(resp.opcode, OP_SHUTDOWN);
        assert_eq!(resp.status, IPC_STATUS_OK);
    }

    #[test]
    fn split_count_respects_bot_and_userbot_limits() {
        assert_eq!(split_count_for_file(0, false), 1);
        assert_eq!(split_count_for_file(BOT_SPLIT_LIMIT_BYTES, false), 1);
        assert_eq!(split_count_for_file(BOT_SPLIT_LIMIT_BYTES + 1, false), 2);
        assert_eq!(split_count_for_file(USERBOT_SPLIT_LIMIT_BYTES, true), 1);
        assert_eq!(split_count_for_file(USERBOT_SPLIT_LIMIT_BYTES + 1, true), 2);
        assert_eq!(split_count_for_file(USERBOT_SPLIT_LIMIT_BYTES, false), 2);
    }

    #[test]
    fn piece_window_caps_readahead_at_16_mib() {
        let mut ctrl = PieceWindowController::new(2 * 1024 * 1024, 64 * 1024 * 1024);
        assert_eq!(ctrl.max_bytes(), MAX_READAHEAD_BYTES);
        assert_eq!(ctrl.available_pieces(), 8);

        assert!(ctrl.try_reserve(16 * 1024 * 1024));
        assert!(!ctrl.try_reserve(1));
        ctrl.release(4 * 1024 * 1024);
        assert_eq!(ctrl.in_flight_bytes(), 12 * 1024 * 1024);
        assert_eq!(ctrl.available_pieces(), 2);
    }
}

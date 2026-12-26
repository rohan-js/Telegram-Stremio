//! Zero-allocation media container prober for Telegram-Stremio.
//!
//! Modules:
//! - [`oshash`]: OpenSubtitles 64-bit hash (v2.0.0) with all 4 safety guards.
//! - [`mp4`]: Zero-alloc ISOBMFF/MP4 box walker (`ftyp`, `mvhd`, `mdhd`, `stsd`, `colr`, `dvcC`/`dvvC`).
//! - [`mkv`]: Zero-alloc EBML/Matroska RFC 9559 parser (`Info`, `Tracks`, `Colour`, `BlockAdditionMapping`, `SeekHead -> Cues`).

pub mod mkv;
pub mod mp4;
pub mod oshash;

pub use mkv::{parse_mkv, MkvError, MkvMetadata, MkvTrack};
pub use mp4::{parse_dvc_config, parse_mp4, ColorInfo, DolbyVisionConfig, Mp4Error, Mp4Metadata};
pub use oshash::{
    compute_oshash, compute_oshash_hex, OshashError, OSHASH_CHUNK_SIZE, OSHASH_MIN_FILE_SIZE,
};

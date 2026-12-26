//! Zero-allocation ISOBMFF/MP4 box walker.
//!
//! Extracts:
//! - `ftyp` major brand, minor version, and compatible brands
//! - `moov`/`mvhd` timescale and duration
//! - `trak`/`mdia`/`mdhd` timescale, duration, and packed 5-bit ISO-639-2/T language
//! - `stsd` video and audio codec FourCCs
//! - `colr` (`nclx`) transfer characteristics (16 = PQ HDR10, 18 = HLG)
//! - 24-byte Dolby Vision `dvcC`/`dvvC` (`dv_profile`, `dv_level`, `rpu`, `el`, `bl`)

use std::fmt;

use crate::index::{downsample_entries, KeyframeEntry, SeekIndex, CONTAINER_MP4, MAX_SEEK_KEYFRAMES};

/// Maximum compatible brands stored without heap allocation.
pub const MAX_BRANDS: usize = 8;
/// Maximum video codec FourCCs stored without heap allocation.
pub const MAX_VIDEO_CODECS: usize = 4;
/// Maximum audio codec FourCCs stored without heap allocation.
pub const MAX_AUDIO_CODECS: usize = 8;
/// Maximum ISO-639-2/T languages stored without heap allocation.
pub const MAX_LANGUAGES: usize = 8;

/// Transfer characteristic for SMPTE ST 2084 PQ (HDR10).
pub const TRANSFER_PQ_HDR10: u16 = 16;
/// Transfer characteristic for ARIB STD-B67 HLG.
pub const TRANSFER_HLG: u16 = 18;

/// Parsed `colr` (`nclx`) colour information.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ColorInfo {
    pub color_primaries: u16,
    pub transfer_characteristics: u16,
    pub matrix_coefficients: u16,
    pub full_range: bool,
}

impl ColorInfo {
    #[inline]
    pub fn is_hdr10_pq(&self) -> bool {
        self.transfer_characteristics == TRANSFER_PQ_HDR10
    }

    #[inline]
    pub fn is_hlg(&self) -> bool {
        self.transfer_characteristics == TRANSFER_HLG
    }
}

/// Parsed 24-byte Dolby Vision `dvcC` / `dvvC` configuration record.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DolbyVisionConfig {
    pub version_major: u8,
    pub version_minor: u8,
    pub dv_profile: u8,
    pub dv_level: u8,
    pub rpu_present: bool,
    pub el_present: bool,
    pub bl_present: bool,
    pub bl_signal_compat_id: u8,
}

/// Errors produced when parsing invalid or truncated ISOBMFF/MP4 data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mp4Error {
    /// Input buffer is too short to contain a valid box header.
    TruncatedBox,
    /// Box declares a size smaller than its header length.
    InvalidBoxSize,
}

impl fmt::Display for Mp4Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TruncatedBox => write!(f, "mp4: truncated box"),
            Self::InvalidBoxSize => write!(f, "mp4: invalid box size"),
        }
    }
}

impl std::error::Error for Mp4Error {}

/// Zero-alloc metadata summary extracted from an MP4/ISOBMFF buffer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Mp4Metadata {
    pub major_brand: Option<[u8; 4]>,
    pub minor_version: u32,
    pub compatible_brands: [[u8; 4]; MAX_BRANDS],
    pub compatible_brands_len: usize,

    pub movie_timescale: u32,
    pub movie_duration_ms: Option<u64>,

    pub video_codecs: [[u8; 4]; MAX_VIDEO_CODECS],
    pub video_codecs_len: usize,
    pub audio_codecs: [[u8; 4]; MAX_AUDIO_CODECS],
    pub audio_codecs_len: usize,

    pub languages: [[u8; 3]; MAX_LANGUAGES],
    pub languages_len: usize,

    pub color: Option<ColorInfo>,
    pub dolby_vision: Option<DolbyVisionConfig>,
}

impl Mp4Metadata {
    #[inline]
    pub fn has_hdr10(&self) -> bool {
        self.color.is_some_and(|c| c.is_hdr10_pq())
    }

    #[inline]
    pub fn has_hlg(&self) -> bool {
        self.color.is_some_and(|c| c.is_hlg())
    }

    #[inline]
    pub fn has_dolby_vision(&self) -> bool {
        self.dolby_vision.is_some()
    }

    #[inline]
    pub fn compatible_brands(&self) -> &[[u8; 4]] {
        &self.compatible_brands[..self.compatible_brands_len]
    }

    #[inline]
    pub fn video_codecs(&self) -> &[[u8; 4]] {
        &self.video_codecs[..self.video_codecs_len]
    }

    #[inline]
    pub fn audio_codecs(&self) -> &[[u8; 4]] {
        &self.audio_codecs[..self.audio_codecs_len]
    }

    #[inline]
    pub fn languages(&self) -> &[[u8; 3]] {
        &self.languages[..self.languages_len]
    }

    fn push_brand(&mut self, brand: [u8; 4]) {
        if self.compatible_brands_len < MAX_BRANDS {
            self.compatible_brands[self.compatible_brands_len] = brand;
            self.compatible_brands_len += 1;
        }
    }

    fn push_video_codec(&mut self, fourcc: [u8; 4]) {
        if !self.video_codecs().contains(&fourcc) && self.video_codecs_len < MAX_VIDEO_CODECS {
            self.video_codecs[self.video_codecs_len] = fourcc;
            self.video_codecs_len += 1;
        }
    }

    fn push_audio_codec(&mut self, fourcc: [u8; 4]) {
        if !self.audio_codecs().contains(&fourcc) && self.audio_codecs_len < MAX_AUDIO_CODECS {
            self.audio_codecs[self.audio_codecs_len] = fourcc;
            self.audio_codecs_len += 1;
        }
    }

    fn push_language(&mut self, lang: [u8; 3]) {
        if lang == *b"und" || lang == [0, 0, 0] {
            return;
        }
        if !self.languages().contains(&lang) && self.languages_len < MAX_LANGUAGES {
            self.languages[self.languages_len] = lang;
            self.languages_len += 1;
        }
    }
}

/// Parse a 24-byte Dolby Vision `dvcC` / `dvvC` configuration record.
pub fn parse_dvc_config(payload: &[u8]) -> Option<DolbyVisionConfig> {
    if payload.len() < 24 {
        return None;
    }
    let version_major = payload[0];
    let version_minor = payload[1];
    let b2 = payload[2];
    let b3 = payload[3];
    let b4 = payload[4];

    let dv_profile = (b2 >> 1) & 0x7F;
    let dv_level = ((b2 & 0x01) << 5) | (b3 >> 3);
    let rpu_present = (b3 & 0x04) != 0;
    let el_present = (b3 & 0x02) != 0;
    let bl_present = (b3 & 0x01) != 0;
    let bl_signal_compat_id = (b4 >> 4) & 0x0F;

    Some(DolbyVisionConfig {
        version_major,
        version_minor,
        dv_profile,
        dv_level,
        rpu_present,
        el_present,
        bl_present,
        bl_signal_compat_id,
    })
}

/// Decode a packed 5-bit ISO-639-2/T language code from an `mdhd` box.
#[inline]
pub fn decode_iso639_2(packed: u16) -> [u8; 3] {
    let c0 = (((packed >> 10) & 0x1F) as u8).saturating_add(0x60);
    let c1 = (((packed >> 5) & 0x1F) as u8).saturating_add(0x60);
    let c2 = ((packed & 0x1F) as u8).saturating_add(0x60);
    if (b'a'..=b'z').contains(&c0) && (b'a'..=b'z').contains(&c1) && (b'a'..=b'z').contains(&c2) {
        [c0, c1, c2]
    } else {
        [0, 0, 0]
    }
}

/// Parse an ISOBMFF/MP4 buffer without heap allocation.
pub fn parse_mp4(data: &[u8]) -> Result<Mp4Metadata, Mp4Error> {
    let mut meta = Mp4Metadata::default();
    walk_boxes(data, &mut meta, 0)?;
    Ok(meta)
}

fn read_u16(b: &[u8], off: usize) -> Option<u16> {
    let s = b.get(off..off + 2)?;
    Some(u16::from_be_bytes([s[0], s[1]]))
}

fn read_u32(b: &[u8], off: usize) -> Option<u32> {
    let s = b.get(off..off + 4)?;
    Some(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_u64(b: &[u8], off: usize) -> Option<u64> {
    let s = b.get(off..off + 8)?;
    Some(u64::from_be_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}

fn read_fourcc(b: &[u8], off: usize) -> Option<[u8; 4]> {
    let s = b.get(off..off + 4)?;
    Some([s[0], s[1], s[2], s[3]])
}

fn next_box(data: &[u8], pos: usize) -> Result<Option<([u8; 4], &[u8], usize)>, Mp4Error> {
    if pos >= data.len() {
        return Ok(None);
    }
    if data.len() - pos < 8 {
        return Err(Mp4Error::TruncatedBox);
    }
    let size32 = u32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]);
    let box_type = [data[pos + 4], data[pos + 5], data[pos + 6], data[pos + 7]];

    let (header_len, total_size) = if size32 == 1 {
        if data.len() - pos < 16 {
            return Err(Mp4Error::TruncatedBox);
        }
        let size64 = read_u64(data, pos + 8).ok_or(Mp4Error::TruncatedBox)?;
        if size64 < 16 {
            return Err(Mp4Error::InvalidBoxSize);
        }
        (16usize, size64 as usize)
    } else if size32 == 0 {
        (8usize, data.len() - pos)
    } else {
        if (size32 as usize) < 8 {
            return Err(Mp4Error::InvalidBoxSize);
        }
        (8usize, size32 as usize)
    };

    let end = pos.saturating_add(total_size).min(data.len());
    let payload = &data[pos + header_len..end];
    Ok(Some((box_type, payload, end)))
}

fn is_video_codec(fourcc: [u8; 4]) -> bool {
    matches!(
        &fourcc,
        b"avc1"
            | b"avc3"
            | b"hvc1"
            | b"hev1"
            | b"av01"
            | b"dav1"
            | b"vp09"
            | b"dvh1"
            | b"dvhe"
            | b"mp4v"
    )
}

fn is_audio_codec(fourcc: [u8; 4]) -> bool {
    matches!(
        &fourcc,
        b"mp4a"
            | b"ac-3"
            | b"ec-3"
            | b"ac-4"
            | b"opus"
            | b"flac"
            | b"alac"
            | b"mlpa"
            | b"dts "
            | b"dtsc"
            | b"dtsh"
            | b"dtsl"
            | b"dtse"
    )
}

fn walk_boxes(data: &[u8], meta: &mut Mp4Metadata, depth: u8) -> Result<(), Mp4Error> {
    if depth > 10 {
        return Ok(());
    }
    let mut pos = 0usize;
    while let Some((box_type, payload, next_pos)) = next_box(data, pos)? {
        match &box_type {
            b"ftyp" => parse_ftyp(payload, meta),
            b"moov" | b"trak" | b"mdia" | b"minf" | b"stbl" => {
                let _ = walk_boxes(payload, meta, depth + 1);
            }
            b"mvhd" => parse_mvhd(payload, meta),
            b"mdhd" => parse_mdhd(payload, meta),
            b"stsd" => parse_stsd(payload, meta, depth + 1),
            b"colr" => parse_colr(payload, meta),
            b"dvcC" | b"dvvC" => {
                if let Some(dv) = parse_dvc_config(payload) {
                    meta.dolby_vision = Some(dv);
                }
            }
            _ => {}
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
    Ok(())
}

fn parse_ftyp(payload: &[u8], meta: &mut Mp4Metadata) {
    if let Some(major) = read_fourcc(payload, 0) {
        meta.major_brand = Some(major);
    }
    if let Some(minor) = read_u32(payload, 4) {
        meta.minor_version = minor;
    }
    let mut off = 8usize;
    while let Some(brand) = read_fourcc(payload, off) {
        meta.push_brand(brand);
        off += 4;
    }
}

fn parse_mvhd(payload: &[u8], meta: &mut Mp4Metadata) {
    let Some(&version) = payload.first() else {
        return;
    };
    let (timescale, duration) = if version == 1 {
        let Some(ts) = read_u32(payload, 20) else {
            return;
        };
        let Some(dur) = read_u64(payload, 24) else {
            return;
        };
        (ts, dur)
    } else {
        let Some(ts) = read_u32(payload, 12) else {
            return;
        };
        let Some(dur) = read_u32(payload, 16) else {
            return;
        };
        (ts, dur as u64)
    };
    if timescale > 0 {
        meta.movie_timescale = timescale;
        meta.movie_duration_ms = Some(
            (duration as u128)
                .saturating_mul(1000)
                .checked_div(timescale as u128)
                .unwrap_or(0) as u64,
        );
    }
}

fn parse_mdhd(payload: &[u8], meta: &mut Mp4Metadata) {
    let Some(&version) = payload.first() else {
        return;
    };
    let (timescale, duration, lang_packed) = if version == 1 {
        let Some(ts) = read_u32(payload, 20) else {
            return;
        };
        let Some(dur) = read_u64(payload, 24) else {
            return;
        };
        let Some(lang) = read_u16(payload, 32) else {
            return;
        };
        (ts, dur, lang)
    } else {
        let Some(ts) = read_u32(payload, 12) else {
            return;
        };
        let Some(dur) = read_u32(payload, 16) else {
            return;
        };
        let Some(lang) = read_u16(payload, 20) else {
            return;
        };
        (ts, dur as u64, lang)
    };
    let lang = decode_iso639_2(lang_packed);
    meta.push_language(lang);
    if meta.movie_duration_ms.is_none() && timescale > 0 && duration > 0 {
        meta.movie_duration_ms = Some(
            (duration as u128)
                .saturating_mul(1000)
                .checked_div(timescale as u128)
                .unwrap_or(0) as u64,
        );
    }
}

fn parse_stsd(payload: &[u8], meta: &mut Mp4Metadata, depth: u8) {
    let Some(entry_count) = read_u32(payload, 4) else {
        return;
    };
    let mut pos = 8usize;
    for _ in 0..entry_count {
        let Ok(Some((codec, entry_payload, next_pos))) = next_box(payload, pos) else {
            break;
        };
        if is_video_codec(codec) {
            meta.push_video_codec(codec);
            // VisualSampleEntry has 78 bytes of fixed header before child boxes (colr, dvcC, dvvC, ...).
            if entry_payload.len() > 78 {
                let _ = walk_boxes(&entry_payload[78..], meta, depth + 1);
            }
        } else if is_audio_codec(codec) {
            meta.push_audio_codec(codec);
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
}

fn parse_colr(payload: &[u8], meta: &mut Mp4Metadata) {
    if payload.len() < 11 {
        return;
    }
    if &payload[0..4] != b"nclx" {
        return;
    }
    let Some(color_primaries) = read_u16(payload, 4) else {
        return;
    };
    let Some(transfer_characteristics) = read_u16(payload, 6) else {
        return;
    };
    let Some(matrix_coefficients) = read_u16(payload, 8) else {
        return;
    };
    let full_range = (payload[10] & 0x80) != 0;
    meta.color = Some(ColorInfo {
        color_primaries,
        transfer_characteristics,
        matrix_coefficients,
        full_range,
    });
}

/// Walk `moov -> trak (hdlr == "vide") -> minf -> stbl` and build a [`SeekIndex`].
///
/// Uses `stts`, `stsc`, `stco`/`co64`, optional `stsz` (for exact intra-chunk byte
/// offsets when present), and optional `stss` (falling back to evenly sampled sync
/// entries when `stss` is absent).
pub fn parse_mp4_seek_index(data: &[u8], max_keyframes: usize) -> Option<SeekIndex> {
    if max_keyframes == 0 {
        return None;
    }
    let cap = max_keyframes.min(MAX_SEEK_KEYFRAMES);

    let mut pos = 0usize;
    while let Ok(Some((box_type, payload, next_pos))) = next_box(data, pos) {
        if &box_type == b"moov" {
            if let Some(idx) = parse_moov_seek_index(payload, cap) {
                return Some(idx);
            }
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
    None
}

fn parse_moov_seek_index(moov: &[u8], cap: usize) -> Option<SeekIndex> {
    let mut movie_duration_ms: Option<u64> = None;
    let mut pos = 0usize;
    while let Ok(Some((box_type, payload, next_pos))) = next_box(moov, pos) {
        if &box_type == b"mvhd" {
            let mut tmp = Mp4Metadata::default();
            parse_mvhd(payload, &mut tmp);
            movie_duration_ms = tmp.movie_duration_ms;
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }

    pos = 0;
    while let Ok(Some((box_type, payload, next_pos))) = next_box(moov, pos) {
        if &box_type == b"trak" {
            if let Some(idx) = parse_trak_seek_index(payload, movie_duration_ms, cap) {
                return Some(idx);
            }
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
    None
}

fn find_child_box<'a>(parent: &'a [u8], target: &[u8; 4]) -> Option<&'a [u8]> {
    let mut pos = 0usize;
    while let Ok(Some((box_type, payload, next_pos))) = next_box(parent, pos) {
        if &box_type == target {
            return Some(payload);
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
    None
}

fn parse_mdhd_timing(payload: &[u8]) -> Option<(u32, u64)> {
    let &version = payload.first()?;
    if version == 1 {
        Some((read_u32(payload, 20)?, read_u64(payload, 24)?))
    } else {
        Some((read_u32(payload, 12)?, read_u32(payload, 16)? as u64))
    }
}

fn parse_trak_seek_index(
    trak: &[u8],
    movie_duration_ms: Option<u64>,
    cap: usize,
) -> Option<SeekIndex> {
    let mdia = find_child_box(trak, b"mdia")?;
    let hdlr = find_child_box(mdia, b"hdlr")?;
    if hdlr.get(8..12)? != b"vide" {
        return None;
    }

    let (timescale, track_dur) = find_child_box(mdia, b"mdhd")
        .and_then(parse_mdhd_timing)
        .unwrap_or((0, 0));
    if timescale == 0 {
        return None;
    }

    let minf = find_child_box(mdia, b"minf")?;
    let stbl = find_child_box(minf, b"stbl")?;

    let stts = parse_stts(find_child_box(stbl, b"stts")?)?;
    let stsc = parse_stsc(find_child_box(stbl, b"stsc")?)?;
    let chunk_offsets = if let Some(co64) = find_child_box(stbl, b"co64") {
        parse_co64(co64)?
    } else {
        parse_stco(find_child_box(stbl, b"stco")?)?
    };
    if stts.is_empty() || stsc.is_empty() || chunk_offsets.is_empty() {
        return None;
    }

    let stsz = find_child_box(stbl, b"stsz").and_then(parse_stsz);
    let mut sync_samples = find_child_box(stbl, b"stss").and_then(parse_stss);
    if let Some(ref mut ss) = sync_samples {
        ss.sort_unstable();
        ss.dedup();
    }

    let total_samples: u64 = stts.iter().map(|&(count, _)| count as u64).sum();
    if total_samples == 0 {
        return None;
    }
    let no_stss_stride = if sync_samples.is_none() && total_samples > (cap as u64) {
        (total_samples / (cap as u64)).max(1)
    } else {
        1
    };

    let mut entries = Vec::new();
    let mut stts_idx = 0usize;
    let mut stts_rem = stts[0].0;
    let mut stsc_idx = 0usize;
    let mut ss_idx = 0usize;
    let mut dts: u64 = 0;
    let mut sample_idx: u64 = 0; // 0-based

    for (chunk_zero_idx, &chunk_off) in chunk_offsets.iter().enumerate() {
        let chunk_num = (chunk_zero_idx + 1) as u32;
        while stsc_idx + 1 < stsc.len() && stsc[stsc_idx + 1].0 <= chunk_num {
            stsc_idx += 1;
        }
        let samples_in_chunk = stsc[stsc_idx].1;
        let mut cur_off = chunk_off;

        for _ in 0..samples_in_chunk {
            if stts_idx >= stts.len() {
                break;
            }
            let sample_num = sample_idx + 1;
            let is_sync = match sync_samples {
                Some(ref ss) => {
                    while ss_idx < ss.len() && (ss[ss_idx] as u64) < sample_num {
                        ss_idx += 1;
                    }
                    ss_idx < ss.len() && (ss[ss_idx] as u64) == sample_num
                }
                None => {
                    sample_idx == 0
                        || sample_num == total_samples
                        || sample_idx % no_stss_stride == 0
                }
            };

            if is_sync {
                let time_ms = ((dts as u128).saturating_mul(1000) / (timescale as u128))
                    .min(u32::MAX as u128) as u32;
                entries.push(KeyframeEntry {
                    time_ms,
                    offset: cur_off,
                });
            }

            let delta = stts[stts_idx].1 as u64;
            dts = dts.saturating_add(delta);
            stts_rem = stts_rem.saturating_sub(1);
            if stts_rem == 0 {
                stts_idx += 1;
                if stts_idx < stts.len() {
                    stts_rem = stts[stts_idx].0;
                }
            }

            if let Some(ref sizes) = stsz {
                if let Some(sz) = sizes.sample_size(sample_idx as usize) {
                    cur_off = cur_off.saturating_add(sz as u64);
                }
            }

            sample_idx += 1;
        }
    }

    if entries.is_empty() {
        return None;
    }

    let duration_ms = if track_dur > 0 {
        ((track_dur as u128).saturating_mul(1000) / (timescale as u128)) as u64
    } else {
        movie_duration_ms.unwrap_or_else(|| {
            entries
                .iter()
                .map(|e| e.time_ms as u64)
                .max()
                .unwrap_or(0)
        })
    };

    let mut idx = SeekIndex::new(CONTAINER_MP4, duration_ms, entries);
    downsample_entries(&mut idx.entries, cap);
    Some(idx)
}

fn parse_stts(payload: &[u8]) -> Option<Vec<(u32, u32)>> {
    let count = read_u32(payload, 4)? as usize;
    let max_avail = payload.len().saturating_sub(8) / 8;
    let count = count.min(max_avail);
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let off = 8 + i * 8;
        let sample_count = read_u32(payload, off)?;
        let sample_delta = read_u32(payload, off + 4)?;
        if sample_count > 0 {
            out.push((sample_count, sample_delta));
        }
    }
    Some(out)
}

fn parse_stsc(payload: &[u8]) -> Option<Vec<(u32, u32)>> {
    let count = read_u32(payload, 4)? as usize;
    let max_avail = payload.len().saturating_sub(8) / 12;
    let count = count.min(max_avail);
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let off = 8 + i * 12;
        let first_chunk = read_u32(payload, off)?;
        let samples_per_chunk = read_u32(payload, off + 4)?;
        out.push((first_chunk, samples_per_chunk));
    }
    Some(out)
}

fn parse_stco(payload: &[u8]) -> Option<Vec<u64>> {
    let count = read_u32(payload, 4)? as usize;
    let max_avail = payload.len().saturating_sub(8) / 4;
    let count = count.min(max_avail);
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        out.push(read_u32(payload, 8 + i * 4)? as u64);
    }
    Some(out)
}

fn parse_co64(payload: &[u8]) -> Option<Vec<u64>> {
    let count = read_u32(payload, 4)? as usize;
    let max_avail = payload.len().saturating_sub(8) / 8;
    let count = count.min(max_avail);
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        out.push(read_u64(payload, 8 + i * 8)?);
    }
    Some(out)
}

fn parse_stss(payload: &[u8]) -> Option<Vec<u32>> {
    let count = read_u32(payload, 4)? as usize;
    let max_avail = payload.len().saturating_sub(8) / 4;
    let count = count.min(max_avail);
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        out.push(read_u32(payload, 8 + i * 4)?);
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

enum StszTable<'a> {
    Uniform(u32),
    Variable(&'a [u8], usize),
}

impl<'a> StszTable<'a> {
    fn sample_size(&self, idx: usize) -> Option<u32> {
        match *self {
            Self::Uniform(sz) => Some(sz),
            Self::Variable(bytes, count) => {
                if idx >= count {
                    return None;
                }
                read_u32(bytes, idx * 4)
            }
        }
    }
}

fn parse_stsz(payload: &[u8]) -> Option<StszTable<'_>> {
    let uniform_size = read_u32(payload, 4)?;
    if uniform_size != 0 {
        return Some(StszTable::Uniform(uniform_size));
    }
    let count = read_u32(payload, 8)? as usize;
    let avail = payload.len().saturating_sub(12) / 4;
    Some(StszTable::Variable(&payload[12..], count.min(avail)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn box_wrap(box_type: &[u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + payload.len());
        let size = (8 + payload.len()) as u32;
        out.extend_from_slice(&size.to_be_bytes());
        out.extend_from_slice(box_type);
        out.extend_from_slice(payload);
        out
    }

    fn encode_iso639_2(code: &[u8; 3]) -> u16 {
        let c0 = ((code[0] - 0x60) as u16) & 0x1F;
        let c1 = ((code[1] - 0x60) as u16) & 0x1F;
        let c2 = ((code[2] - 0x60) as u16) & 0x1F;
        (c0 << 10) | (c1 << 5) | c2
    }

    #[test]
    fn parses_dvcc_24_byte_record() {
        // Profile 8, Level 6 (0b000110), rpu=1, el=0, bl=1, compat_id=1
        // byte2 = (8 << 1) | (6 >> 5) = 0x10
        // byte3 = ((6 & 0x1F) << 3) | (1 << 2) | (0 << 1) | 1 = 0x35
        // byte4 = 1 << 4 = 0x10
        let mut dvcc = [0u8; 24];
        dvcc[0] = 1;
        dvcc[1] = 0;
        dvcc[2] = 0x10;
        dvcc[3] = 0x35;
        dvcc[4] = 0x10;

        let parsed = parse_dvc_config(&dvcc).expect("valid 24-byte dvcC");
        assert_eq!(parsed.version_major, 1);
        assert_eq!(parsed.version_minor, 0);
        assert_eq!(parsed.dv_profile, 8);
        assert_eq!(parsed.dv_level, 6);
        assert!(parsed.rpu_present);
        assert!(!parsed.el_present);
        assert!(parsed.bl_present);
        assert_eq!(parsed.bl_signal_compat_id, 1);

        assert!(parse_dvc_config(&dvcc[..23]).is_none());
    }

    #[test]
    fn parses_ftyp_mvhd_mdhd_stsd_colr_and_dvcc() {
        let mut ftyp_payload = Vec::new();
        ftyp_payload.extend_from_slice(b"isom");
        ftyp_payload.extend_from_slice(&512u32.to_be_bytes());
        ftyp_payload.extend_from_slice(b"iso2");
        ftyp_payload.extend_from_slice(b"mp41");
        let ftyp = box_wrap(b"ftyp", &ftyp_payload);

        let mut mvhd_payload = vec![0u8; 20];
        mvhd_payload[12..16].copy_from_slice(&1000u32.to_be_bytes());
        mvhd_payload[16..20].copy_from_slice(&7_200_000u32.to_be_bytes());
        let mvhd = box_wrap(b"mvhd", &mvhd_payload);

        let mut mdhd_payload = vec![0u8; 24];
        mdhd_payload[12..16].copy_from_slice(&48_000u32.to_be_bytes());
        mdhd_payload[16..20].copy_from_slice(&480_000u32.to_be_bytes());
        mdhd_payload[20..22].copy_from_slice(&encode_iso639_2(b"mal").to_be_bytes());
        let mdhd = box_wrap(b"mdhd", &mdhd_payload);

        let mut colr_payload = Vec::new();
        colr_payload.extend_from_slice(b"nclx");
        colr_payload.extend_from_slice(&9u16.to_be_bytes()); // BT.2020
        colr_payload.extend_from_slice(&TRANSFER_PQ_HDR10.to_be_bytes());
        colr_payload.extend_from_slice(&9u16.to_be_bytes());
        colr_payload.push(0x00);
        let colr = box_wrap(b"colr", &colr_payload);

        let mut dvcc_payload = [0u8; 24];
        dvcc_payload[0] = 1;
        dvcc_payload[2] = 0x0A; // profile 5
        dvcc_payload[3] = 0x35; // level 6, rpu=1, el=0, bl=1
        let dvcc = box_wrap(b"dvvC", &dvcc_payload);

        let mut hev1_payload = vec![0u8; 78];
        hev1_payload.extend_from_slice(&colr);
        hev1_payload.extend_from_slice(&dvcc);
        let hev1 = box_wrap(b"hev1", &hev1_payload);

        let ec3_payload = vec![0u8; 28];
        let ec3 = box_wrap(b"ec-3", &ec3_payload);

        let mut stsd_payload = Vec::new();
        stsd_payload.extend_from_slice(&0u32.to_be_bytes()); // version + flags
        stsd_payload.extend_from_slice(&2u32.to_be_bytes()); // 2 entries
        stsd_payload.extend_from_slice(&hev1);
        stsd_payload.extend_from_slice(&ec3);
        let stsd = box_wrap(b"stsd", &stsd_payload);

        let stbl = box_wrap(b"stbl", &stsd);
        let minf = box_wrap(b"minf", &stbl);
        let mut mdia_payload = Vec::new();
        mdia_payload.extend_from_slice(&mdhd);
        mdia_payload.extend_from_slice(&minf);
        let mdia = box_wrap(b"mdia", &mdia_payload);
        let trak = box_wrap(b"trak", &mdia);
        let mut moov_payload = Vec::new();
        moov_payload.extend_from_slice(&mvhd);
        moov_payload.extend_from_slice(&trak);
        let moov = box_wrap(b"moov", &moov_payload);

        let mut file = Vec::new();
        file.extend_from_slice(&ftyp);
        file.extend_from_slice(&moov);

        let meta = parse_mp4(&file).unwrap();
        assert_eq!(meta.major_brand, Some(*b"isom"));
        assert_eq!(meta.compatible_brands(), &[*b"iso2", *b"mp41"]);
        assert_eq!(meta.movie_timescale, 1000);
        assert_eq!(meta.movie_duration_ms, Some(7_200_000));
        assert_eq!(meta.languages(), &[*b"mal"]);
        assert_eq!(meta.video_codecs(), &[*b"hev1"]);
        assert_eq!(meta.audio_codecs(), &[*b"ec-3"]);
        assert!(meta.has_hdr10());
        assert!(!meta.has_hlg());
        let dv = meta.dolby_vision.expect("dvvC parsed");
        assert_eq!(dv.dv_profile, 5);
        assert_eq!(dv.dv_level, 6);
        assert!(dv.rpu_present);
        assert!(!dv.el_present);
        assert!(dv.bl_present);
    }

    #[test]
    fn parses_synthetic_mp4_seek_index_with_stss_and_co64() {
        // hdlr with handler_type = "vide"
        let mut hdlr_payload = vec![0u8; 24];
        hdlr_payload[8..12].copy_from_slice(b"vide");
        let hdlr = box_wrap(b"hdlr", &hdlr_payload);

        // mdhd: timescale = 1000, duration = 6000 ms
        let mut mdhd_payload = vec![0u8; 24];
        mdhd_payload[12..16].copy_from_slice(&1000u32.to_be_bytes());
        mdhd_payload[16..20].copy_from_slice(&6000u32.to_be_bytes());
        let mdhd = box_wrap(b"mdhd", &mdhd_payload);

        // stts: 6 samples, each delta 1000 (1s)
        let mut stts_payload = Vec::new();
        stts_payload.extend_from_slice(&0u32.to_be_bytes());
        stts_payload.extend_from_slice(&1u32.to_be_bytes());
        stts_payload.extend_from_slice(&6u32.to_be_bytes());
        stts_payload.extend_from_slice(&1000u32.to_be_bytes());
        let stts = box_wrap(b"stts", &stts_payload);

        // stsc: 2 samples per chunk starting at chunk 1
        let mut stsc_payload = Vec::new();
        stsc_payload.extend_from_slice(&0u32.to_be_bytes());
        stsc_payload.extend_from_slice(&1u32.to_be_bytes());
        stsc_payload.extend_from_slice(&1u32.to_be_bytes());
        stsc_payload.extend_from_slice(&2u32.to_be_bytes());
        stsc_payload.extend_from_slice(&1u32.to_be_bytes());
        let stsc = box_wrap(b"stsc", &stsc_payload);

        // stsz: uniform 500 bytes per sample
        let mut stsz_payload = Vec::new();
        stsz_payload.extend_from_slice(&0u32.to_be_bytes());
        stsz_payload.extend_from_slice(&500u32.to_be_bytes());
        stsz_payload.extend_from_slice(&6u32.to_be_bytes());
        let stsz = box_wrap(b"stsz", &stsz_payload);

        // co64: 3 chunks at 10000, 20000, 30000
        let mut co64_payload = Vec::new();
        co64_payload.extend_from_slice(&0u32.to_be_bytes());
        co64_payload.extend_from_slice(&3u32.to_be_bytes());
        co64_payload.extend_from_slice(&10_000u64.to_be_bytes());
        co64_payload.extend_from_slice(&20_000u64.to_be_bytes());
        co64_payload.extend_from_slice(&30_000u64.to_be_bytes());
        let co64 = box_wrap(b"co64", &co64_payload);

        // stss: sync samples 1, 4, 5 (1-based)
        // sample 1 -> chunk 1, intra 0 => t=0, off=10000
        // sample 4 -> chunk 2, intra 1 => t=3000, off=20500
        // sample 5 -> chunk 3, intra 0 => t=4000, off=30000
        let mut stss_payload = Vec::new();
        stss_payload.extend_from_slice(&0u32.to_be_bytes());
        stss_payload.extend_from_slice(&3u32.to_be_bytes());
        stss_payload.extend_from_slice(&1u32.to_be_bytes());
        stss_payload.extend_from_slice(&4u32.to_be_bytes());
        stss_payload.extend_from_slice(&5u32.to_be_bytes());
        let stss = box_wrap(b"stss", &stss_payload);

        let mut stbl_payload = Vec::new();
        stbl_payload.extend_from_slice(&stts);
        stbl_payload.extend_from_slice(&stsc);
        stbl_payload.extend_from_slice(&stsz);
        stbl_payload.extend_from_slice(&co64);
        stbl_payload.extend_from_slice(&stss);
        let stbl = box_wrap(b"stbl", &stbl_payload);
        let minf = box_wrap(b"minf", &stbl);
        let mut mdia_payload = Vec::new();
        mdia_payload.extend_from_slice(&mdhd);
        mdia_payload.extend_from_slice(&hdlr);
        mdia_payload.extend_from_slice(&minf);
        let mdia = box_wrap(b"mdia", &mdia_payload);
        let trak = box_wrap(b"trak", &mdia);
        let moov = box_wrap(b"moov", &trak);

        let idx = parse_mp4_seek_index(&moov, 4096).expect("valid MP4 seek index");
        assert_eq!(idx.container, CONTAINER_MP4);
        assert_eq!(idx.duration_ms, 6000);
        assert_eq!(
            idx.entries,
            vec![
                KeyframeEntry { time_ms: 0, offset: 10_000 },
                KeyframeEntry { time_ms: 3000, offset: 20_500 },
                KeyframeEntry { time_ms: 4000, offset: 30_000 },
            ]
        );
        assert_eq!(idx.time_to_byte(3500), Some(20_500));

        // Without stss: falls back to all samples (capped evenly).
        let mut stbl_no_stss = Vec::new();
        stbl_no_stss.extend_from_slice(&stts);
        stbl_no_stss.extend_from_slice(&stsc);
        stbl_no_stss.extend_from_slice(&stsz);
        stbl_no_stss.extend_from_slice(&co64);
        let moov_no_stss = box_wrap(
            b"moov",
            &box_wrap(
                b"trak",
                &box_wrap(
                    b"mdia",
                    &[mdhd, hdlr, box_wrap(b"minf", &box_wrap(b"stbl", &stbl_no_stss))].concat(),
                ),
            ),
        );
        let idx_no_stss = parse_mp4_seek_index(&moov_no_stss, 3).expect("fallback without stss");
        assert_eq!(idx_no_stss.entries.len(), 3);
        assert_eq!(idx_no_stss.entries[0].time_ms, 0);
        assert_eq!(idx_no_stss.entries.last().unwrap().time_ms, 5000);
    }
}

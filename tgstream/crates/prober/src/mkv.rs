//! Zero-allocation EBML / Matroska (RFC 9559) parser.
//!
//! Extracts:
//! - EBML header `DocType`
//! - Segment `Info`: `TimestampScale` (default 1_000_000 ns) and `Duration` (f32/f64)
//! - `Tracks`: `TrackType`, `CodecID`, ISO-639-2/BCP-47 language, video `Colour` transfer (16 PQ / 18 HLG)
//! - `BlockAdditionMapping` Dolby Vision (`dvcC`/`dvvC` extra data)
//! - `SeekHead -> Cues` byte offset

use std::fmt;

use crate::index::{downsample_entries, KeyframeEntry, SeekIndex, CONTAINER_MKV, MAX_SEEK_KEYFRAMES};
use crate::mp4::{parse_dvc_config, DolbyVisionConfig, TRANSFER_HLG, TRANSFER_PQ_HDR10};

/// Maximum tracks stored without heap allocation.
pub const MAX_MKV_TRACKS: usize = 16;
/// Maximum codec ID bytes stored per track.
pub const MAX_CODEC_ID_LEN: usize = 24;
/// Maximum DocType bytes stored.
pub const MAX_DOCTYPE_LEN: usize = 16;
/// Maximum language tag bytes stored per track.
pub const MAX_LANG_LEN: usize = 16;

// RFC 9559 / Matroska EBML Element IDs (with marker bit preserved).
const ID_EBML: u64 = 0x1A45_DFA3;
const ID_DOC_TYPE: u64 = 0x4282;
const ID_SEGMENT: u64 = 0x1853_8067;
const ID_SEEK_HEAD: u64 = 0x114D_9B74;
const ID_SEEK: u64 = 0x4DBB;
const ID_SEEK_ID: u64 = 0x53AB;
const ID_SEEK_POSITION: u64 = 0x53AC;
const ID_INFO: u64 = 0x1549_A966;
const ID_TIMESTAMP_SCALE: u64 = 0x2AD7_B1;
const ID_DURATION: u64 = 0x4489;
const ID_TRACKS: u64 = 0x1654_AE6B;
const ID_TRACK_ENTRY: u64 = 0xAE;
const ID_TRACK_TYPE: u64 = 0x83;
const ID_CODEC_ID: u64 = 0x86;
const ID_LANGUAGE: u64 = 0x22B5_9C;
const ID_LANGUAGE_BCP47: u64 = 0x22B5_9D;
const ID_VIDEO: u64 = 0xE0;
const ID_PIXEL_WIDTH: u64 = 0xB0;
const ID_PIXEL_HEIGHT: u64 = 0xBA;
const ID_COLOUR: u64 = 0x55B0;
const ID_COLOUR_TRANSFER: u64 = 0x55BA;
const ID_COLOUR_PRIMARIES: u64 = 0x55BB;
const ID_COLOUR_MATRIX: u64 = 0x55B1;
const ID_BLOCK_ADDITION_MAPPING: u64 = 0x41E4;
const ID_BLOCK_ADD_ID_TYPE: u64 = 0x41E7;
const ID_BLOCK_ADD_ID_EXTRA_DATA: u64 = 0x41ED;
const ID_CUES: u64 = 0x1C53_BB6B;
const ID_CUE_POINT: u64 = 0xBB;
const ID_CUE_TIME: u64 = 0xB3;
const ID_CUE_TRACK_POSITIONS: u64 = 0xB7;
const ID_CUE_CLUSTER_POSITION: u64 = 0xF1;

const BLOCK_ADD_TYPE_DVCC: u64 = 0x6476_6343; // "dvcC"
const BLOCK_ADD_TYPE_DVVC: u64 = 0x6476_7643; // "dvvC"

/// Errors produced when parsing malformed EBML/Matroska data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MkvError {
    /// Input does not begin with a valid EBML element ID.
    InvalidEbmlHeader,
    /// Input ended mid-element header.
    TruncatedElement,
}

impl fmt::Display for MkvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEbmlHeader => write!(f, "mkv: invalid EBML header"),
            Self::TruncatedElement => write!(f, "mkv: truncated EBML element"),
        }
    }
}

impl std::error::Error for MkvError {}

/// Single zero-alloc Matroska track summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MkvTrack {
    /// 1 = video, 2 = audio, 17 = subtitle.
    pub track_type: u8,
    pub codec_id: [u8; MAX_CODEC_ID_LEN],
    pub codec_id_len: usize,
    pub language: [u8; MAX_LANG_LEN],
    pub language_len: usize,
    pub pixel_width: u32,
    pub pixel_height: u32,
    pub transfer_characteristics: Option<u16>,
    pub colour_primaries: Option<u16>,
    pub matrix_coefficients: Option<u16>,
    pub dolby_vision: Option<DolbyVisionConfig>,
}

impl Default for MkvTrack {
    fn default() -> Self {
        Self {
            track_type: 0,
            codec_id: [0u8; MAX_CODEC_ID_LEN],
            codec_id_len: 0,
            language: [0u8; MAX_LANG_LEN],
            language_len: 0,
            pixel_width: 0,
            pixel_height: 0,
            transfer_characteristics: None,
            colour_primaries: None,
            matrix_coefficients: None,
            dolby_vision: None,
        }
    }
}

impl MkvTrack {
    #[inline]
    pub fn codec_id_str(&self) -> &str {
        std::str::from_utf8(&self.codec_id[..self.codec_id_len]).unwrap_or("")
    }

    #[inline]
    pub fn language_str(&self) -> &str {
        std::str::from_utf8(&self.language[..self.language_len]).unwrap_or("")
    }
}

/// Zero-alloc metadata summary extracted from an EBML/Matroska buffer.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MkvMetadata {
    pub doc_type: [u8; MAX_DOCTYPE_LEN],
    pub doc_type_len: usize,
    /// Nanoseconds per timestamp tick (RFC 9559 default: `1_000_000`).
    pub timestamp_scale_ns: u64,
    /// Raw Matroska `Duration` field in `timestamp_scale_ns` ticks.
    pub duration_ticks: Option<f64>,
    /// Computed duration in milliseconds.
    pub duration_ms: Option<u64>,
    /// Relative offset of `Cues` within the Segment body (from `SeekHead` or direct scan).
    pub cues_offset: Option<u64>,
    /// Absolute file offset where the Segment payload begins (right after Segment ID + size VINT).
    pub segment_data_offset: Option<u64>,
    pub tracks: [MkvTrack; MAX_MKV_TRACKS],
    pub tracks_len: usize,
}

impl Default for MkvMetadata {
    fn default() -> Self {
        Self {
            doc_type: [0u8; MAX_DOCTYPE_LEN],
            doc_type_len: 0,
            timestamp_scale_ns: 1_000_000,
            duration_ticks: None,
            duration_ms: None,
            cues_offset: None,
            segment_data_offset: None,
            tracks: [MkvTrack::default(); MAX_MKV_TRACKS],
            tracks_len: 0,
        }
    }
}

impl MkvMetadata {
    #[inline]
    pub fn doc_type_str(&self) -> &str {
        std::str::from_utf8(&self.doc_type[..self.doc_type_len]).unwrap_or("")
    }

    #[inline]
    pub fn tracks(&self) -> &[MkvTrack] {
        &self.tracks[..self.tracks_len]
    }

    #[inline]
    pub fn has_hdr10(&self) -> bool {
        self.tracks()
            .iter()
            .any(|t| t.transfer_characteristics == Some(TRANSFER_PQ_HDR10))
    }

    #[inline]
    pub fn has_hlg(&self) -> bool {
        self.tracks()
            .iter()
            .any(|t| t.transfer_characteristics == Some(TRANSFER_HLG))
    }

    #[inline]
    pub fn dolby_vision(&self) -> Option<DolbyVisionConfig> {
        self.tracks().iter().find_map(|t| t.dolby_vision)
    }

    fn copy_doc_type(&mut self, bytes: &[u8]) {
        let len = bytes.len().min(MAX_DOCTYPE_LEN);
        self.doc_type[..len].copy_from_slice(&bytes[..len]);
        self.doc_type_len = len;
    }

    fn push_track(&mut self, track: MkvTrack) {
        if self.tracks_len < MAX_MKV_TRACKS {
            self.tracks[self.tracks_len] = track;
            self.tracks_len += 1;
        }
    }
}

/// Read an EBML Variable-Size Integer (VINT).
///
/// Returns `(value, bytes_consumed)` or `(None, bytes_consumed)` when `strip_marker` is true
/// and the VINT represents an unknown size (all value bits set to 1).
fn read_vint(data: &[u8], pos: usize, strip_marker: bool) -> Option<(Option<u64>, usize)> {
    let &first = data.get(pos)?;
    if first == 0 {
        return None;
    }
    let width = first.leading_zeros() as usize + 1;
    if width > 8 || pos + width > data.len() {
        return None;
    }

    let first_val = if strip_marker {
        let mask = 0xFFu8 >> width;
        first & mask
    } else {
        first
    };

    let mut value = first_val as u64;
    for &byte in &data[pos + 1..pos + width] {
        value = (value << 8) | (byte as u64);
    }

    if strip_marker {
        let all_ones = (1u64 << (7 * width)) - 1;
        if value == all_ones {
            return Some((None, width));
        }
    }

    Some((Some(value), width))
}

fn read_uint(payload: &[u8]) -> u64 {
    let mut v = 0u64;
    for &b in payload.iter().take(8) {
        v = (v << 8) | (b as u64);
    }
    v
}

fn read_float(payload: &[u8]) -> Option<f64> {
    match payload.len() {
        4 => Some(f32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) as f64),
        8 => Some(f64::from_be_bytes([
            payload[0], payload[1], payload[2], payload[3], payload[4], payload[5], payload[6],
            payload[7],
        ])),
        _ => None,
    }
}

/// Read next EBML element header `(id, body_start, payload, next_pos)`.
fn next_element_with_offset<'a>(data: &'a [u8], pos: usize) -> Option<(u64, usize, &'a [u8], usize)> {
    if pos >= data.len() {
        return None;
    }
    let (Some(id), id_len) = read_vint(data, pos, false)? else {
        return None;
    };
    let (size_opt, size_len) = read_vint(data, pos + id_len, true)?;
    let body_start = pos + id_len + size_len;
    let body_end = match size_opt {
        Some(size) => body_start.saturating_add(size as usize).min(data.len()),
        None => data.len(),
    };
    Some((id, body_start, &data[body_start..body_end], body_end))
}

/// Read next EBML element header `(id, payload, next_pos)`.
#[inline]
fn next_element<'a>(data: &'a [u8], pos: usize) -> Option<(u64, &'a [u8], usize)> {
    let (id, _, payload, next_pos) = next_element_with_offset(data, pos)?;
    Some((id, payload, next_pos))
}

/// Parse an EBML/Matroska buffer without heap allocation.
pub fn parse_mkv(data: &[u8]) -> Result<MkvMetadata, MkvError> {
    let mut meta = MkvMetadata::default();
    let mut saw_ebml = false;
    let mut pos = 0usize;

    while let Some((id, body_start, payload, next_pos)) = next_element_with_offset(data, pos) {
        match id {
            ID_EBML => {
                saw_ebml = true;
                parse_ebml_header(payload, &mut meta);
            }
            ID_SEGMENT => {
                if meta.segment_data_offset.is_none() {
                    meta.segment_data_offset = Some(body_start as u64);
                }
                parse_segment(payload, &mut meta);
            }
            _ => {}
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }

    if !saw_ebml {
        return Err(MkvError::InvalidEbmlHeader);
    }

    if let Some(ticks) = meta.duration_ticks {
        let ms = (ticks * (meta.timestamp_scale_ns as f64)) / 1_000_000.0;
        if ms >= 0.0 {
            meta.duration_ms = Some(ms.round() as u64);
        }
    }

    Ok(meta)
}

fn parse_ebml_header(data: &[u8], meta: &mut MkvMetadata) {
    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(data, pos) {
        if id == ID_DOC_TYPE {
            meta.copy_doc_type(payload);
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
}

fn parse_segment(data: &[u8], meta: &mut MkvMetadata) {
    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(data, pos) {
        match id {
            ID_SEEK_HEAD => parse_seek_head(payload, meta),
            ID_INFO => parse_info(payload, meta),
            ID_TRACKS => parse_tracks(payload, meta),
            ID_CUES => {
                if meta.cues_offset.is_none() {
                    meta.cues_offset = Some(pos as u64);
                }
            }
            _ => {}
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
}

fn parse_seek_head(data: &[u8], meta: &mut MkvMetadata) {
    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(data, pos) {
        if id == ID_SEEK {
            let mut target_id = None;
            let mut target_pos = None;
            let mut sp = 0usize;
            while let Some((sid, spayload, snext)) = next_element(payload, sp) {
                match sid {
                    ID_SEEK_ID => target_id = Some(read_uint(spayload)),
                    ID_SEEK_POSITION => target_pos = Some(read_uint(spayload)),
                    _ => {}
                }
                if snext <= sp {
                    break;
                }
                sp = snext;
            }
            if target_id == Some(ID_CUES) {
                if let Some(off) = target_pos {
                    meta.cues_offset = Some(off);
                }
            }
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
}

fn parse_info(data: &[u8], meta: &mut MkvMetadata) {
    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(data, pos) {
        match id {
            ID_TIMESTAMP_SCALE => {
                let scale = read_uint(payload);
                if scale > 0 {
                    meta.timestamp_scale_ns = scale;
                }
            }
            ID_DURATION => {
                if let Some(d) = read_float(payload) {
                    meta.duration_ticks = Some(d);
                }
            }
            _ => {}
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
}

fn parse_tracks(data: &[u8], meta: &mut MkvMetadata) {
    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(data, pos) {
        if id == ID_TRACK_ENTRY {
            let track = parse_track_entry(payload);
            meta.push_track(track);
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
}

fn parse_track_entry(data: &[u8]) -> MkvTrack {
    let mut track = MkvTrack::default();
    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(data, pos) {
        match id {
            ID_TRACK_TYPE => {
                track.track_type = read_uint(payload) as u8;
            }
            ID_CODEC_ID => {
                let len = payload.len().min(MAX_CODEC_ID_LEN);
                track.codec_id[..len].copy_from_slice(&payload[..len]);
                track.codec_id_len = len;
            }
            ID_LANGUAGE | ID_LANGUAGE_BCP47 => {
                let len = payload.len().min(MAX_LANG_LEN);
                track.language[..len].copy_from_slice(&payload[..len]);
                track.language_len = len;
            }
            ID_VIDEO => parse_video(payload, &mut track),
            ID_BLOCK_ADDITION_MAPPING => parse_block_addition_mapping(payload, &mut track),
            _ => {}
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
    track
}

fn parse_video(data: &[u8], track: &mut MkvTrack) {
    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(data, pos) {
        match id {
            ID_PIXEL_WIDTH => track.pixel_width = read_uint(payload) as u32,
            ID_PIXEL_HEIGHT => track.pixel_height = read_uint(payload) as u32,
            ID_COLOUR => parse_colour(payload, track),
            _ => {}
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
}

fn parse_colour(data: &[u8], track: &mut MkvTrack) {
    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(data, pos) {
        match id {
            ID_COLOUR_TRANSFER => track.transfer_characteristics = Some(read_uint(payload) as u16),
            ID_COLOUR_PRIMARIES => track.colour_primaries = Some(read_uint(payload) as u16),
            ID_COLOUR_MATRIX => track.matrix_coefficients = Some(read_uint(payload) as u16),
            _ => {}
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }
}

fn parse_block_addition_mapping(data: &[u8], track: &mut MkvTrack) {
    let mut mapping_type = 0u64;
    let mut extra_data: Option<&[u8]> = None;

    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(data, pos) {
        match id {
            ID_BLOCK_ADD_ID_TYPE => mapping_type = read_uint(payload),
            ID_BLOCK_ADD_ID_EXTRA_DATA => extra_data = Some(payload),
            _ => {}
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }

    if matches!(mapping_type, BLOCK_ADD_TYPE_DVCC | BLOCK_ADD_TYPE_DVVC) {
        if let Some(bytes) = extra_data {
            if let Some(dv) = parse_dvc_config(bytes) {
                track.dolby_vision = Some(dv);
            }
        }
    }
}

/// Parse a Matroska `Cues` element (or the raw body inside `Cues`) into a [`SeekIndex`].
///
/// Converts each `CueTime * timestamp_scale_ns / 1_000_000` into `time_ms`,
/// and `segment_data_offset + CueClusterPosition` into an absolute file byte offset.
pub fn parse_mkv_cues(
    data: &[u8],
    timestamp_scale_ns: u64,
    segment_data_offset: u64,
    duration_ms: Option<u64>,
    max_keyframes: usize,
) -> Option<SeekIndex> {
    if data.is_empty() || timestamp_scale_ns == 0 || max_keyframes == 0 {
        return None;
    }

    let cues_body = match next_element(data, 0) {
        Some((ID_CUES, payload, _)) => payload,
        _ => data,
    };

    let mut entries = Vec::new();
    let mut pos = 0usize;
    while let Some((id, payload, next_pos)) = next_element(cues_body, pos) {
        if id == ID_CUE_POINT {
            let mut cue_time: Option<u64> = None;
            let mut cluster_pos: Option<u64> = None;
            let mut cp = 0usize;
            while let Some((cid, cpayload, cnext)) = next_element(payload, cp) {
                match cid {
                    ID_CUE_TIME => cue_time = Some(read_uint(cpayload)),
                    ID_CUE_TRACK_POSITIONS if cluster_pos.is_none() => {
                        let mut tp = 0usize;
                        while let Some((tid, tpayload, tnext)) = next_element(cpayload, tp) {
                            if tid == ID_CUE_CLUSTER_POSITION {
                                cluster_pos = Some(read_uint(tpayload));
                                break;
                            }
                            if tnext <= tp {
                                break;
                            }
                            tp = tnext;
                        }
                    }
                    _ => {}
                }
                if cnext <= cp {
                    break;
                }
                cp = cnext;
            }
            if let (Some(ct), Some(cpos)) = (cue_time, cluster_pos) {
                let time_ms = ((ct as u128).saturating_mul(timestamp_scale_ns as u128)
                    / 1_000_000u128)
                    .min(u32::MAX as u128) as u32;
                let offset = segment_data_offset.saturating_add(cpos);
                entries.push(KeyframeEntry { time_ms, offset });
            }
        }
        if next_pos <= pos {
            break;
        }
        pos = next_pos;
    }

    if entries.is_empty() {
        return None;
    }

    let dur = duration_ms.unwrap_or_else(|| {
        entries
            .iter()
            .map(|e| e.time_ms as u64)
            .max()
            .unwrap_or(0)
    });

    let mut idx = SeekIndex::new(CONTAINER_MKV, dur, entries);
    let cap = max_keyframes.min(MAX_SEEK_KEYFRAMES);
    downsample_entries(&mut idx.entries, cap);
    Some(idx)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_size_vint(size: usize) -> Vec<u8> {
        if size < 0x7F {
            vec![0x80 | (size as u8)]
        } else if size < 0x3FFF {
            let v = 0x4000u16 | (size as u16);
            v.to_be_bytes().to_vec()
        } else {
            let v = 0x2000_0000u32 | (size as u32);
            v.to_be_bytes().to_vec()
        }
    }

    fn ebml_elem(id_bytes: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(id_bytes.len() + 4 + payload.len());
        out.extend_from_slice(id_bytes);
        out.extend_from_slice(&encode_size_vint(payload.len()));
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn parses_ebml_header_duration_colour_dv_and_seekhead_cues() {
        let doc_type = ebml_elem(&[0x42, 0x82], b"matroska");
        let ebml_hdr = ebml_elem(&[0x1A, 0x45, 0xDF, 0xA3], &doc_type);

        // SeekHead -> Seek -> Cues at offset 0x1234
        let seek_id = ebml_elem(&[0x53, 0xAB], &[0x1C, 0x53, 0xBB, 0x6B]);
        let seek_pos = ebml_elem(&[0x53, 0xAC], &[0x12, 0x34]);
        let mut seek_payload = Vec::new();
        seek_payload.extend_from_slice(&seek_id);
        seek_payload.extend_from_slice(&seek_pos);
        let seek = ebml_elem(&[0x4D, 0xBB], &seek_payload);
        let seek_head = ebml_elem(&[0x11, 0x4D, 0x9B, 0x74], &seek);

        // Info: TimestampScale = 1_000_000 ns (1ms), Duration = 5400.5 (f64)
        let ts_scale = ebml_elem(&[0x2A, 0xD7, 0xB1], &1_000_000u32.to_be_bytes());
        let duration = ebml_elem(&[0x44, 0x89], &5400.5f64.to_be_bytes());
        let mut info_payload = Vec::new();
        info_payload.extend_from_slice(&ts_scale);
        info_payload.extend_from_slice(&duration);
        let info = ebml_elem(&[0x15, 0x49, 0xA9, 0x66], &info_payload);

        // Video track with HDR10 PQ transfer (16) and DV profile 8 BlockAdditionMapping
        let colour_transfer = ebml_elem(&[0x55, 0xBA], &[TRANSFER_PQ_HDR10 as u8]);
        let colour = ebml_elem(&[0x55, 0xB0], &colour_transfer);
        let width = ebml_elem(&[0xB0], &3840u16.to_be_bytes());
        let height = ebml_elem(&[0xBA], &2160u16.to_be_bytes());
        let mut video_payload = Vec::new();
        video_payload.extend_from_slice(&width);
        video_payload.extend_from_slice(&height);
        video_payload.extend_from_slice(&colour);
        let video = ebml_elem(&[0xE0], &video_payload);

        let mut dv_bytes = [0u8; 24];
        dv_bytes[0] = 1;
        dv_bytes[2] = 0x10; // profile 8
        dv_bytes[3] = 0x35; // level 6, rpu=1, el=0, bl=1
        let bam_type = ebml_elem(&[0x41, 0xE7], &BLOCK_ADD_TYPE_DVVC.to_be_bytes()[4..]);
        let bam_extra = ebml_elem(&[0x41, 0xED], &dv_bytes);
        let mut bam_payload = Vec::new();
        bam_payload.extend_from_slice(&bam_type);
        bam_payload.extend_from_slice(&bam_extra);
        let bam = ebml_elem(&[0x41, 0xE4], &bam_payload);

        let mut track_payload = Vec::new();
        track_payload.extend_from_slice(&ebml_elem(&[0x83], &[1])); // video
        track_payload.extend_from_slice(&ebml_elem(&[0x86], b"V_MPEGH/ISO/HEVC"));
        track_payload.extend_from_slice(&ebml_elem(&[0x22, 0xB5, 0x9C], b"eng"));
        track_payload.extend_from_slice(&video);
        track_payload.extend_from_slice(&bam);
        let track_entry = ebml_elem(&[0xAE], &track_payload);
        let tracks = ebml_elem(&[0x16, 0x54, 0xAE, 0x6B], &track_entry);

        let mut seg_payload = Vec::new();
        seg_payload.extend_from_slice(&seek_head);
        seg_payload.extend_from_slice(&info);
        seg_payload.extend_from_slice(&tracks);
        let segment = ebml_elem(&[0x18, 0x53, 0x80, 0x67], &seg_payload);

        let mut file = Vec::new();
        file.extend_from_slice(&ebml_hdr);
        file.extend_from_slice(&segment);

        let meta = parse_mkv(&file).unwrap();
        assert_eq!(meta.doc_type_str(), "matroska");
        assert_eq!(meta.timestamp_scale_ns, 1_000_000);
        assert_eq!(meta.duration_ms, Some(5401));
        assert_eq!(meta.cues_offset, Some(0x1234));
        // Segment data starts right after EBML header + Segment ID (4B) + size VINT.
        let seg_hdr_len = 4 + encode_size_vint(seg_payload.len()).len();
        assert_eq!(
            meta.segment_data_offset,
            Some((ebml_hdr.len() + seg_hdr_len) as u64)
        );
        assert!(meta.has_hdr10());
        assert!(!meta.has_hlg());
        assert_eq!(meta.tracks().len(), 1);
        let t = &meta.tracks()[0];
        assert_eq!(t.track_type, 1);
        assert_eq!(t.codec_id_str(), "V_MPEGH/ISO/HEVC");
        assert_eq!(t.language_str(), "eng");
        assert_eq!(t.pixel_width, 3840);
        assert_eq!(t.pixel_height, 2160);
        let dv = meta.dolby_vision().expect("DV config from BlockAdditionMapping");
        assert_eq!(dv.dv_profile, 8);
        assert_eq!(dv.dv_level, 6);
        assert!(dv.rpu_present);
        assert!(!dv.el_present);
        assert!(dv.bl_present);
    }

    #[test]
    fn rejects_non_ebml_input() {
        let err = parse_mkv(b"not an mkv file").unwrap_err();
        assert_eq!(err, MkvError::InvalidEbmlHeader);
    }

    fn build_cue_point(cue_time: u64, cluster_pos: u64) -> Vec<u8> {
        let ct = ebml_elem(&[0xB3], &cue_time.to_be_bytes());
        let cp = ebml_elem(&[0xF1], &cluster_pos.to_be_bytes());
        let ctp = ebml_elem(&[0xB7], &cp);
        let mut body = Vec::new();
        body.extend_from_slice(&ct);
        body.extend_from_slice(&ctp);
        ebml_elem(&[0xBB], &body)
    }

    #[test]
    fn parses_synthetic_mkv_cues_and_body() {
        let mut cues_body = Vec::new();
        cues_body.extend_from_slice(&build_cue_point(0, 0x1000));
        cues_body.extend_from_slice(&build_cue_point(2500, 0x20_0000));
        cues_body.extend_from_slice(&build_cue_point(5000, 0x45_0000));
        let cues = ebml_elem(&[0x1C, 0x53, 0xBB, 0x6B], &cues_body);

        // Wrapped Cues element with 2ms timestamp scale.
        let idx = parse_mkv_cues(&cues, 2_000_000, 48, Some(10_000), 4096)
            .expect("valid MKV Cues");
        assert_eq!(idx.container, CONTAINER_MKV);
        assert_eq!(idx.duration_ms, 10_000);
        assert_eq!(idx.entries.len(), 3);
        assert_eq!(idx.entries[0], KeyframeEntry { time_ms: 0, offset: 48 + 0x1000 });
        assert_eq!(idx.entries[1], KeyframeEntry { time_ms: 5000, offset: 48 + 0x20_0000 });
        assert_eq!(idx.entries[2], KeyframeEntry { time_ms: 10_000, offset: 48 + 0x45_0000 });

        // Starting directly inside Cues body also works.
        let idx_body = parse_mkv_cues(&cues_body, 1_000_000, 100, None, 2)
            .expect("valid MKV Cues body");
        assert_eq!(idx_body.entries.len(), 2);
        assert_eq!(idx_body.duration_ms, 5000);
        assert_eq!(idx_body.entries[0], KeyframeEntry { time_ms: 0, offset: 100 + 0x1000 });
        assert_eq!(idx_body.entries[1], KeyframeEntry { time_ms: 5000, offset: 100 + 0x45_0000 });

        // Roundtrip seek query.
        assert_eq!(idx.time_to_byte(6000), Some(48 + 0x20_0000));
    }
}

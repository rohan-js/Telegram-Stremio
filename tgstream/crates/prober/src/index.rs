//! Compact binary keyframe seek index (`TGSEEK01`) for instant seeking.
//!
//! Format (little-endian):
//! - 8B magic: `b"TGSEEK01"`
//! - 4B version: `1u32`
//! - 1B container: `1` = MKV, `2` = MP4
//! - 3B reserved: `0u8`
//! - 8B duration_ms: `u64`
//! - 4B count: `u32` (`<= MAX_SEEK_KEYFRAMES`)
//! - `count * (4B time_ms + 8B offset)`
//! - 4B CRC-32 (IEEE 802.3) trailer over all preceding bytes

/// Binary magic header for serialized `SeekIndex` payloads.
pub const SEEK_INDEX_MAGIC: &[u8; 8] = b"TGSEEK01";
/// Current binary format version.
pub const SEEK_INDEX_VERSION: u32 = 1;
/// Maximum number of keyframes retained in a `SeekIndex`.
pub const MAX_SEEK_KEYFRAMES: usize = 4096;

/// Container identifier for Matroska / WebM.
pub const CONTAINER_MKV: u8 = 1;
/// Container identifier for ISOBMFF / MP4.
pub const CONTAINER_MP4: u8 = 2;

const HEADER_LEN: usize = 8 + 4 + 1 + 3 + 8 + 4; // 28 bytes
const ENTRY_LEN: usize = 4 + 8; // 12 bytes
const TRAILER_LEN: usize = 4; // CRC-32

/// Single keyframe timestamp-to-byte-offset mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyframeEntry {
    pub time_ms: u32,
    pub offset: u64,
}

/// Compact keyframe seek index for a single media file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeekIndex {
    /// Container type (`1` = MKV, `2` = MP4).
    pub container: u8,
    /// Total media duration in milliseconds.
    pub duration_ms: u64,
    /// Keyframe entries sorted by `time_ms`.
    pub entries: Vec<KeyframeEntry>,
}

impl SeekIndex {
    /// Construct a normalized `SeekIndex`:
    /// - sorts by `time_ms` (tie-breaking by earliest `offset`),
    /// - deduplicates entries with identical `time_ms` (keeping earliest `offset`),
    /// - downsamples evenly to at most `MAX_SEEK_KEYFRAMES`, preserving first and last.
    pub fn new(container: u8, duration_ms: u64, mut entries: Vec<KeyframeEntry>) -> Self {
        entries.sort_unstable_by_key(|e| (e.time_ms, e.offset));
        entries.dedup_by_key(|e| e.time_ms);
        downsample_entries(&mut entries, MAX_SEEK_KEYFRAMES);
        Self {
            container,
            duration_ms,
            entries,
        }
    }

    /// Map a target timestamp (`time_ms`) to the byte offset of the largest
    /// keyframe with `entry.time_ms <= time_ms`, or the first entry if before it.
    pub fn time_to_byte(&self, time_ms: u32) -> Option<u64> {
        if self.entries.is_empty() {
            return None;
        }
        let idx = self.entries.partition_point(|e| e.time_ms <= time_ms);
        if idx == 0 {
            Some(self.entries[0].offset)
        } else {
            Some(self.entries[idx - 1].offset)
        }
    }

    /// Map a byte offset to the timestamp (`time_ms`) of the largest keyframe
    /// with `entry.offset <= offset`.
    pub fn byte_to_time(&self, offset: u64) -> Option<u32> {
        if self.entries.is_empty() {
            return None;
        }
        let idx = self.entries.partition_point(|e| e.offset <= offset);
        if idx == 0 {
            None
        } else {
            Some(self.entries[idx - 1].time_ms)
        }
    }

    /// Compute the target byte offset after seeking by `delta_ms` relative to `current_offset`.
    ///
    /// Maps `current_offset -> time_ms`, adds `delta_ms` clamped to `[0, duration_ms]`,
    /// and maps back via [`Self::time_to_byte`].
    pub fn seek_delta_byte(&self, current_offset: u64, delta_ms: i64) -> Option<u64> {
        let cur_ms = self.byte_to_time(current_offset)? as i128;
        let max_ms = self.duration_ms.min(u32::MAX as u64) as i128;
        let target_ms = cur_ms.saturating_add(delta_ms as i128).clamp(0, max_ms) as u32;
        self.time_to_byte(target_ms)
    }

    /// Compute average bitrate in bits per second (`file_size * 8000 / duration_ms`).
    pub fn bitrate_bps(&self, file_size: u64) -> Option<u64> {
        if self.duration_ms == 0 {
            return None;
        }
        let bps = (file_size as u128).saturating_mul(8000) / (self.duration_ms as u128);
        u64::try_from(bps).ok()
    }

    /// Encode this `SeekIndex` into the compact little-endian `TGSEEK01` binary format
    /// with a trailing CRC-32 checksum.
    pub fn encode(&self) -> Vec<u8> {
        let count = self.entries.len().min(MAX_SEEK_KEYFRAMES);
        let total_len = HEADER_LEN + count * ENTRY_LEN + TRAILER_LEN;
        let mut buf = Vec::with_capacity(total_len);

        buf.extend_from_slice(SEEK_INDEX_MAGIC);
        buf.extend_from_slice(&SEEK_INDEX_VERSION.to_le_bytes());
        buf.push(self.container);
        buf.extend_from_slice(&[0u8; 3]); // reserved
        buf.extend_from_slice(&self.duration_ms.to_le_bytes());
        buf.extend_from_slice(&(count as u32).to_le_bytes());

        for entry in self.entries.iter().take(count) {
            buf.extend_from_slice(&entry.time_ms.to_le_bytes());
            buf.extend_from_slice(&entry.offset.to_le_bytes());
        }

        let crc = crc32_ieee(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Decode a `TGSEEK01` binary payload, validating magic, version, count bounds,
    /// exact byte length, and CRC-32 trailer.
    pub fn decode(data: &[u8]) -> Option<Self> {
        if data.len() < HEADER_LEN + TRAILER_LEN {
            return None;
        }
        if &data[0..8] != SEEK_INDEX_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes([data[8], data[9], data[10], data[11]]);
        if version != SEEK_INDEX_VERSION {
            return None;
        }
        let container = data[12];
        let duration_ms = u64::from_le_bytes([
            data[16], data[17], data[18], data[19], data[20], data[21], data[22], data[23],
        ]);
        let count = u32::from_le_bytes([data[24], data[25], data[26], data[27]]) as usize;
        if count > MAX_SEEK_KEYFRAMES {
            return None;
        }

        let payload_len = count.checked_mul(ENTRY_LEN)?;
        let body_end = HEADER_LEN.checked_add(payload_len)?;
        let expected_len = body_end.checked_add(TRAILER_LEN)?;
        if data.len() != expected_len {
            return None;
        }

        let expected_crc = u32::from_le_bytes([
            data[body_end],
            data[body_end + 1],
            data[body_end + 2],
            data[body_end + 3],
        ]);
        if crc32_ieee(&data[..body_end]) != expected_crc {
            return None;
        }

        let mut entries = Vec::with_capacity(count);
        let mut off = HEADER_LEN;
        for _ in 0..count {
            let time_ms = u32::from_le_bytes([data[off], data[off + 1], data[off + 2], data[off + 3]]);
            let offset = u64::from_le_bytes([
                data[off + 4],
                data[off + 5],
                data[off + 6],
                data[off + 7],
                data[off + 8],
                data[off + 9],
                data[off + 10],
                data[off + 11],
            ]);
            entries.push(KeyframeEntry { time_ms, offset });
            off += ENTRY_LEN;
        }

        Some(Self {
            container,
            duration_ms,
            entries,
        })
    }
}

/// Evenly downsample `entries` in place to at most `max_keyframes`, preserving
/// the first and last entry when `max_keyframes >= 2`.
pub(crate) fn downsample_entries(entries: &mut Vec<KeyframeEntry>, max_keyframes: usize) {
    if max_keyframes == 0 {
        entries.clear();
        return;
    }
    if entries.len() <= max_keyframes {
        return;
    }
    if max_keyframes == 1 {
        entries.truncate(1);
        return;
    }
    let last_src = entries.len() - 1;
    let last_dst = max_keyframes - 1;
    let mut out = Vec::with_capacity(max_keyframes);
    for i in 0..max_keyframes {
        let idx = ((i as u128) * (last_src as u128) / (last_dst as u128)) as usize;
        out.push(entries[idx]);
    }
    *entries = out;
}

/// Compute IEEE 802.3 CRC-32 without external dependencies or lookup-table bloat.
fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_roundtrip() {
        let entries = vec![
            KeyframeEntry { time_ms: 0, offset: 4096 },
            KeyframeEntry { time_ms: 2000, offset: 1_048_576 },
            KeyframeEntry { time_ms: 5000, offset: 2_621_440 },
            KeyframeEntry { time_ms: 10_000, offset: 5_242_880 },
        ];
        let idx = SeekIndex::new(CONTAINER_MKV, 12_000, entries);
        let encoded = idx.encode();
        assert_eq!(&encoded[0..8], SEEK_INDEX_MAGIC);
        assert_eq!(encoded.len(), HEADER_LEN + 4 * ENTRY_LEN + TRAILER_LEN);

        let decoded = SeekIndex::decode(&encoded).expect("valid encoded SeekIndex");
        assert_eq!(decoded, idx);
    }

    #[test]
    fn decode_rejects_corruption_and_bad_headers() {
        let idx = SeekIndex::new(
            CONTAINER_MP4,
            10_000,
            vec![
                KeyframeEntry { time_ms: 0, offset: 100 },
                KeyframeEntry { time_ms: 5000, offset: 5000 },
            ],
        );
        let encoded = idx.encode();

        // Flip a byte in payload.
        let mut bad_payload = encoded.clone();
        bad_payload[HEADER_LEN + 1] ^= 0x01;
        assert!(SeekIndex::decode(&bad_payload).is_none());

        // Flip a byte in CRC trailer.
        let mut bad_crc = encoded.clone();
        let last = bad_crc.len() - 1;
        bad_crc[last] ^= 0x80;
        assert!(SeekIndex::decode(&bad_crc).is_none());

        // Wrong magic.
        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert!(SeekIndex::decode(&bad_magic).is_none());

        // Wrong version.
        let mut bad_ver = encoded.clone();
        bad_ver[8] = 2;
        assert!(SeekIndex::decode(&bad_ver).is_none());

        // Truncated.
        assert!(SeekIndex::decode(&encoded[..encoded.len() - 1]).is_none());

        // Trailing garbage.
        let mut extra = encoded;
        extra.push(0);
        assert!(SeekIndex::decode(&extra).is_none());
    }

    #[test]
    fn new_sorts_dedups_and_downsamples_preserving_endpoints() {
        let mut raw = Vec::with_capacity(6000);
        // Add duplicates with a later offset that must be discarded.
        raw.push(KeyframeEntry { time_ms: 100, offset: 9999 });
        raw.push(KeyframeEntry { time_ms: 100, offset: 1000 });
        for i in 0..5998u32 {
            raw.push(KeyframeEntry {
                time_ms: i * 100,
                offset: (i as u64) * 10_000,
            });
        }
        let expected_last_time = (5997u32) * 100;
        let expected_last_offset = 5997u64 * 10_000;

        let idx = SeekIndex::new(CONTAINER_MKV, expected_last_time as u64, raw);
        assert_eq!(idx.entries.len(), MAX_SEEK_KEYFRAMES);
        assert_eq!(idx.entries[0], KeyframeEntry { time_ms: 0, offset: 0 });
        assert_eq!(
            *idx.entries.last().unwrap(),
            KeyframeEntry {
                time_ms: expected_last_time,
                offset: expected_last_offset,
            }
        );
        // Ensure strictly ascending time_ms.
        for pair in idx.entries.windows(2) {
            assert!(pair[0].time_ms < pair[1].time_ms);
        }

        // Verify duplicate kept earliest offset.
        let dedup = SeekIndex::new(
            CONTAINER_MKV,
            1000,
            vec![
                KeyframeEntry { time_ms: 100, offset: 9999 },
                KeyframeEntry { time_ms: 100, offset: 1000 },
            ],
        );
        assert_eq!(dedup.entries.len(), 1);
        assert_eq!(dedup.entries[0].offset, 1000);
    }

    #[test]
    fn time_byte_lookup_seek_delta_and_bitrate() {
        let idx = SeekIndex::new(
            CONTAINER_MP4,
            30_000,
            vec![
                KeyframeEntry { time_ms: 2000, offset: 10_000 },
                KeyframeEntry { time_ms: 10_000, offset: 50_000 },
                KeyframeEntry { time_ms: 20_000, offset: 100_000 },
                KeyframeEntry { time_ms: 30_000, offset: 150_000 },
            ],
        );

        // Before first keyframe returns first entry offset.
        assert_eq!(idx.time_to_byte(0), Some(10_000));
        assert_eq!(idx.time_to_byte(1999), Some(10_000));
        // Exact and between keyframes.
        assert_eq!(idx.time_to_byte(2000), Some(10_000));
        assert_eq!(idx.time_to_byte(15_000), Some(50_000));
        assert_eq!(idx.time_to_byte(30_000), Some(150_000));
        assert_eq!(idx.time_to_byte(99_999), Some(150_000));

        // byte_to_time
        assert_eq!(idx.byte_to_time(5_000), None);
        assert_eq!(idx.byte_to_time(10_000), Some(2000));
        assert_eq!(idx.byte_to_time(75_000), Some(10_000));
        assert_eq!(idx.byte_to_time(200_000), Some(30_000));

        // seek_delta_byte forward, backward, clamped
        assert_eq!(idx.seek_delta_byte(50_000, 10_000), Some(100_000));
        assert_eq!(idx.seek_delta_byte(100_000, -10_000), Some(50_000));
        assert_eq!(idx.seek_delta_byte(50_000, -60_000), Some(10_000));
        assert_eq!(idx.seek_delta_byte(50_000, 60_000), Some(150_000));
        assert_eq!(idx.seek_delta_byte(100, 5_000), None);

        // bitrate_bps: 3_750_000 bytes * 8000 / 30_000 ms = 1_000_000 bps
        assert_eq!(idx.bitrate_bps(3_750_000), Some(1_000_000));
        assert_eq!(SeekIndex::new(CONTAINER_MP4, 0, vec![]).bitrate_bps(1000), None);
    }

    #[test]
    fn crc32_ieee_known_vector() {
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
    }
}

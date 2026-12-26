//! Pure-Rust BitTorrent magnet URI parser.
//!
//! Supports `urn:btih:` info-hashes in both 40-character hexadecimal and
//! 32-character RFC 4648 base32 encodings, percent-decoded display names (`dn`),
//! tracker URLs (`tr`) filtered against [`PeerFilter`], and select-only file
//! indices (`so`).

#![allow(dead_code)]

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use thiserror::Error;

use crate::peer_filter::PeerFilter;

/// Maximum number of indices expanded from a single `so=start-end` range.
const MAX_SO_RANGE_SPAN: u32 = 1024;

/// Errors returned by [`parse_magnet`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MagnetError {
    #[error("magnet URI must start with 'magnet:?'")]
    InvalidScheme,
    #[error("magnet URI is missing a valid btih infohash (xt=urn:btih:...)")]
    MissingInfoHash,
    #[error("invalid btih infohash: {0}")]
    InvalidInfoHash(String),
    #[error("invalid percent-encoding in magnet URI")]
    InvalidPercentEncoding,
    #[error("invalid select-only (so=) file index: {0}")]
    InvalidSelectOnly(String),
}

/// Parsed fields from a BitTorrent magnet URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MagnetInfo {
    /// Normalized 20-byte SHA-1 BitTorrent info-hash.
    pub info_hash: [u8; 20],
    /// Optional percent-decoded display name (`dn=`).
    pub display_name: Option<String>,
    /// Validated tracker URLs (`tr=`).
    pub trackers: Vec<String>,
    /// Selected file indices (`so=`).
    pub select_only: Vec<u32>,
}

impl MagnetInfo {
    /// Returns the 20-byte info-hash formatted as lowercase 40-character hex.
    pub fn info_hash_hex(&self) -> String {
        let mut out = String::with_capacity(40);
        for b in self.info_hash {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
        out
    }
}

/// Parses a `magnet:?...` URI into a [`MagnetInfo`].
pub fn parse_magnet(uri: &str) -> Result<MagnetInfo, MagnetError> {
    let trimmed = uri.trim();
    if !trimmed
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("magnet:?"))
    {
        return Err(MagnetError::InvalidScheme);
    }
    let query = &trimmed[8..];

    let mut info_hash: Option<[u8; 20]> = None;
    let mut display_name: Option<String> = None;
    let mut trackers: Vec<String> = Vec::new();
    let mut select_only: Vec<u32> = Vec::new();

    for part in query.split('&') {
        if part.is_empty() {
            continue;
        }
        let Some((raw_key, raw_val)) = part.split_once('=') else {
            continue;
        };
        let key = raw_key.to_ascii_lowercase();
        match key.as_str() {
            "xt" => {
                let decoded = percent_decode(raw_val)?;
                if decoded
                    .get(..9)
                    .is_some_and(|p| p.eq_ignore_ascii_case("urn:btih:"))
                {
                    let hash_str = decoded[9..].trim();
                    let parsed = decode_btih(hash_str)?;
                    if info_hash.is_none() {
                        info_hash = Some(parsed);
                    }
                }
            }
            "dn" => {
                let decoded = percent_decode(raw_val)?;
                if !decoded.is_empty() && display_name.is_none() {
                    display_name = Some(decoded);
                }
            }
            "tr" => {
                let decoded = percent_decode(raw_val)?;
                let tr = decoded.trim();
                if !tr.is_empty()
                    && is_tracker_url_allowed(tr)
                    && !trackers.iter().any(|existing| existing == tr)
                {
                    trackers.push(tr.to_owned());
                }
            }
            "so" => {
                let decoded = percent_decode(raw_val)?;
                parse_select_only(&decoded, &mut select_only)?;
            }
            _ => {}
        }
    }

    let info_hash = info_hash.ok_or(MagnetError::MissingInfoHash)?;
    Ok(MagnetInfo {
        info_hash,
        display_name,
        trackers,
        select_only,
    })
}

fn decode_btih(raw: &str) -> Result<[u8; 20], MagnetError> {
    match raw.len() {
        40 => decode_hex_20(raw),
        32 => decode_base32_20(raw),
        _ => Err(MagnetError::InvalidInfoHash(raw.to_owned())),
    }
}

fn decode_hex_20(s: &str) -> Result<[u8; 20], MagnetError> {
    let bytes = s.as_bytes();
    let mut out = [0u8; 20];
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = hex_val(bytes[i * 2]).ok_or_else(|| MagnetError::InvalidInfoHash(s.to_owned()))?;
        let lo =
            hex_val(bytes[i * 2 + 1]).ok_or_else(|| MagnetError::InvalidInfoHash(s.to_owned()))?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn decode_base32_20(s: &str) -> Result<[u8; 20], MagnetError> {
    let mut out = [0u8; 20];
    let mut buffer: u32 = 0;
    let mut bits_left: u32 = 0;
    let mut out_idx = 0usize;

    for b in s.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a',
            b'2'..=b'7' => b - b'2' + 26,
            _ => return Err(MagnetError::InvalidInfoHash(s.to_owned())),
        };
        buffer = (buffer << 5) | u32::from(val);
        bits_left += 5;
        if bits_left >= 8 {
            bits_left -= 8;
            out[out_idx] = ((buffer >> bits_left) & 0xff) as u8;
            out_idx += 1;
        }
    }

    if out_idx != 20 || bits_left != 0 {
        return Err(MagnetError::InvalidInfoHash(s.to_owned()));
    }
    Ok(out)
}

fn percent_decode(input: &str) -> Result<String, MagnetError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(MagnetError::InvalidPercentEncoding);
                }
                let hi = hex_val(bytes[i + 1]).ok_or(MagnetError::InvalidPercentEncoding)?;
                let lo = hex_val(bytes[i + 2]).ok_or(MagnetError::InvalidPercentEncoding)?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| MagnetError::InvalidPercentEncoding)
}

fn parse_select_only(raw: &str, out: &mut Vec<u32>) -> Result<(), MagnetError> {
    for token in raw.split(',') {
        let tok = token.trim();
        if tok.is_empty() {
            continue;
        }
        if let Some((start_s, end_s)) = tok.split_once('-') {
            let start = start_s
                .trim()
                .parse::<u32>()
                .map_err(|_| MagnetError::InvalidSelectOnly(tok.to_owned()))?;
            let end = end_s
                .trim()
                .parse::<u32>()
                .map_err(|_| MagnetError::InvalidSelectOnly(tok.to_owned()))?;
            if end < start || end.saturating_sub(start) > MAX_SO_RANGE_SPAN {
                return Err(MagnetError::InvalidSelectOnly(tok.to_owned()));
            }
            for idx in start..=end {
                if !out.contains(&idx) {
                    out.push(idx);
                }
            }
        } else {
            let idx = tok
                .parse::<u32>()
                .map_err(|_| MagnetError::InvalidSelectOnly(tok.to_owned()))?;
            if !out.contains(&idx) {
                out.push(idx);
            }
        }
    }
    Ok(())
}

/// Validates a tracker URL without performing blocking DNS lookups.
///
/// Permits `http`, `https`, `udp`, `ws`, and `wss` schemes. Literal IPv4/IPv6
/// hosts are validated directly against [`PeerFilter::is_allowed`], and obvious
/// loopback hostnames (`localhost`, `*.localhost`, `*.local`) are rejected.
fn is_tracker_url_allowed(raw: &str) -> bool {
    if raw.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return false;
    }
    let Some((scheme, rest)) = raw.split_once("://") else {
        return false;
    };
    let default_port: u16 = match scheme.to_ascii_lowercase().as_str() {
        "http" | "ws" => 80,
        "https" | "wss" => 443,
        "udp" => 6969,
        _ => return false,
    };

    let authority_end = rest
        .find(['/', '?', '#'])
        .unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if authority.is_empty() {
        return false;
    }

    // Strip optional userinfo (`user:pass@host`).
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, hp)| hp);
    if host_port.is_empty() {
        return false;
    }

    if let Some(after_bracket) = host_port.strip_prefix('[') {
        let Some((v6_str, tail)) = after_bracket.split_once(']') else {
            return false;
        };
        let Ok(v6) = v6_str.parse::<Ipv6Addr>() else {
            return false;
        };
        let port = if tail.is_empty() {
            default_port
        } else if let Some(port_str) = tail.strip_prefix(':') {
            match port_str.parse::<u16>() {
                Ok(p) => p,
                Err(_) => return false,
            }
        } else {
            return false;
        };
        return PeerFilter::is_allowed(IpAddr::V6(v6), port).is_ok();
    }

    let (host, port) = if let Some((h, port_str)) = host_port.rsplit_once(':') {
        if h.contains(':') {
            return false;
        }
        let Ok(p) = port_str.parse::<u16>() else {
            return false;
        };
        (h, p)
    } else {
        (host_port, default_port)
    };

    if host.is_empty() || port == 0 {
        return false;
    }

    if let Ok(v4) = host.parse::<Ipv4Addr>() {
        return PeerFilter::is_allowed(IpAddr::V4(v4), port).is_ok();
    }

    let lower = host.to_ascii_lowercase();
    if lower == "localhost" || lower.ends_with(".localhost") || lower.ends_with(".local") {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_hex_magnet_with_metadata_and_trackers() {
        let uri = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567\
                   &dn=Big%20Buck+Bunny.mkv\
                   &tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce\
                   &tr=http%3A%2F%2F169.254.169.254%2Flatest%2Fmeta-data%2F\
                   &tr=http%3A%2F%2F127.0.0.1%3A8080%2Fannounce\
                   &tr=http%3A%2F%2F%5B%3A%3Affff%3A10.77.0.2%5D%3A9077%2Fannounce\
                   &tr=https%3A%2F%2F1.1.1.1%2Fannounce\
                   &so=0,2,4-6";

        let info = parse_magnet(uri).expect("valid hex magnet");
        assert_eq!(info.info_hash_hex(), "0123456789abcdef0123456789abcdef01234567");
        assert_eq!(info.display_name.as_deref(), Some("Big Buck Bunny.mkv"));
        assert_eq!(
            info.trackers,
            vec![
                "udp://tracker.opentrackr.org:1337/announce",
                "https://1.1.1.1/announce",
            ]
        );
        assert_eq!(info.select_only, vec![0, 2, 4, 5, 6]);
    }

    #[test]
    fn parses_base32_magnet_to_same_20_bytes() {
        // RFC 4648 base32 encoding of "0123456789abcdef0123456789abcdef01234567".
        // Binary bytes: 01 23 45 67 89 ab cd ef 01 23 45 67 89 ab cd ef 01 23 45 67
        // Base32: AERUKZ4JVPG66AJDIVTYTK6N54ASGRLH
        let uri = "magnet:?xt=urn:btih:AERUKZ4JVPG66AJDIVTYTK6N54ASGRLH&dn=Test";
        let info = parse_magnet(uri).expect("valid base32 magnet");
        assert_eq!(info.info_hash_hex(), "0123456789abcdef0123456789abcdef01234567");
        assert_eq!(info.display_name.as_deref(), Some("Test"));
    }

    #[test]
    fn rejects_invalid_magnets() {
        assert_eq!(
            parse_magnet("http://example.com/file.torrent"),
            Err(MagnetError::InvalidScheme)
        );
        assert_eq!(
            parse_magnet("magnet:?dn=NoHash"),
            Err(MagnetError::MissingInfoHash)
        );
        assert!(matches!(
            parse_magnet("magnet:?xt=urn:btih:deadbeef"),
            Err(MagnetError::InvalidInfoHash(_))
        ));
        assert!(matches!(
            parse_magnet("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&so=10-2"),
            Err(MagnetError::InvalidSelectOnly(_))
        ));
        assert_eq!(
            parse_magnet("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=bad%ZZ"),
            Err(MagnetError::InvalidPercentEncoding)
        );
    }

    #[test]
    fn tracker_filter_blocks_localhost_and_disallowed_schemes() {
        assert!(!is_tracker_url_allowed("http://localhost:8080/announce"));
        assert!(!is_tracker_url_allowed("http://sub.localhost/announce"));
        assert!(!is_tracker_url_allowed("file:///etc/passwd"));
        assert!(!is_tracker_url_allowed("http://10.77.0.2:9077/announce"));
        assert!(!is_tracker_url_allowed("http://1.1.1.1:0/announce"));
        assert!(is_tracker_url_allowed("udp://tracker.example.org:6969/announce"));
    }
}

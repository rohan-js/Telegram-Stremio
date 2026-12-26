//! Optional live BitTorrent download engine backed by `librqbit` (`9.1.0`).
//!
//! Enabled via the `live-torrent` Cargo feature. All magnet URIs are validated
//! and sanitized with [`crate::magnet::parse_magnet`] (which enforces `#756`
//! [`crate::peer_filter::PeerFilter`] checks on tracker URLs) before being
//! handed to `librqbit`.

#![allow(dead_code)]

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, anyhow};
use librqbit::api::TorrentIdOrHash;
use librqbit::{AddTorrent, ManagedTorrentHandle, Session};

use crate::magnet::{MagnetInfo, parse_magnet};

/// Point-in-time snapshot of a managed torrent's transfer progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentStatsSnapshot {
    /// Lowercase 40-character hex infohash.
    pub infohash_hex: String,
    /// Human-readable engine state name.
    pub state: String,
    /// Verified/downloaded bytes reported by `librqbit`.
    pub progress_bytes: u64,
    /// Uploaded bytes reported by `librqbit`.
    pub uploaded_bytes: u64,
    /// Total torrent byte length, if metadata has been resolved.
    pub total_bytes: u64,
    /// Whether all selected files have finished downloading.
    pub finished: bool,
}

/// Thin wrapper around [`librqbit::Session`] managing active torrent handles
/// keyed by lowercase 40-char hex infohash.
pub struct TorrentEngine {
    session: Arc<Session>,
    handles: RwLock<HashMap<String, ManagedTorrentHandle>>,
}

impl TorrentEngine {
    /// Initializes a new `librqbit` session rooted at `download_dir`.
    pub async fn new(download_dir: PathBuf) -> Result<Self> {
        let session = Session::new(download_dir)
            .await
            .context("failed to initialize librqbit session")?;
        Ok(Self {
            session,
            handles: RwLock::new(HashMap::new()),
        })
    }

    /// Validates `magnet_uri` with [`parse_magnet`], strips any trackers
    /// rejected by [`crate::peer_filter::PeerFilter`], adds the sanitized
    /// magnet to `librqbit`, stores the handle, and returns the infohash hex.
    pub async fn add_magnet(&self, magnet_uri: &str) -> Result<String> {
        let info = parse_magnet(magnet_uri)
            .context("magnet URI rejected by validator before librqbit")?;
        let infohash_hex = info.info_hash_hex();
        let sanitized_magnet = build_sanitized_magnet(&info);

        let response = self
            .session
            .add_torrent(AddTorrent::from_url(sanitized_magnet), None)
            .await
            .with_context(|| format!("librqbit failed to add magnet {infohash_hex}"))?;

        let handle = response.into_handle().ok_or_else(|| {
            anyhow!("librqbit did not return a managed handle for {infohash_hex}")
        })?;

        let mut guard = self
            .handles
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.insert(infohash_hex.clone(), handle);

        Ok(infohash_hex)
    }

    /// Returns a progress snapshot for `infohash_hex` if tracked.
    pub fn status(&self, infohash_hex: &str) -> Option<TorrentStatsSnapshot> {
        let key = infohash_hex.trim().to_ascii_lowercase();
        let handle = {
            let guard = self
                .handles
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.get(&key).cloned()
        }?;

        let stats = handle.stats();
        Some(TorrentStatsSnapshot {
            infohash_hex: key,
            state: format!("{:?}", stats.state),
            progress_bytes: stats.progress_bytes,
            uploaded_bytes: stats.uploaded_bytes,
            total_bytes: stats.total_bytes,
            finished: stats.finished,
        })
    }

    /// Removes `infohash_hex` from the engine map and deletes it from the
    /// `librqbit` session without deleting files on disk.
    pub async fn remove(&self, infohash_hex: &str) -> Result<()> {
        let key = infohash_hex.trim().to_ascii_lowercase();
        let handle = {
            let mut guard = self
                .handles
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.remove(&key)
        };

        if let Some(handle) = handle {
            self.session
                .delete(TorrentIdOrHash::Id(handle.id()), false)
                .await
                .with_context(|| format!("failed to delete torrent {key} from librqbit"))?;
        }
        Ok(())
    }
}

/// Rebuilds a magnet URI containing only the validated infohash, optional
/// display name, `PeerFilter`-approved trackers, and optional `so=` indices.
fn build_sanitized_magnet(info: &MagnetInfo) -> String {
    let mut uri = format!("magnet:?xt=urn:btih:{}", info.info_hash_hex());
    if let Some(dn) = &info.display_name {
        uri.push_str("&dn=");
        uri.push_str(&percent_encode_component(dn));
    }
    for tr in &info.trackers {
        uri.push_str("&tr=");
        uri.push_str(&percent_encode_component(tr));
    }
    if !info.select_only.is_empty() {
        uri.push_str("&so=");
        let joined: Vec<String> = info.select_only.iter().map(u32::to_string).collect();
        uri.push_str(&joined.join(","));
    }
    uri
}

/// RFC 3986 unreserved-safe percent encoder for magnet query components.
fn percent_encode_component(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitized_magnet_drops_blocked_trackers() {
        let raw = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567\
                   &dn=Sample+Video.mkv\
                   &tr=http%3A%2F%2F169.254.169.254%2Flatest%2Fmeta-data%2F\
                   &tr=http%3A%2F%2F10.77.0.2%3A9077%2Fannounce\
                   &tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce\
                   &so=1,3";
        let info = parse_magnet(raw).expect("valid magnet");
        let sanitized = build_sanitized_magnet(&info);

        assert!(sanitized.starts_with("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"));
        assert!(sanitized.contains("&dn=Sample%20Video.mkv"));
        assert!(sanitized.contains("tracker.opentrackr.org"));
        assert!(!sanitized.contains("169.254.169.254"));
        assert!(!sanitized.contains("10.77.0.2"));
        assert!(sanitized.ends_with("&so=1,3"));
    }
}

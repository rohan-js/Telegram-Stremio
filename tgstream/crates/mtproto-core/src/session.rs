//! MTProto session primitives: `FileLocation`, `AuthKey` (with self-contained
//! RFC 3174 SHA-1 for `auth_key_id`), `MtprotoBackendConfig`, and
//! `MtprotoClientPool` with single-flight `AlignedChunkKey` coalescing.

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use thiserror::Error;
use tokio::sync::{watch, RwLock};

use crate::crypto::{derive_aes_key_iv, verify_msg_key, AlignedChunkKey, CryptoError};
use crate::egress::LaneScorer;
use crate::pool::{
    parse_multi_tokens_env, AimdWindow, BotLaneConfig, CooldownTracker, EgressLane, PoolConfig,
};
use crate::tl::{InputDocumentFileLocation, TlError};
use crate::transport::{production_dc_addr, TransportError};

/// Telegram document location metadata required for `upload.getFile`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileLocation {
    pub dc_id: u8,
    pub doc_id: i64,
    pub access_hash: i64,
    pub file_reference: Vec<u8>,
    pub file_size: u64,
    pub mime_type: String,
}

impl FileLocation {
    pub fn new(
        dc_id: u8,
        doc_id: i64,
        access_hash: i64,
        file_reference: Vec<u8>,
        file_size: u64,
        mime_type: impl Into<String>,
    ) -> Result<Self, SessionError> {
        if production_dc_addr(dc_id).is_none() {
            return Err(SessionError::InvalidDc(dc_id));
        }
        Ok(Self {
            dc_id,
            doc_id,
            access_hash,
            file_reference,
            file_size,
            mime_type: mime_type.into(),
        })
    }

    /// Convert to a TL `inputDocumentFileLocation#bad07584`.
    pub fn to_input_document_location(&self) -> InputDocumentFileLocation {
        InputDocumentFileLocation {
            id: self.doc_id,
            access_hash: self.access_hash,
            file_reference: self.file_reference.clone(),
            thumb_size: String::new(),
        }
    }

    /// Return a copy targeting a migrated DC (e.g., after `FILE_MIGRATE_X`).
    pub fn with_dc(&self, dc_id: u8) -> Result<Self, SessionError> {
        if production_dc_addr(dc_id).is_none() {
            return Err(SessionError::InvalidDc(dc_id));
        }
        let mut next = self.clone();
        next.dc_id = dc_id;
        Ok(next)
    }

    /// Return a copy with a refreshed `file_reference` (e.g., after `FILE_REFERENCE_EXPIRED`).
    pub fn with_file_reference(&self, file_reference: Vec<u8>) -> Self {
        let mut next = self.clone();
        next.file_reference = file_reference;
        next
    }

    /// Normalize the MIME type string (lowercase, trimmed, fallback to `application/octet-stream`).
    pub fn normalize(&mut self) {
        let trimmed = self.mime_type.trim().to_ascii_lowercase();
        if trimmed.is_empty() {
            self.mime_type = "application/octet-stream".to_owned();
        } else {
            self.mime_type = trimmed;
        }
    }
}

/// MTProto 2.0 256-byte authorization key and its 8-byte `auth_key_id`
/// (lower 8 bytes of `SHA1(auth_key)`).
///
/// Key bytes are redacted in `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct AuthKey {
    key: [u8; 256],
    id: [u8; 8],
}

impl fmt::Debug for AuthKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthKey")
            .field("id_i64", &self.id_i64())
            .field("key", &"<redacted>")
            .finish()
    }
}

impl AuthKey {
    /// Construct from a 256-byte MTProto auth key, computing `auth_key_id = SHA1(key)[12..20]`.
    pub fn from_bytes(key: [u8; 256]) -> Self {
        let digest = sha1_digest(&key);
        let mut id = [0u8; 8];
        id.copy_from_slice(&digest[12..20]);
        Self { key, id }
    }

    /// Construct with an explicitly supplied 8-byte `auth_key_id`.
    pub fn from_bytes_with_id(key: [u8; 256], id: [u8; 8]) -> Self {
        Self { key, id }
    }

    #[inline]
    pub const fn key(&self) -> &[u8; 256] {
        &self.key
    }

    #[inline]
    pub const fn id(&self) -> &[u8; 8] {
        &self.id
    }

    #[inline]
    pub const fn id_i64(&self) -> i64 {
        i64::from_le_bytes(self.id)
    }

    /// Verify an incoming server message's `msg_key` in constant time.
    pub fn verify_server_msg_key(&self, plaintext: &[u8], expected_msg_key: &[u8; 16]) -> bool {
        verify_msg_key(&self.key, plaintext, expected_msg_key)
    }

    /// Derive the MTProto 2.0 AES-256 key and 32-byte IGE IV.
    pub fn derive_key_iv(&self, msg_key: &[u8; 16], from_server: bool) -> ([u8; 32], [u8; 32]) {
        derive_aes_key_iv(&self.key, msg_key, from_server)
    }
}

/// Pure-Rust, zero-unsafe RFC 3174 SHA-1 digest used solely for MTProto 2.0
/// `auth_key_id` derivation without adding an extra crate dependency.
pub fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xefcd_ab89;
    let mut h2: u32 = 0x98ba_dcfe;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xc3d2_e1f0;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0x00);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let mut a = h0;
        let mut b = h1;
        let mut c = h2;
        let mut d = h3;
        let mut e = h4;

        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5a82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ed9_eba1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1b_bcdcu32),
                _ => (b ^ c ^ d, 0xca62_c1d6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }

        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(&h0.to_be_bytes());
    out[4..8].copy_from_slice(&h1.to_be_bytes());
    out[8..12].copy_from_slice(&h2.to_be_bytes());
    out[12..16].copy_from_slice(&h3.to_be_bytes());
    out[16..20].copy_from_slice(&h4.to_be_bytes());
    out
}

/// Runtime backend configuration loaded from environment variables:
/// `MULTI_TOKEN1..5,7,8`, `API_ID`, `API_HASH`, and optional `TGSTREAM_RELAY_SOCKS`.
#[derive(Clone)]
pub struct MtprotoBackendConfig {
    pub api_id: Option<i32>,
    pub api_hash: Option<String>,
    pub relay_socks: Option<SocketAddr>,
    pub bots: Vec<BotLaneConfig>,
    pub pool: PoolConfig,
}

impl fmt::Debug for MtprotoBackendConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MtprotoBackendConfig")
            .field("api_id", &self.api_id)
            .field("api_hash", &self.api_hash.as_ref().map(|_| "<redacted>"))
            .field("relay_socks", &self.relay_socks)
            .field("bot_count", &self.bots.len())
            .field("pool", &self.pool)
            .finish()
    }
}

impl MtprotoBackendConfig {
    /// Load configuration using a caller-provided env lookup closure.
    pub fn load_from_env<F>(get_env: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let api_id = get_env("API_ID").and_then(|s| s.trim().parse::<i32>().ok());
        let api_hash = get_env("API_HASH")
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let relay_socks = get_env("TGSTREAM_RELAY_SOCKS")
            .and_then(|s| s.trim().parse::<SocketAddr>().ok());
        let bots = parse_multi_tokens_env(&get_env);
        Self {
            api_id,
            api_hash,
            relay_socks,
            bots,
            pool: PoolConfig::default(),
        }
    }

    /// Convenience loader reading from `std::env::var`.
    pub fn from_std_env() -> Self {
        Self::load_from_env(|k| std::env::var(k).ok())
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SessionError {
    #[error("no available bot lane for DC {dc_id}")]
    NoAvailableBot { dc_id: u8 },
    #[error("invalid Telegram production DC id {0} (expected 1..=5)")]
    InvalidDc(u8),
    #[error("crypto error: {0}")]
    Crypto(#[from] CryptoError),
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
    #[error("TL error: {0}")]
    Tl(#[from] TlError),
    #[error("chunk fetch failed: {0}")]
    FetchFailed(String),
    #[error("single-flight leader dropped before delivering result")]
    CoalescedLeaderDropped,
}

type FlightResult = Result<Vec<u8>, SessionError>;

struct InflightGuard<'a> {
    map: &'a DashMap<AlignedChunkKey, watch::Sender<Option<FlightResult>>>,
    key: AlignedChunkKey,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.map.remove(&self.key);
    }
}

enum FlightRole {
    Leader(watch::Sender<Option<FlightResult>>),
    Follower(watch::Receiver<Option<FlightResult>>),
}

/// Multi-bot MTProto client pool combining lane configs, cooldown tracking,
/// adaptive lane scoring, per-bot AIMD windows, and single-flight chunk coalescing.
pub struct MtprotoClientPool {
    bots: Vec<BotLaneConfig>,
    pool_config: PoolConfig,
    relay_socks: Option<SocketAddr>,
    cooldowns: Arc<CooldownTracker>,
    scorer: Arc<RwLock<LaneScorer>>,
    aimd_windows: DashMap<u8, AimdWindow>,
    inflight: DashMap<AlignedChunkKey, watch::Sender<Option<FlightResult>>>,
}

impl MtprotoClientPool {
    pub fn new(config: MtprotoBackendConfig) -> Self {
        let aimd_windows = DashMap::new();
        for bot in &config.bots {
            aimd_windows.insert(bot.slot, AimdWindow::new_standard());
        }
        Self {
            bots: config.bots,
            pool_config: config.pool,
            relay_socks: config.relay_socks,
            cooldowns: Arc::new(CooldownTracker::new()),
            scorer: Arc::new(RwLock::new(LaneScorer::default())),
            aimd_windows,
            inflight: DashMap::new(),
        }
    }

    #[inline]
    pub fn bot_count(&self) -> usize {
        self.bots.len()
    }

    #[inline]
    pub fn bots(&self) -> &[BotLaneConfig] {
        &self.bots
    }

    #[inline]
    pub fn relay_socks(&self) -> Option<SocketAddr> {
        self.relay_socks
    }

    #[inline]
    pub fn pool_config(&self) -> PoolConfig {
        self.pool_config
    }

    #[inline]
    pub fn cooldowns(&self) -> &Arc<CooldownTracker> {
        &self.cooldowns
    }

    #[inline]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    /// Return the current AIMD concurrency window for a bot slot.
    pub fn aimd_cwnd(&self, bot_slot: u8) -> Option<usize> {
        self.aimd_windows.get(&bot_slot).map(|w| w.cwnd())
    }

    /// Select the highest-scoring non-cooling bot lane for `dc_id`.
    pub async fn select_bot(&self, dc_id: u8, now: Instant) -> Option<BotLaneConfig> {
        let scorer = self.scorer.read().await;
        self.bots
            .iter()
            .filter(|b| !self.cooldowns.is_cooling_down(b.slot, dc_id, now))
            .max_by(|a, b| {
                let sa = scorer.score(a.lane, dc_id);
                let sb = scorer.score(b.lane, dc_id);
                sa.partial_cmp(&sb).unwrap_or(std::cmp::Ordering::Equal)
            })
            .cloned()
    }

    /// Record a successful chunk fetch for telemetry scoring and AIMD increase.
    pub async fn record_success(
        &self,
        bot_slot: u8,
        lane: EgressLane,
        dc_id: u8,
        latency_ms: f64,
        throughput_mbps: f64,
    ) {
        self.scorer
            .write()
            .await
            .record_sample(lane, dc_id, latency_ms, throughput_mbps, false);
        if let Some(mut win) = self.aimd_windows.get_mut(&bot_slot) {
            win.on_success();
        }
    }

    /// Record a `FLOOD_WAIT_X` response: apply cooldown, halve AIMD window, and penalize lane score.
    pub async fn record_flood_wait(
        &self,
        bot_slot: u8,
        lane: EgressLane,
        dc_id: u8,
        wait_secs: u32,
        now: Instant,
    ) {
        self.cooldowns
            .set_cooldown(bot_slot, dc_id, Duration::from_secs(wait_secs as u64), now);
        self.scorer
            .write()
            .await
            .record_sample(lane, dc_id, 0.0, 0.0, true);
        if let Some(mut win) = self.aimd_windows.get_mut(&bot_slot) {
            win.on_reset_or_flood();
        }
    }

    /// Execute `fetcher` with single-flight coalescing keyed by `AlignedChunkKey`.
    ///
    /// Concurrent callers requesting the exact same chunk block on a `watch`
    /// channel and receive a clone of the leader's result without issuing
    /// duplicate upstream MTProto requests.
    pub async fn fetch_chunk_singleflight<F, Fut>(
        &self,
        key: AlignedChunkKey,
        fetcher: F,
    ) -> FlightResult
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = FlightResult>,
    {
        let role = match self.inflight.entry(key) {
            Entry::Occupied(entry) => FlightRole::Follower(entry.get().subscribe()),
            Entry::Vacant(entry) => {
                let (tx, _rx) = watch::channel(None);
                entry.insert(tx.clone());
                FlightRole::Leader(tx)
            }
        };

        match role {
            FlightRole::Leader(tx) => {
                let guard = InflightGuard {
                    map: &self.inflight,
                    key,
                };
                let result = fetcher().await;
                // Remove from map before broadcasting so subsequent callers start fresh.
                drop(guard);
                let _ = tx.send(Some(result.clone()));
                result
            }
            FlightRole::Follower(mut rx) => loop {
                if let Some(res) = rx.borrow().clone() {
                    return res;
                }
                if rx.changed().await.is_err() {
                    return Err(SessionError::CoalescedLeaderDropped);
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn sha1_rfc3174_vector_and_auth_key_id() {
        let digest = sha1_digest(b"abc");
        let expected: [u8; 20] = [
            0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50,
            0xc2, 0x6c, 0x9c, 0xd0, 0xd8, 0x9d,
        ];
        assert_eq!(digest, expected);

        let key = [0x5au8; 256];
        let ak = AuthKey::from_bytes(key);
        let full = sha1_digest(&key);
        assert_eq!(ak.id(), &full[12..20]);
        assert!(format!("{ak:?}").contains("<redacted>"));
    }

    #[test]
    fn file_location_normalization_and_validation() {
        assert!(matches!(
            FileLocation::new(9, 1, 2, vec![], 100, "video/mp4"),
            Err(SessionError::InvalidDc(9))
        ));

        let mut loc = FileLocation::new(4, 123, 456, vec![1, 2, 3], 4096, "  VIDEO/MKV ").unwrap();
        loc.normalize();
        assert_eq!(loc.mime_type, "video/mkv");

        let input = loc.to_input_document_location();
        assert_eq!(input.id, 123);
        assert_eq!(input.access_hash, 456);
        assert_eq!(input.file_reference, vec![1, 2, 3]);

        let migrated = loc.with_dc(5).unwrap();
        assert_eq!(migrated.dc_id, 5);
        assert!(migrated.with_dc(0).is_err());

        let refreshed = loc.with_file_reference(vec![9, 8]);
        assert_eq!(refreshed.file_reference, vec![9, 8]);

        let mut empty_mime = FileLocation::new(1, 1, 1, vec![], 0, "  ").unwrap();
        empty_mime.normalize();
        assert_eq!(empty_mime.mime_type, "application/octet-stream");
    }

    fn sample_config() -> MtprotoBackendConfig {
        let mut env = HashMap::new();
        env.insert("API_ID".to_owned(), "12345".to_owned());
        env.insert("API_HASH".to_owned(), "secret_hash".to_owned());
        env.insert("TGSTREAM_RELAY_SOCKS".to_owned(), "10.77.0.2:1080".to_owned());
        for slot in [1u8, 2, 3, 4, 5, 6, 7, 8] {
            env.insert(format!("MULTI_TOKEN{slot}"), format!("tok_{slot}"));
        }
        MtprotoBackendConfig::load_from_env(|k| env.get(k).cloned())
    }

    #[tokio::test]
    async fn pool_lane_assignment_cooldown_and_scoring() {
        let cfg = sample_config();
        assert_eq!(cfg.api_id, Some(12345));
        assert_eq!(
            cfg.relay_socks,
            Some("10.77.0.2:1080".parse::<SocketAddr>().unwrap())
        );
        // Slot 6 is intentionally absent on live Box A.
        assert_eq!(cfg.bots.len(), 7);
        assert!(format!("{cfg:?}").contains("<redacted>"));

        let pool = MtprotoClientPool::new(cfg);
        let t0 = Instant::now();

        // Boost WARP lane score and confirm selection picks a WARP bot.
        pool.record_success(4, EgressLane::Warp, 4, 30.0, 40.0).await;
        let picked = pool.select_bot(4, t0).await.unwrap();
        assert_eq!(picked.lane, EgressLane::Warp);

        // Cool down both WARP bots (4 & 5); next selection must avoid them.
        pool.record_flood_wait(4, EgressLane::Warp, 4, 60, t0).await;
        pool.record_flood_wait(5, EgressLane::Warp, 4, 60, t0).await;
        let fallback = pool.select_bot(4, t0 + Duration::from_secs(1)).await.unwrap();
        assert_ne!(fallback.lane, EgressLane::Warp);
        assert_eq!(pool.aimd_cwnd(4), Some(2));
    }

    #[tokio::test]
    async fn singleflight_coalesces_concurrent_chunk_requests() {
        let pool = Arc::new(MtprotoClientPool::new(sample_config()));
        let key = AlignedChunkKey::from_offset_limit(-100, 42, 4, 0, 524_288).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let (gate_tx, gate_rx) = watch::channel(false);

        let entered = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let p = Arc::clone(&pool);
            let c = Arc::clone(&calls);
            let e = Arc::clone(&entered);
            let mut rx = gate_rx.clone();
            handles.push(tokio::spawn(async move {
                e.fetch_add(1, Ordering::SeqCst);
                p.fetch_chunk_singleflight(key, || async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    while !*rx.borrow() {
                        if rx.changed().await.is_err() {
                            break;
                        }
                    }
                    Ok(vec![0xab; 16])
                })
                .await
            }));
        }

        while entered.load(Ordering::SeqCst) < 8 {
            tokio::task::yield_now().await;
        }
        tokio::task::yield_now().await;
        let _ = gate_tx.send(true);

        for h in handles {
            assert_eq!(h.await.unwrap().unwrap(), vec![0xab; 16]);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(pool.inflight_count(), 0);
    }
}

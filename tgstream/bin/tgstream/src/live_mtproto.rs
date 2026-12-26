//! Optional live Telegram MTProto streaming backend powered by `grammers-client`.
//!
//! Enabled via the `live-mtproto` Cargo feature. Falls back to [`DiskCacheBackend`]
//! for cache hits so cached byte ranges still emit zero-copy Nginx `X-Accel-Redirect`.
//!
//! Security: NEVER log bot tokens, `API_HASH`, or other credentials.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use axum::body::Bytes;
use control_plane::{
    BackendError, BoxFuture, ByteRange, DiskCacheBackend, StreamBackend, StreamFileMeta, StreamRef,
};
use grammers_client::sender::SenderPool;
use grammers_client::session::storages::MemorySession;
use grammers_client::tl;
use grammers_client::Client;
use spill_cache::{ExtentBitset, BITSET_BLOCK_SIZE};
use tokio::sync::RwLock;

/// Alignment required by Telegram `upload.getFile`.
const MTPROTO_OFFSET_ALIGN: u64 = 4096;
/// Maximum chunk size per `upload.getFile` invocation (512 KiB).
const MTPROTO_MAX_CHUNK_BYTES: u64 = 512 * 1024;
/// Maximum concurrent `upload.getFile` calls per range fetch (8 × 512 KiB = 4 MiB).
const MTPROTO_PARALLEL_CHUNKS: usize = 8;
/// Cap on in-memory aligned 512 KiB chunk cache (8 × 512 KiB = 4 MiB max RSS impact).
const MAX_CACHED_CHUNKS: usize = 8;
/// Default persistent NVMe sparse cache budget in GiB.
const DEFAULT_CACHE_MAX_GB: u64 = 10;
/// Bytes per GiB.
const GIB_BYTES: u64 = 1024 * 1024 * 1024;
/// Default localhost-only Python file-reference broker endpoint.
const DEFAULT_FILE_REF_BROKER_URL: &str = "http://127.0.0.1:8000/internal/file-ref";
/// Request timeout for loopback broker calls.
const BROKER_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
/// `upload.getFile` chunks must not cross a 1 MiB boundary.
const MTPROTO_BOUNDARY_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone)]
struct CachedDocument {
    file_size: u64,
    mime_type: String,
    file_name: Option<String>,
    dc_id: Option<u8>,
    id: i64,
    access_hash: i64,
    file_reference: Vec<u8>,
}

impl CachedDocument {
    fn to_stream_meta(&self) -> StreamFileMeta {
        StreamFileMeta {
            file_size: self.file_size,
            mime_type: self.mime_type.clone(),
            file_name: self.file_name.clone(),
            dc_id: self.dc_id,
        }
    }
}

/// Bounded in-memory LRU cache for aligned 512 KiB MTProto chunks.
#[derive(Default)]
struct ChunkCache {
    map: HashMap<(i64, i64, u64), Bytes>,
    lru: VecDeque<(i64, i64, u64)>,
}

impl ChunkCache {
    fn touch_lru(&mut self, key: &(i64, i64, u64)) {
        if let Some(pos) = self.lru.iter().position(|k| k == key) {
            self.lru.remove(pos);
        }
        self.lru.push_back(*key);
    }

    fn get(&mut self, key: &(i64, i64, u64)) -> Option<Bytes> {
        let bytes = self.map.get(key)?.clone();
        self.touch_lru(key);
        Some(bytes)
    }

    fn insert(&mut self, key: (i64, i64, u64), value: Bytes) {
        if self.map.contains_key(&key) {
            self.map.insert(key, value);
            self.touch_lru(&key);
            return;
        }
        while self.map.len() >= MAX_CACHED_CHUNKS {
            if let Some(evict_key) = self.lru.pop_front() {
                self.map.remove(&evict_key);
            } else {
                break;
            }
        }
        self.map.insert(key, value);
        self.lru.push_back(key);
    }
}

fn cache_max_bytes_from_env() -> u64 {
    std::env::var("TGSTREAM_CACHE_MAX_GB")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_CACHE_MAX_GB)
        .saturating_mul(GIB_BYTES)
}

fn parse_canonical_key(key: &str) -> Option<(i64, i64)> {
    let (chat_str, msg_str) = key.split_once('_')?;
    if chat_str.is_empty() || msg_str.is_empty() || msg_str.contains('_') {
        return None;
    }
    let chat_id = chat_str.parse::<i64>().ok()?;
    let msg_id = msg_str.parse::<i64>().ok()?;
    Some((chat_id, msg_id))
}

#[cfg(unix)]
fn file_allocated_bytes(meta: &std::fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    meta.blocks().saturating_mul(512)
}

#[cfg(not(unix))]
fn file_allocated_bytes(meta: &std::fs::Metadata) -> u64 {
    meta.len()
}

/// Evict oldest-mtime `<chat_id>_<msg_id>` + `.tgspidx` pairs until allocated disk usage is
/// below `max_bytes`. Returns evicted `(chat_id, msg_id)` keys so in-memory bitset handles can
/// be dropped.
fn evict_cache_if_needed(
    cache_dir: &Path,
    max_bytes: u64,
    exclude: (i64, i64),
) -> Vec<(i64, i64)> {
    let Ok(entries) = std::fs::read_dir(cache_dir) else {
        return Vec::new();
    };

    let mut total_bytes: u64 = 0;
    let mut candidates: Vec<((i64, i64), PathBuf, PathBuf, u64, SystemTime)> = Vec::new();

    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_file() {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let alloc = file_allocated_bytes(&meta);
        total_bytes = total_bytes.saturating_add(alloc);

        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if let Some(key) = parse_canonical_key(name_str) {
            if key == exclude {
                continue;
            }
            let data_path = entry.path();
            let idx_path = cache_dir.join(format!("{name_str}.tgspidx"));
            let idx_alloc = std::fs::metadata(&idx_path)
                .map(|m| file_allocated_bytes(&m))
                .unwrap_or(0);
            let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            candidates.push((key, data_path, idx_path, alloc.saturating_add(idx_alloc), mtime));
        }
    }

    if total_bytes < max_bytes {
        return Vec::new();
    }

    candidates.sort_by_key(|(_, _, _, _, mtime)| *mtime);

    let mut evicted = Vec::new();
    for (key, data_path, idx_path, pair_bytes, _) in candidates {
        if total_bytes < max_bytes {
            break;
        }
        let _ = std::fs::remove_file(&data_path);
        let _ = std::fs::remove_file(&idx_path);
        total_bytes = total_bytes.saturating_sub(pair_bytes);
        evicted.push(key);
        tracing::info!(
            chat_id = key.0,
            msg_id = key.1,
            freed_bytes = pair_bytes,
            remaining_bytes = total_bytes,
            max_bytes,
            "evicted oldest sparse cache entry to stay within TGSTREAM_CACHE_MAX_GB"
        );
    }

    evicted
}

/// Live Telegram MTProto streaming backend with persistent sparse NVMe write-through cache.
pub struct LiveMtprotoBackend {
    disk: DiskCacheBackend,
    cache_dir: PathBuf,
    cache_max_bytes: u64,
    api_id: i32,
    api_hash: String,
    bot_tokens: Vec<String>,
    session_dir: PathBuf,
    broker_url: String,
    http_client: reqwest::Client,
    clients: Arc<RwLock<Vec<(usize, Client)>>>,
    rr_cursor: AtomicUsize,
    doc_cache: Arc<RwLock<HashMap<(usize, i64, i64), CachedDocument>>>,
    authed_dcs: Arc<RwLock<HashSet<(usize, i32)>>>,
    chunk_cache: Arc<RwLock<ChunkCache>>,
    bitsets: Arc<RwLock<HashMap<(i64, i64), Arc<ExtentBitset>>>>,
}

impl LiveMtprotoBackend {
    /// Construct a new [`LiveMtprotoBackend`] without immediately connecting.
    ///
    /// Call [`LiveMtprotoBackend::warm_pool`] in the background after binding the socket to
    /// pre-connect all bots in parallel.
    pub fn new(
        cache_dir: PathBuf,
        api_id: i32,
        api_hash: String,
        bot_tokens: Vec<String>,
    ) -> Self {
        let session_dir = cache_dir.join("sessions");
        let cache_max_bytes = cache_max_bytes_from_env();
        let broker_url = std::env::var("TGSTREAM_FILE_REF_BROKER_URL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_FILE_REF_BROKER_URL.to_string());
        let http_client = reqwest::Client::builder()
            .timeout(BROKER_HTTP_TIMEOUT)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            disk: DiskCacheBackend::new(cache_dir.clone()),
            cache_dir,
            cache_max_bytes,
            api_id,
            api_hash,
            bot_tokens,
            session_dir,
            broker_url,
            http_client,
            clients: Arc::new(RwLock::new(Vec::new())),
            rr_cursor: AtomicUsize::new(0),
            doc_cache: Arc::new(RwLock::new(HashMap::new())),
            authed_dcs: Arc::new(RwLock::new(HashSet::new())),
            chunk_cache: Arc::new(RwLock::new(ChunkCache::default())),
            bitsets: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Build a [`LiveMtprotoBackend`] from environment variables (`API_ID`, `API_HASH`,
    /// `BOT_TOKEN`, and `MULTI_TOKEN1..5,7,8`).
    ///
    /// Returns `None` if any required credential is missing or empty so callers can
    /// gracefully fall back to [`DiskCacheBackend`].
    pub fn from_env(cache_dir: PathBuf) -> Option<Self> {
        let api_id: i32 = std::env::var("API_ID").ok()?.trim().parse().ok()?;
        let api_hash = std::env::var("API_HASH").ok()?.trim().to_string();
        if api_hash.is_empty() {
            return None;
        }
        let mut bot_tokens: Vec<String> = Vec::new();
        if let Ok(primary) = std::env::var("BOT_TOKEN") {
            let trimmed = primary.trim();
            if !trimmed.is_empty() {
                bot_tokens.push(trimmed.to_string());
            }
        }
        let bots = mtproto_core::parse_multi_tokens_from_std_env();
        for b in bots {
            if !bot_tokens.iter().any(|t| t == &b.token) {
                bot_tokens.push(b.token);
            }
        }
        if bot_tokens.is_empty() {
            return None;
        }
        let backend = Self::new(cache_dir, api_id, api_hash, bot_tokens);
        tracing::info!(
            bot_clients = backend.bot_tokens.len(),
            session_dir = %backend.session_dir.display(),
            cache_max_bytes = backend.cache_max_bytes,
            ram_chunk_cap = MAX_CACHED_CHUNKS,
            "live-mtproto backend configured"
        );
        Some(backend)
    }

    fn data_path(&self, chat_id: i64, msg_id: i64) -> PathBuf {
        self.cache_dir.join(format!("{chat_id}_{msg_id}"))
    }

    fn idx_path(&self, chat_id: i64, msg_id: i64) -> PathBuf {
        self.cache_dir.join(format!("{chat_id}_{msg_id}.tgspidx"))
    }

    /// Open or create the canonical sparse NVMe file and its `.tgspidx` [`ExtentBitset`].
    /// Evicts oldest-mtime cache pairs if creating a new file would exceed `TGSTREAM_CACHE_MAX_GB`.
    async fn open_or_create_bitset(
        &self,
        chat_id: i64,
        msg_id: i64,
        file_size: u64,
    ) -> Option<Arc<ExtentBitset>> {
        if file_size == 0 {
            return None;
        }
        let key = (chat_id, msg_id);
        {
            let guard = self.bitsets.read().await;
            if let Some(bs) = guard.get(&key) {
                if bs.header().file_size == file_size {
                    return Some(Arc::clone(bs));
                }
            }
        }

        let cache_dir = self.cache_dir.clone();
        let data_path = self.data_path(chat_id, msg_id);
        let idx_path = self.idx_path(chat_id, msg_id);
        let max_bytes = self.cache_max_bytes;

        let result = tokio::task::spawn_blocking(move || -> Result<(ExtentBitset, Vec<(i64, i64)>), String> {
            std::fs::create_dir_all(&cache_dir)
                .map_err(|e| format!("failed to create cache dir: {e}"))?;

            let mut evicted = Vec::new();
            let data_needs_create = match std::fs::metadata(&data_path) {
                Ok(m) => !m.is_file() || m.len() != file_size,
                Err(_) => true,
            };

            if data_needs_create {
                evicted = evict_cache_if_needed(&cache_dir, max_bytes, (chat_id, msg_id));
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&data_path)
                    .map_err(|e| format!("failed to open sparse data file: {e}"))?;
                file.set_len(file_size)
                    .map_err(|e| format!("failed to set sparse data file length: {e}"))?;
                // Reset stale bitset index if the backing file was recreated or resized.
                let _ = std::fs::remove_file(&idx_path);
            }

            let bitset = ExtentBitset::create_or_open(&idx_path, file_size, BITSET_BLOCK_SIZE)
                .map_err(|e| format!("failed to create/open extent bitset: {e}"))?;
            Ok((bitset, evicted))
        })
        .await;

        match result {
            Ok(Ok((bitset, evicted))) => {
                let bs = Arc::new(bitset);
                let mut guard = self.bitsets.write().await;
                for ev in evicted {
                    guard.remove(&ev);
                }
                guard.insert(key, Arc::clone(&bs));
                Some(bs)
            }
            Ok(Err(err)) => {
                tracing::warn!(chat_id, msg_id, error = %err, "sparse cache init failed");
                None
            }
            Err(err) => {
                tracing::warn!(chat_id, msg_id, error = %err, "sparse cache init task panicked");
                None
            }
        }
    }

    /// Persist a complete 512 KiB block (or final partial block reaching EOF) to NVMe using
    /// write-before-set ordering so a bit is never marked cached before the bytes are written.
    async fn persist_complete_block(
        &self,
        chat_id: i64,
        msg_id: i64,
        file_size: u64,
        aligned_offset: u64,
        bytes: Bytes,
    ) {
        let block_size = u64::from(BITSET_BLOCK_SIZE);
        if file_size == 0 || aligned_offset % block_size != 0 {
            return;
        }
        let chunk_len = bytes.len() as u64;
        let is_full_block = chunk_len == block_size;
        let is_final_partial =
            chunk_len > 0 && chunk_len < block_size && aligned_offset.saturating_add(chunk_len) == file_size;
        if !is_full_block && !is_final_partial {
            return;
        }
        let Ok(block_idx) = u32::try_from(aligned_offset / block_size) else {
            return;
        };

        let Some(bitset) = self.open_or_create_bitset(chat_id, msg_id, file_size).await else {
            return;
        };
        if bitset.is_block_cached(block_idx) {
            return;
        }

        let data_path = self.data_path(chat_id, msg_id);
        let write_res = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let mut file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&data_path)?;
            file.seek(SeekFrom::Start(aligned_offset))?;
            file.write_all(&bytes)?;
            Ok(())
        })
        .await;

        match write_res {
            Ok(Ok(())) => {
                // Only set the bitset bit AFTER write_all has succeeded (zero-hole safety).
                bitset.set_block(block_idx);
            }
            Ok(Err(err)) => {
                tracing::warn!(
                    chat_id,
                    msg_id,
                    block_idx,
                    error = %err,
                    "failed to write sparse cache block; bit left unset"
                );
            }
            Err(err) => {
                tracing::warn!(
                    chat_id,
                    msg_id,
                    block_idx,
                    error = %err,
                    "sparse cache write task panicked; bit left unset"
                );
            }
        }
    }

    /// Synchronously flush all open [`ExtentBitset`] mmaps on graceful shutdown (`SIGTERM`).
    pub async fn flush_bitsets(&self) {
        let handles: Vec<Arc<ExtentBitset>> = {
            let guard = self.bitsets.read().await;
            guard.values().cloned().collect()
        };
        if handles.is_empty() {
            return;
        }
        let count = handles.len();
        let res = tokio::task::spawn_blocking(move || {
            for bs in handles {
                if let Err(err) = bs.flush_sync() {
                    tracing::warn!(error = %err, "extent bitset flush_sync failed");
                }
            }
        })
        .await;
        if let Err(err) = res {
            tracing::warn!(error = %err, "extent bitset flush task panicked");
        } else {
            tracing::info!(flushed_bitsets = count, "flushed extent bitsets to disk");
        }
    }

    /// Pre-connect all configured bot clients concurrently and log startup timing.
    pub async fn warm_pool(&self) {
        let started = Instant::now();
        match self.ensure_clients().await {
            Ok(clients) => {
                tracing::info!(
                    connected_bots = clients.len(),
                    total_bots = self.bot_tokens.len(),
                    elapsed_ms = started.elapsed().as_millis(),
                    "live-mtproto client pool warm-up complete"
                );
            }
            Err(err) => {
                tracing::warn!(
                    total_bots = self.bot_tokens.len(),
                    elapsed_ms = started.elapsed().as_millis(),
                    error = %err,
                    "live-mtproto client pool warm-up failed"
                );
            }
        }
    }

    /// Connect and authorize all configured bot clients concurrently using [`tokio::task::JoinSet`].
    async fn ensure_clients(&self) -> Result<Vec<(usize, Client)>, BackendError> {
        {
            let guard = self.clients.read().await;
            if !guard.is_empty() {
                return Ok(guard.clone());
            }
        }

        let mut guard = self.clients.write().await;
        if !guard.is_empty() {
            return Ok(guard.clone());
        }

        tokio::fs::create_dir_all(&self.session_dir)
            .await
            .map_err(|e| BackendError::Upstream(format!("failed to create session dir: {e}")))?;

        let mut set = tokio::task::JoinSet::new();
        for (idx, token) in self.bot_tokens.iter().cloned().enumerate() {
            let api_id = self.api_id;
            let api_hash = self.api_hash.clone();
            set.spawn(async move {
                let session = Arc::new(MemorySession::default());
                let pool = SenderPool::new(Arc::clone(&session), api_id);
                let runner = pool.runner;
                let client = Client::new(pool.handle);

                tokio::spawn(async move {
                    let _ = runner.run().await;
                });

                let authorized = match client.is_authorized().await {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!(
                            bot_idx = idx,
                            error = %e,
                            "failed to check telegram client authorization"
                        );
                        return None;
                    }
                };

                if !authorized {
                    if let Err(e) = client.bot_sign_in(&token, &api_hash).await {
                        tracing::warn!(
                            bot_idx = idx,
                            error = %e,
                            "failed to sign in telegram bot client"
                        );
                        return None;
                    }
                }

                Some((idx, client))
            });
        }

        let mut connected = Vec::with_capacity(self.bot_tokens.len());
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok(Some(pair)) => connected.push(pair),
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(error = %e, "bot client connect task panicked");
                }
            }
        }

        if connected.is_empty() {
            return Err(BackendError::Unavailable);
        }

        connected.sort_by_key(|(idx, _)| *idx);
        tracing::info!(
            connected_bots = connected.len(),
            total_bots = self.bot_tokens.len(),
            "live-mtproto client pool initialized"
        );
        *guard = connected.clone();
        Ok(connected)
    }

    async fn pick_client(&self) -> Result<(usize, Client), BackendError> {
        let clients = self.ensure_clients().await?;
        let pos = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % clients.len();
        Ok(clients[pos].clone())
    }

    fn channel_id_from_chat_id(chat_id: i64) -> Option<i64> {
        let s = chat_id.to_string();
        let raw = s.strip_prefix("-100")?;
        raw.parse::<i64>().ok()
    }

    fn parse_cached_document_json(entry: &serde_json::Value) -> Option<CachedDocument> {
        use base64::Engine as _;

        let id = entry.get("media_id")?.as_i64()?;
        let access_hash = entry.get("access_hash")?.as_i64()?;
        let dc_id = entry
            .get("dc_id")
            .and_then(|v| v.as_u64())
            .and_then(|v| u8::try_from(v).ok());
        let file_size = entry.get("file_size").and_then(|v| v.as_u64()).unwrap_or(0);
        let mime_type = entry
            .get("mime_type")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("video/x-matroska")
            .to_string();
        let file_name = entry
            .get("file_name")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let ref_b64 = entry.get("file_reference_b64")?.as_str()?;
        let file_reference = base64::engine::general_purpose::STANDARD
            .decode(ref_b64)
            .ok()?;

        Some(CachedDocument {
            file_size,
            mime_type,
            file_name,
            dc_id,
            id,
            access_hash,
            file_reference,
        })
    }

    fn load_from_file_refs_json(
        bot_idx: usize,
        chat_id: i64,
        msg_id: i64,
    ) -> Option<CachedDocument> {
        let path = std::env::var("TGSTREAM_FILE_REFS_PATH")
            .unwrap_or_else(|_| "/mnt/stremio-downloads/cache/file_refs.json".to_string());
        let raw = std::fs::read_to_string(&path).ok()?;
        let map: serde_json::Value = serde_json::from_str(&raw).ok()?;
        let obj = map.as_object()?;
        // Strictly match by bot_idx to avoid cross-bot file_reference mismatch.
        let entry = obj.get(&format!("{bot_idx}:{chat_id}:{msg_id}"))?;

        Self::parse_cached_document_json(entry)
    }

    async fn fetch_from_broker(
        &self,
        bot_idx: usize,
        chat_id: i64,
        msg_id: i64,
        force_refresh: bool,
    ) -> Result<CachedDocument, BackendError> {
        let sep = if self.broker_url.contains('?') { '&' } else { '?' };
        let url = format!(
            "{}{sep}chat_id={chat_id}&msg_id={msg_id}&client_idx={bot_idx}&force_refresh={force_refresh}",
            self.broker_url
        );

        let resp = self
            .http_client
            .get(&url)
            .send()
            .await
            .map_err(|e| BackendError::Upstream(format!("file-ref broker request failed: {e}")))?;

        let status = resp.status();
        if status.as_u16() == 404 {
            return Err(BackendError::NotFound);
        }
        if !status.is_success() {
            return Err(BackendError::Upstream(format!(
                "file-ref broker returned HTTP {status}"
            )));
        }

        let body = resp.text().await.map_err(|e| {
            BackendError::Upstream(format!("file-ref broker read body failed: {e}"))
        })?;
        let json: serde_json::Value = serde_json::from_str(&body).map_err(|e| {
            BackendError::Upstream(format!("file-ref broker returned invalid JSON: {e}"))
        })?;

        Self::parse_cached_document_json(&json).ok_or_else(|| {
            BackendError::Upstream("file-ref broker JSON missing required fields".to_string())
        })
    }

    async fn resolve_document(
        &self,
        bot_idx: usize,
        client: &Client,
        stream_ref: &StreamRef,
    ) -> Result<CachedDocument, BackendError> {
        let key = (bot_idx, stream_ref.chat_id, stream_ref.msg_id);
        {
            let guard = self.doc_cache.read().await;
            if let Some(doc) = guard.get(&key) {
                return Ok(doc.clone());
            }
        }

        if let Some(doc) =
            Self::load_from_file_refs_json(bot_idx, stream_ref.chat_id, stream_ref.msg_id)
        {
            tracing::info!(
                bot_idx,
                chat_id = stream_ref.chat_id,
                msg_id = stream_ref.msg_id,
                file_size = doc.file_size,
                dc_id = ?doc.dc_id,
                "resolved document from read-only file_refs.json (skipped channels.getMessages)"
            );
            self.doc_cache.write().await.insert(key, doc.clone());
            return Ok(doc);
        }

        match self
            .fetch_from_broker(bot_idx, stream_ref.chat_id, stream_ref.msg_id, false)
            .await
        {
            Ok(doc) => {
                tracing::info!(
                    bot_idx,
                    chat_id = stream_ref.chat_id,
                    msg_id = stream_ref.msg_id,
                    file_size = doc.file_size,
                    dc_id = ?doc.dc_id,
                    "resolved document from loopback file-ref broker"
                );
                self.doc_cache.write().await.insert(key, doc.clone());
                return Ok(doc);
            }
            Err(e) => {
                tracing::warn!(
                    bot_idx,
                    chat_id = stream_ref.chat_id,
                    msg_id = stream_ref.msg_id,
                    error = %e,
                    "loopback file-ref broker miss; falling back to channels.getMessages"
                );
            }
        }

        let channel_id = Self::channel_id_from_chat_id(stream_ref.chat_id)
            .ok_or(BackendError::NotFound)?;
        let msg_id = i32::try_from(stream_ref.msg_id).map_err(|_| BackendError::NotFound)?;

        // NOTE: Uses raw TL channels.getMessages with InputChannel { channel_id, access_hash: 0 }.
        // If a channel has not been resolved by the session yet, Telegram may return CHANNEL_INVALID
        // and require a peer access_hash lookup.
        let req = tl::functions::channels::GetMessages {
            channel: tl::enums::InputChannel::Channel(tl::types::InputChannel {
                channel_id,
                access_hash: 0,
            }),
            id: vec![tl::enums::InputMessage::Id(tl::types::InputMessageId {
                id: msg_id,
            })],
        };

        let result = client
            .invoke(&req)
            .await
            .map_err(|e| BackendError::Upstream(format!("channels.getMessages failed: {e}")))?;

        let messages = match result {
            tl::enums::messages::Messages::ChannelMessages(m) => m.messages,
            tl::enums::messages::Messages::Messages(m) => m.messages,
            tl::enums::messages::Messages::Slice(m) => m.messages,
            tl::enums::messages::Messages::NotModified(_) => return Err(BackendError::NotFound),
        };

        let doc = messages
            .into_iter()
            .find_map(|msg| {
                let tl::enums::Message::Message(m) = msg else {
                    return None;
                };
                if m.id != msg_id {
                    return None;
                }
                let Some(tl::enums::MessageMedia::Document(media_doc)) = m.media else {
                    return None;
                };
                let Some(tl::enums::Document::Document(d)) = media_doc.document else {
                    return None;
                };
                let file_name = d.attributes.into_iter().find_map(|attr| match attr {
                    tl::enums::DocumentAttribute::Filename(f) => Some(f.file_name),
                    _ => None,
                });
                let file_size = u64::try_from(d.size).ok()?;
                Some(CachedDocument {
                    file_size,
                    mime_type: d.mime_type,
                    file_name,
                    dc_id: u8::try_from(d.dc_id).ok(),
                    id: d.id,
                    access_hash: d.access_hash,
                    file_reference: d.file_reference,
                })
            })
            .ok_or(BackendError::NotFound)?;

        self.doc_cache.write().await.insert(key, doc.clone());
        Ok(doc)
    }

    async fn ensure_dc_auth(
        &self,
        bot_idx: usize,
        client: &Client,
        dc_id: i32,
    ) -> Result<(), BackendError> {
        let key = (bot_idx, dc_id);
        {
            if self.authed_dcs.read().await.contains(&key) {
                return Ok(());
            }
        }
        let mut guard = self.authed_dcs.write().await;
        if guard.contains(&key) {
            return Ok(());
        }
        tracing::info!(bot_idx, dc_id, "exporting authorization to foreign media DC");
        let exported = client
            .invoke(&tl::functions::auth::ExportAuthorization { dc_id })
            .await
            .map_err(|e| {
                BackendError::Upstream(format!(
                    "auth.exportAuthorization(bot={bot_idx},dc={dc_id}) failed: {e}"
                ))
            })?;
        let tl::enums::auth::ExportedAuthorization::Authorization(exp) = exported;
        client
            .invoke_in_dc(
                dc_id,
                &tl::functions::auth::ImportAuthorization {
                    id: exp.id,
                    bytes: exp.bytes,
                },
            )
            .await
            .map_err(|e| {
                BackendError::Upstream(format!(
                    "auth.importAuthorization(bot={bot_idx},dc={dc_id}) failed: {e}"
                ))
            })?;
        guard.insert(key);
        tracing::info!(bot_idx, dc_id, "foreign media DC authorized");
        Ok(())
    }

    async fn fetch_range_mtproto(
        &self,
        bot_idx: usize,
        client: &Client,
        stream_ref: &StreamRef,
        mut doc: CachedDocument,
        range: ByteRange,
    ) -> Result<Bytes, BackendError> {
        if doc.file_size == 0 || range.start >= doc.file_size || range.end >= doc.file_size {
            return Err(BackendError::RangeNotSatisfiable);
        }

        let total_len = usize::try_from(range.end - range.start + 1)
            .map_err(|_| BackendError::RangeNotSatisfiable)?;
        let dc_opt = doc.dc_id.map(i32::from).filter(|dc| (1..=5).contains(dc));
        if let Some(dc_id) = dc_opt {
            if let Err(err) = self.ensure_dc_auth(bot_idx, client, dc_id).await {
                tracing::warn!(
                    bot_idx,
                    dc_id,
                    error = %err,
                    "ensure_dc_auth returned error; continuing"
                );
            }
        }

        // Plan aligned 512 KiB chunks covering [range.start, range.end].
        struct ChunkPlan {
            idx: usize,
            aligned_offset: u64,
            chunk_limit: u64,
            slice_start: usize,
            slice_len: usize,
        }
        let mut plans: Vec<ChunkPlan> = Vec::new();
        let mut cursor = range.start;
        while cursor <= range.end {
            let aligned_offset = (cursor / MTPROTO_OFFSET_ALIGN) * MTPROTO_OFFSET_ALIGN;
            let bytes_until_mib = MTPROTO_BOUNDARY_BYTES - (aligned_offset % MTPROTO_BOUNDARY_BYTES);
            let chunk_limit = MTPROTO_MAX_CHUNK_BYTES.min(bytes_until_mib);
            let slice_start = usize::try_from(cursor - aligned_offset)
                .map_err(|_| BackendError::RangeNotSatisfiable)?;
            let max_in_chunk = usize::try_from(chunk_limit)
                .map_err(|_| BackendError::RangeNotSatisfiable)?
                .saturating_sub(slice_start);
            let remaining = usize::try_from(range.end - cursor + 1)
                .map_err(|_| BackendError::RangeNotSatisfiable)?;
            let slice_len = remaining.min(max_in_chunk);
            if slice_len == 0 {
                return Err(BackendError::Upstream("zero-length chunk plan".to_string()));
            }
            plans.push(ChunkPlan {
                idx: plans.len(),
                aligned_offset,
                chunk_limit,
                slice_start,
                slice_len,
            });
            cursor += slice_len as u64;
        }

        // Pre-fill any chunks already warm in the bounded RAM LRU chunk cache.
        let mut results: Vec<Option<Bytes>> = vec![None; plans.len()];
        let mut missing: Vec<usize> = Vec::new();
        {
            let mut guard = self.chunk_cache.write().await;
            for p in &plans {
                let key = (stream_ref.chat_id, stream_ref.msg_id, p.aligned_offset);
                if let Some(cached) = guard.get(&key) {
                    if cached.len() >= p.slice_start + p.slice_len {
                        results[p.idx] = Some(cached);
                        continue;
                    }
                }
                missing.push(p.idx);
            }
        }

        // Fetch missing chunks in parallel (bounded to MTPROTO_PARALLEL_CHUNKS).
        if !missing.is_empty() {
            let mut batch_start = 0usize;
            let mut refreshed_once = false;
            while batch_start < missing.len() {
                let batch_end = (batch_start + MTPROTO_PARALLEL_CHUNKS).min(missing.len());
                let batch_indices = &missing[batch_start..batch_end];
                let mut set = tokio::task::JoinSet::new();
                for &pidx in batch_indices {
                    let p = &plans[pidx];
                    let c = client.clone();
                    let d = doc.clone();
                    let offset_i64 = i64::try_from(p.aligned_offset)
                        .map_err(|_| BackendError::RangeNotSatisfiable)?;
                    let limit_i32 = i32::try_from(p.chunk_limit)
                        .map_err(|_| BackendError::RangeNotSatisfiable)?;
                    let dc = d.dc_id.map(i32::from).filter(|x| (1..=5).contains(x));
                    let aligned = p.aligned_offset;
                    set.spawn(async move {
                        let req = tl::functions::upload::GetFile {
                            precise: true,
                            cdn_supported: false,
                            location: tl::enums::InputFileLocation::InputDocumentFileLocation(
                                tl::types::InputDocumentFileLocation {
                                    id: d.id,
                                    access_hash: d.access_hash,
                                    file_reference: d.file_reference,
                                    thumb_size: String::new(),
                                },
                            ),
                            offset: offset_i64,
                            limit: limit_i32,
                        };
                        let resp = match dc {
                            Some(dc_id) => c.invoke_in_dc(dc_id, &req).await,
                            None => c.invoke(&req).await,
                        };
                        (pidx, aligned, resp)
                    });
                }

                let mut need_refresh = false;
                let mut first_err: Option<String> = None;
                let mut fetched_blocks: Vec<(u64, Bytes)> = Vec::new();
                while let Some(joined) = set.join_next().await {
                    let (pidx, aligned, resp) = joined
                        .map_err(|e| BackendError::Upstream(format!("chunk task panicked: {e}")))?;
                    match resp {
                        Ok(tl::enums::upload::File::File(file)) => {
                            let b = Bytes::from(file.bytes);
                            results[pidx] = Some(b.clone());
                            fetched_blocks.push((aligned, b.clone()));
                            let mut guard = self.chunk_cache.write().await;
                            guard.insert((stream_ref.chat_id, stream_ref.msg_id, aligned), b);
                        }
                        Ok(tl::enums::upload::File::CdnRedirect(_)) => {
                            first_err.get_or_insert_with(|| {
                                "telegram CDN redirect unsupported".to_string()
                            });
                        }
                        Err(e) => {
                            let msg = e.to_string();
                            if !refreshed_once && msg.contains("FILE_REFERENCE_EXPIRED") {
                                need_refresh = true;
                            } else {
                                first_err
                                    .get_or_insert_with(|| format!("upload.getFile failed: {msg}"));
                            }
                        }
                    }
                }

                // Write-through complete 512 KiB blocks (or final partial block) to sparse NVMe.
                for (aligned, b) in fetched_blocks {
                    self.persist_complete_block(
                        stream_ref.chat_id,
                        stream_ref.msg_id,
                        doc.file_size,
                        aligned,
                        b,
                    )
                    .await;
                }

                if need_refresh && !refreshed_once {
                    tracing::info!(
                        bot_idx,
                        chat_id = stream_ref.chat_id,
                        msg_id = stream_ref.msg_id,
                        "FILE_REFERENCE_EXPIRED in parallel batch; refreshing from broker and retrying batch"
                    );
                    refreshed_once = true;
                    let fresh = self
                        .fetch_from_broker(bot_idx, stream_ref.chat_id, stream_ref.msg_id, true)
                        .await?;
                    self.doc_cache.write().await.insert(
                        (bot_idx, stream_ref.chat_id, stream_ref.msg_id),
                        fresh.clone(),
                    );
                    doc = fresh;
                    continue;
                }
                if let Some(err) = first_err {
                    return Err(BackendError::Upstream(err));
                }
                batch_start = batch_end;
            }
        }

        // Assemble exact requested byte range in order.
        let mut out = Vec::with_capacity(total_len);
        for p in &plans {
            let chunk = results[p.idx]
                .as_ref()
                .ok_or_else(|| BackendError::Upstream("missing chunk after parallel fetch".to_string()))?;
            if chunk.len() <= p.slice_start {
                return Err(BackendError::Upstream(
                    "short read from telegram upload.getFile".to_string(),
                ));
            }
            let end = (p.slice_start + p.slice_len).min(chunk.len());
            out.extend_from_slice(&chunk[p.slice_start..end]);
            if end - p.slice_start < p.slice_len && p.idx + 1 < plans.len() {
                return Err(BackendError::Upstream(
                    "unexpected EOF from telegram upload.getFile".to_string(),
                ));
            }
        }

        Ok(Bytes::from(out))
    }
}

impl StreamBackend for LiveMtprotoBackend {
    fn file_meta(
        &self,
        stream_ref: &StreamRef,
    ) -> BoxFuture<'_, Result<StreamFileMeta, BackendError>> {
        let stream_ref = stream_ref.clone();
        Box::pin(async move {
            // Skip DiskCacheBackend shortcut if this file is managed by a sparse `.tgspidx`.
            if !self.idx_path(stream_ref.chat_id, stream_ref.msg_id).exists() {
                match self.disk.file_meta(&stream_ref).await {
                    Ok(meta) => return Ok(meta),
                    Err(BackendError::NotFound) => {}
                    Err(err) => return Err(err),
                }
            }
            let (bot_idx, client) = self.pick_client().await?;
            let doc = self.resolve_document(bot_idx, &client, &stream_ref).await?;
            Ok(doc.to_stream_meta())
        })
    }

    fn read_range(
        &self,
        stream_ref: &StreamRef,
        range: ByteRange,
    ) -> BoxFuture<'_, Result<Bytes, BackendError>> {
        let stream_ref = stream_ref.clone();
        Box::pin(async move {
            if range.end < range.start {
                return Err(BackendError::RangeNotSatisfiable);
            }
            let canonical_key = format!("{}_{}", stream_ref.chat_id, stream_ref.msg_id);
            let idx_exists = self.idx_path(stream_ref.chat_id, stream_ref.msg_id).exists();
            // Zero-hole safety: only read sparse files via DiskCacheBackend when the entire range
            // is marked cached in the `.tgspidx` bitset.
            if !idx_exists || self.is_range_cached_on_disk(&canonical_key, range) {
                match self.disk.read_range(&stream_ref, range).await {
                    Ok(bytes) => return Ok(bytes),
                    Err(BackendError::NotFound) => {}
                    Err(err) => return Err(err),
                }
            }
            let (bot_idx, client) = self.pick_client().await?;
            let doc = self.resolve_document(bot_idx, &client, &stream_ref).await?;
            self.fetch_range_mtproto(bot_idx, &client, &stream_ref, doc, range)
                .await
        })
    }

    fn is_range_cached_on_disk(&self, cache_key: &str, range: ByteRange) -> bool {
        if range.end < range.start {
            return false;
        }
        if let Some((chat_id, msg_id)) = parse_canonical_key(cache_key) {
            let idx_path = self.idx_path(chat_id, msg_id);
            if idx_path.exists() {
                let data_path = self.data_path(chat_id, msg_id);
                if !data_path.is_file() {
                    return false;
                }
                let bs = u64::from(BITSET_BLOCK_SIZE);
                let Ok(start_block) = u32::try_from(range.start / bs) else {
                    return false;
                };
                let Some(end_block_u64) = (range.end / bs).checked_add(1) else {
                    return false;
                };
                let Ok(end_block) = u32::try_from(end_block_u64) else {
                    return false;
                };

                if let Ok(guard) = self.bitsets.try_read() {
                    if let Some(bitset) = guard.get(&(chat_id, msg_id)) {
                        return range.end < bitset.header().file_size
                            && bitset.is_range_cached(start_block, end_block);
                    }
                }

                let Ok(meta) = std::fs::metadata(&data_path) else {
                    return false;
                };
                let file_size = meta.len();
                if range.end >= file_size {
                    return false;
                }
                let Ok(bitset) =
                    ExtentBitset::create_or_open(&idx_path, file_size, BITSET_BLOCK_SIZE)
                else {
                    return false;
                };
                let cached = bitset.is_range_cached(start_block, end_block);
                if let Ok(mut guard) = self.bitsets.try_write() {
                    guard.entry((chat_id, msg_id)).or_insert_with(|| Arc::new(bitset));
                }
                return cached;
            }
        }
        self.disk.is_range_cached_on_disk(cache_key, range)
    }
}

//! Optional live Telegram MTProto streaming backend powered by `grammers-client`.
//!
//! Enabled via the `live-mtproto` Cargo feature. Falls back to [`DiskCacheBackend`]
//! for legacy non-sparse cache hits so cached byte ranges emit zero-copy Nginx
//! `X-Accel-Redirect`.
//!
//! Security: NEVER log bot tokens, `API_HASH`, or other credentials.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use axum::body::Bytes;
use control_plane::{
    resolve_range, BackendError, BoxFuture, ByteRange, ChannelByteStream, DiskCacheBackend,
    RangeSpec, StreamBackend, StreamFileMeta, StreamOpenResult, StreamRef, X_ACCEL_CACHE_PREFIX,
};
use grammers_client::sender::SenderPool;
use grammers_client::session::storages::MemorySession;
use grammers_client::tl;
use grammers_client::Client;
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use prober::{parse_mkv, parse_mkv_cues, parse_mp4_seek_index, SeekIndex, MAX_SEEK_KEYFRAMES};
use spill_cache::{ExtentBitset, BITSET_BLOCK_SIZE};
use tokio::sync::{mpsc, watch, Mutex as AsyncMutex, OnceCell, RwLock as AsyncRwLock};

/// Maximum chunk size per `upload.getFile` invocation (512 KiB).
const MTPROTO_MAX_CHUNK_BYTES: u64 = 512 * 1024;
/// `upload.getFile` chunks must not cross a 1 MiB boundary.
const MTPROTO_BOUNDARY_BYTES: u64 = 1024 * 1024;
/// Maximum concurrent `upload.getFile` calls per buffered `read_range` call.
const MTPROTO_PARALLEL_CHUNKS: usize = 8;
/// Cap on in-memory aligned 512 KiB chunk cache (8 × 512 KiB = 4 MiB max RSS impact).
const MAX_CACHED_CHUNKS: usize = 8;
/// Bounded async disk writer queue depth (16 × 512 KiB = <= 8 MiB).
const DISK_WRITER_QUEUE_CAP: usize = 16;
/// Bounded streaming response channel depth (2 × 512 KiB = ~1 MiB queued).
const STREAM_CHANNEL_CAP: usize = 2;
/// Sliding window of in-flight 512 KiB block fetches per active stream.
const STREAM_PREFETCH_WINDOW: usize = 2;
/// Head/Tail size fetched during `warm_stream` (2 MiB each).
const PREWARM_HEAD_BYTES: u64 = 2 * 1024 * 1024;
const PREWARM_TAIL_BYTES: u64 = 2 * 1024 * 1024;
/// Bidirectional post-stream pre-warm window (-4 MiB behind / +12 MiB ahead).
const BIDIR_PREWARM_BEHIND_BYTES: u64 = 4 * 1024 * 1024;
const BIDIR_PREWARM_AHEAD_BYTES: u64 = 12 * 1024 * 1024;
/// Concurrency cap for background pre-warm `upload.getFile` calls.
const BIDIR_PREWARM_CONCURRENCY: usize = 2;
/// Default persistent NVMe sparse cache budget in GiB.
const DEFAULT_CACHE_MAX_GB: u64 = 20;
/// Bytes per GiB.
const GIB_BYTES: u64 = 1024 * 1024 * 1024;
/// Default localhost-only Python file-reference broker endpoint.
const DEFAULT_FILE_REF_BROKER_URL: &str = "http://127.0.0.1:8000/internal/file-ref";
/// Default read-only `file_refs.json` path exported by Python.
const DEFAULT_FILE_REFS_PATH: &str = "/mnt/stremio-downloads/cache/file_refs.json";
/// Request timeout for loopback broker calls.
const BROKER_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
/// Default media DC to pre-authenticate in the background after pool connect.
const DEFAULT_DC_PREAUTH: i32 = 4;
/// Short negative cooldown applied after a bot fails with `stream not found`,
/// `CHANNEL_INVALID`, `MSG_ID_INVALID`, or persistent `FILE_REFERENCE_EXPIRED`.
const BOT_NEGATIVE_COOLDOWN: Duration = Duration::from_secs(60);
/// Delay before launching a hedged retry on a second healthy bot for slow uncached chunks.
const HEDGE_DELAY: Duration = Duration::from_millis(500);
/// Cap on simultaneous hedged chunk retries across the backend.
const MAX_ACTIVE_HEDGES: usize = 4;

type ChunkKey = (i64, i64, u64);

static FILE_REFS_PATH: OnceLock<PathBuf> = OnceLock::new();

fn file_refs_path() -> &'static PathBuf {
    FILE_REFS_PATH.get_or_init(|| {
        let raw = std::env::var("TGSTREAM_FILE_REFS_PATH")
            .unwrap_or_else(|_| DEFAULT_FILE_REFS_PATH.to_string());
        PathBuf::from(raw)
    })
}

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

/// Cached snapshot of `file_refs.json` keyed by `(mtime, len)`.
#[derive(Default)]
struct FileRefsCache {
    stamp: Option<(SystemTime, u64)>,
    entries: HashMap<String, Arc<CachedDocument>>,
}

/// Open sparse NVMe file handle paired with its mmap-backed [`ExtentBitset`].
struct SparseEntry {
    bitset: Arc<ExtentBitset>,
    file: Arc<std::fs::File>,
    file_size: u64,
}

/// Queued write job for the background async disk writer task.
struct DiskWriteJob {
    chat_id: i64,
    msg_id: i64,
    entry: Arc<SparseEntry>,
    block_idx: u32,
    aligned_offset: u64,
    bytes: Bytes,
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

fn parse_flood_wait_secs(msg: &str) -> Option<u64> {
    if let Some(rest) = msg.split("FLOOD_WAIT_").nth(1) {
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        return digits.parse::<u64>().ok();
    }
    if let Some(rest) = msg.split("FLOOD_WAIT (").nth(1) {
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        return digits.parse::<u64>().ok();
    }
    None
}

/// Errors indicating this specific bot cannot access the channel/message or has a stale/missing
/// reference and should fail over to another healthy bot in the pool.
fn is_failover_error_msg(msg: &str) -> bool {
    msg.contains("stream not found")
        || msg.contains("CHANNEL_INVALID")
        || msg.contains("CHANNEL_PRIVATE")
        || msg.contains("MSG_ID_INVALID")
        || msg.contains("FILE_REFERENCE_EXPIRED")
}

fn is_failover_backend_error(err: &BackendError) -> bool {
    match err {
        BackendError::NotFound => true,
        BackendError::Upstream(msg) => is_failover_error_msg(msg),
        BackendError::RangeNotSatisfiable | BackendError::Unavailable => false,
    }
}

/// Channel-wide misses put `(bot_idx, chat_id, 0)` on cooldown so other messages in the same
/// channel skip the failing bot immediately.
fn is_channel_level_miss_msg(msg: &str) -> bool {
    msg.contains("CHANNEL_INVALID") || msg.contains("CHANNEL_PRIVATE")
}

/// Guard that ensures an in-flight chunk coalescing entry is always removed from
/// `Inner::in_flight_chunks` on completion, cancellation, or panic.
struct InFlightGuard {
    inner: Arc<Inner>,
    key: ChunkKey,
    tx: Option<watch::Sender<Option<Result<Bytes, BackendError>>>>,
}

impl InFlightGuard {
    fn finish(mut self, result: Result<Bytes, BackendError>) {
        self.inner.in_flight_chunks.lock().remove(&self.key);
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(result));
        }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            // Leader was cancelled or panicked before calling `finish`.
            // Remove the entry first and drop `tx` without sending a value so waiters see
            // `RecvError` and cleanly retry instead of inheriting the leader's cancellation.
            self.inner.in_flight_chunks.lock().remove(&self.key);
            drop(tx);
        }
    }
}

/// Guard that aborts a spawned `JoinHandle` if dropped before completion.
/// Calling `abort()` on an already-finished handle is a no-op in Tokio.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Lock-free permit capping simultaneous hedged chunk retries.
struct HedgePermit<'a>(&'a AtomicUsize);

impl<'a> HedgePermit<'a> {
    fn try_acquire(counter: &'a AtomicUsize) -> Option<Self> {
        let mut current = counter.load(Ordering::Relaxed);
        loop {
            if current >= MAX_ACTIVE_HEDGES {
                return None;
            }
            match counter.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(Self(counter)),
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for HedgePermit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

async fn wait_for_in_flight(
    mut rx: watch::Receiver<Option<Result<Bytes, BackendError>>>,
) -> Option<Result<Bytes, BackendError>> {
    loop {
        if let Some(res) = rx.borrow_and_update().clone() {
            return Some(res);
        }
        if rx.changed().await.is_err() {
            return None;
        }
    }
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

#[cfg(unix)]
fn write_all_at_portable(file: &std::fs::File, offset: u64, buf: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
}

#[cfg(not(unix))]
fn write_all_at_portable(file: &std::fs::File, offset: u64, buf: &[u8]) -> std::io::Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let mut cloned = file.try_clone()?;
    cloned.seek(SeekFrom::Start(offset))?;
    cloned.write_all(buf)
}

#[cfg(unix)]
fn read_exact_at_portable(
    file: &std::fs::File,
    offset: u64,
    buf: &mut [u8],
) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(not(unix))]
fn read_exact_at_portable(
    file: &std::fs::File,
    offset: u64,
    buf: &mut [u8],
) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    let mut cloned = file.try_clone()?;
    cloned.seek(SeekFrom::Start(offset))?;
    cloned.read_exact(buf)
}

/// Evict oldest-mtime `<chat_id>_<msg_id>` + `.tgspidx` + `.tgseek` triples until allocated disk
/// usage is below `max_bytes`. Returns evicted `(chat_id, msg_id)` keys so in-memory caches can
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
    let mut candidates: Vec<((i64, i64), PathBuf, PathBuf, PathBuf, u64, SystemTime)> = Vec::new();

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
            let seek_path = cache_dir.join(format!("{name_str}.tgseek"));
            let idx_alloc = std::fs::metadata(&idx_path)
                .map(|m| file_allocated_bytes(&m))
                .unwrap_or(0);
            let seek_alloc = std::fs::metadata(&seek_path)
                .map(|m| file_allocated_bytes(&m))
                .unwrap_or(0);
            let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            candidates.push((
                key,
                data_path,
                idx_path,
                seek_path,
                alloc.saturating_add(idx_alloc).saturating_add(seek_alloc),
                mtime,
            ));
        }
    }

    if total_bytes < max_bytes {
        return Vec::new();
    }

    candidates.sort_by_key(|(_, _, _, _, _, mtime)| *mtime);

    let mut evicted = Vec::new();
    for (key, data_path, idx_path, seek_path, entry_bytes, _) in candidates {
        if total_bytes < max_bytes {
            break;
        }
        let _ = std::fs::remove_file(&data_path);
        let _ = std::fs::remove_file(&idx_path);
        let _ = std::fs::remove_file(&seek_path);
        total_bytes = total_bytes.saturating_sub(entry_bytes);
        evicted.push(key);
        tracing::info!(
            chat_id = key.0,
            msg_id = key.1,
            freed_bytes = entry_bytes,
            remaining_bytes = total_bytes,
            max_bytes,
            "evicted oldest sparse cache entry to stay within TGSTREAM_CACHE_MAX_GB"
        );
    }

    evicted
}

fn block_is_persistable(file_size: u64, aligned_offset: u64, chunk_len: u64) -> Option<u32> {
    let block_size = u64::from(BITSET_BLOCK_SIZE);
    if file_size == 0 || aligned_offset % block_size != 0 {
        return None;
    }
    let is_full_block = chunk_len == block_size;
    let is_final_partial = chunk_len > 0
        && chunk_len < block_size
        && aligned_offset.saturating_add(chunk_len) == file_size;
    if !is_full_block && !is_final_partial {
        return None;
    }
    u32::try_from(aligned_offset / block_size).ok()
}

struct Inner {
    disk: DiskCacheBackend,
    cache_dir: PathBuf,
    cache_max_bytes: u64,
    api_id: i32,
    api_hash: String,
    bot_tokens: Vec<String>,
    session_dir: PathBuf,
    broker_url: String,
    http_client: reqwest::Client,
    clients: AsyncRwLock<Vec<(usize, Client)>>,
    rr_cursor: AtomicUsize,
    doc_cache: SyncRwLock<HashMap<(usize, i64, i64), Arc<CachedDocument>>>,
    file_refs_cache: Arc<SyncRwLock<FileRefsCache>>,
    authed_dcs: SyncMutex<HashMap<(usize, i32), Arc<OnceCell<()>>>>,
    bot_cooldowns: SyncMutex<HashMap<(usize, i64, i64), Instant>>,
    in_flight_chunks: SyncMutex<HashMap<ChunkKey, watch::Receiver<Option<Result<Bytes, BackendError>>>>>,
    active_hedges: AtomicUsize,
    chunk_cache: SyncMutex<ChunkCache>,
    sparse_cache: SyncRwLock<HashMap<(i64, i64), Arc<SparseEntry>>>,
    sparse_locks: SyncMutex<HashMap<(i64, i64), Arc<AsyncMutex<()>>>>,
    seek_cache: SyncRwLock<HashMap<(i64, i64), Arc<SeekIndex>>>,
    disk_writer: SyncMutex<Option<mpsc::Sender<DiskWriteJob>>>,
}

impl Inner {
    fn data_path(&self, chat_id: i64, msg_id: i64) -> PathBuf {
        self.cache_dir.join(format!("{chat_id}_{msg_id}"))
    }

    fn idx_path(&self, chat_id: i64, msg_id: i64) -> PathBuf {
        self.cache_dir.join(format!("{chat_id}_{msg_id}.tgspidx"))
    }

    fn seek_path(&self, chat_id: i64, msg_id: i64) -> PathBuf {
        self.cache_dir.join(format!("{chat_id}_{msg_id}.tgseek"))
    }

    fn get_disk_writer(&self) -> mpsc::Sender<DiskWriteJob> {
        let mut guard = self.disk_writer.lock();
        if let Some(ref tx) = *guard {
            if !tx.is_closed() {
                return tx.clone();
            }
        }
        let (tx, mut rx) = mpsc::channel::<DiskWriteJob>(DISK_WRITER_QUEUE_CAP);
        tokio::spawn(async move {
            while let Some(job) = rx.recv().await {
                if job.entry.bitset.is_block_cached(job.block_idx) {
                    continue;
                }
                let file = Arc::clone(&job.entry.file);
                let bytes = job.bytes;
                let offset = job.aligned_offset;
                let write_res = tokio::task::spawn_blocking(move || {
                    write_all_at_portable(&file, offset, &bytes)
                })
                .await;
                match write_res {
                    Ok(Ok(())) => {
                        // Strictly write-before-set_block (zero-hole safety).
                        job.entry.bitset.set_block(job.block_idx);
                    }
                    Ok(Err(err)) => {
                        tracing::warn!(
                            chat_id = job.chat_id,
                            msg_id = job.msg_id,
                            block_idx = job.block_idx,
                            error = %err,
                            "failed to write sparse cache block; bit left unset"
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            chat_id = job.chat_id,
                            msg_id = job.msg_id,
                            block_idx = job.block_idx,
                            error = %err,
                            "sparse cache write task panicked; bit left unset"
                        );
                    }
                }
            }
        });
        *guard = Some(tx.clone());
        tx
    }

    fn enqueue_persist_block(
        &self,
        chat_id: i64,
        msg_id: i64,
        entry: &Arc<SparseEntry>,
        aligned_offset: u64,
        bytes: Bytes,
    ) {
        let Some(block_idx) = block_is_persistable(entry.file_size, aligned_offset, bytes.len() as u64)
        else {
            return;
        };
        if entry.bitset.is_block_cached(block_idx) {
            return;
        }
        let tx = self.get_disk_writer();
        let job = DiskWriteJob {
            chat_id,
            msg_id,
            entry: Arc::clone(entry),
            block_idx,
            aligned_offset,
            bytes,
        };
        if tx.try_send(job).is_err() {
            tracing::debug!(
                chat_id,
                msg_id,
                block_idx,
                "async disk writer queue full; skipping write-through for block"
            );
        }
    }

    async fn persist_block_sync(
        &self,
        chat_id: i64,
        msg_id: i64,
        entry: &Arc<SparseEntry>,
        aligned_offset: u64,
        bytes: Bytes,
    ) {
        let Some(block_idx) = block_is_persistable(entry.file_size, aligned_offset, bytes.len() as u64)
        else {
            return;
        };
        if entry.bitset.is_block_cached(block_idx) {
            return;
        }
        let file = Arc::clone(&entry.file);
        let write_res =
            tokio::task::spawn_blocking(move || write_all_at_portable(&file, aligned_offset, &bytes))
                .await;
        match write_res {
            Ok(Ok(())) => {
                entry.bitset.set_block(block_idx);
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

    async fn open_or_create_sparse_entry(
        &self,
        chat_id: i64,
        msg_id: i64,
        file_size: u64,
    ) -> Option<Arc<SparseEntry>> {
        if file_size == 0 {
            return None;
        }
        let key = (chat_id, msg_id);
        {
            let guard = self.sparse_cache.read();
            if let Some(entry) = guard.get(&key) {
                if entry.file_size == file_size {
                    return Some(Arc::clone(entry));
                }
            }
        }

        // Per-key async mutex serializes initialization for this (chat_id, msg_id) only,
        // preventing concurrent misses from wiping a live `.tgspidx`.
        let key_lock = {
            let mut locks = self.sparse_locks.lock();
            Arc::clone(
                locks
                    .entry(key)
                    .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
            )
        };
        let _init_guard = key_lock.lock().await;

        {
            let guard = self.sparse_cache.read();
            if let Some(entry) = guard.get(&key) {
                if entry.file_size == file_size {
                    return Some(Arc::clone(entry));
                }
            }
        }

        let cache_dir = self.cache_dir.clone();
        let data_path = self.data_path(chat_id, msg_id);
        let idx_path = self.idx_path(chat_id, msg_id);
        let max_bytes = self.cache_max_bytes;

        let result = tokio::task::spawn_blocking(
            move || -> Result<(SparseEntry, Vec<(i64, i64)>), String> {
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
                    let _ = std::fs::remove_file(&idx_path);
                }

                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&data_path)
                    .map_err(|e| format!("failed to reopen sparse data file: {e}"))?;

                let bitset = ExtentBitset::create_or_open(&idx_path, file_size, BITSET_BLOCK_SIZE)
                    .map_err(|e| format!("failed to create/open extent bitset: {e}"))?;

                Ok((
                    SparseEntry {
                        bitset: Arc::new(bitset),
                        file: Arc::new(file),
                        file_size,
                    },
                    evicted,
                ))
            },
        )
        .await;

        match result {
            Ok(Ok((entry, evicted))) => {
                let entry = Arc::new(entry);
                {
                    let mut guard = self.sparse_cache.write();
                    for ev in &evicted {
                        guard.remove(ev);
                    }
                    guard.insert(key, Arc::clone(&entry));
                }
                if !evicted.is_empty() {
                    let mut seek_guard = self.seek_cache.write();
                    for ev in &evicted {
                        seek_guard.remove(ev);
                    }
                }
                Some(entry)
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

    fn mark_bot_cooldown(&self, bot_idx: usize, chat_id: i64, msg_id: i64, channel_wide: bool) {
        let now = Instant::now();
        let expiry = now + BOT_NEGATIVE_COOLDOWN;
        let mut guard = self.bot_cooldowns.lock();
        if guard.len() > 64 {
            guard.retain(|_, exp| *exp > now);
        }
        guard.insert((bot_idx, chat_id, msg_id), expiry);
        if channel_wide {
            guard.insert((bot_idx, chat_id, 0), expiry);
        }
    }

    fn is_bot_in_cooldown(&self, bot_idx: usize, chat_id: i64, msg_id: i64) -> bool {
        let now = Instant::now();
        let mut guard = self.bot_cooldowns.lock();
        let mut cooled = false;
        if let Some(exp) = guard.get(&(bot_idx, chat_id, msg_id)) {
            if *exp > now {
                cooled = true;
            } else {
                guard.remove(&(bot_idx, chat_id, msg_id));
            }
        }
        if !cooled {
            if let Some(exp) = guard.get(&(bot_idx, chat_id, 0)) {
                if *exp > now {
                    cooled = true;
                } else {
                    guard.remove(&(bot_idx, chat_id, 0));
                }
            }
        }
        cooled
    }

    async fn candidate_clients_for(
        &self,
        chat_id: i64,
        msg_id: i64,
        preferred_bot_idx: Option<usize>,
    ) -> Result<Vec<(usize, Client)>, BackendError> {
        let clients = self.ensure_clients().await?;
        let n = clients.len();
        if n == 0 {
            return Err(BackendError::Unavailable);
        }
        let start_pos = match preferred_bot_idx {
            Some(target) => clients.iter().position(|(idx, _)| *idx == target).unwrap_or(0),
            None => self.rr_cursor.fetch_add(1, Ordering::Relaxed) % n,
        };

        let mut healthy = Vec::with_capacity(n);
        let mut cooled = Vec::new();
        for offset in 0..n {
            let pair = &clients[(start_pos + offset) % n];
            if self.is_bot_in_cooldown(pair.0, chat_id, msg_id) {
                cooled.push(pair.clone());
            } else {
                healthy.push(pair.clone());
            }
        }
        if healthy.is_empty() {
            Ok(cooled)
        } else {
            Ok(healthy)
        }
    }

    async fn healthy_clients_for_striping(
        &self,
        chat_id: i64,
        msg_id: i64,
        preferred_bot_idx: usize,
    ) -> Vec<(usize, Client)> {
        let clients = self.clients.read().await;
        let n = clients.len();
        if n == 0 {
            return Vec::new();
        }
        let start_pos = clients
            .iter()
            .position(|(idx, _)| *idx == preferred_bot_idx)
            .unwrap_or(0);
        let mut healthy = Vec::with_capacity(n);
        for offset in 0..n {
            let pair = &clients[(start_pos + offset) % n];
            if !self.is_bot_in_cooldown(pair.0, chat_id, msg_id) {
                healthy.push(pair.clone());
            }
        }
        if healthy.is_empty() {
            vec![clients[start_pos].clone()]
        } else {
            healthy
        }
    }

    async fn pick_alternate_client_for(
        &self,
        avoid_bots: &[usize],
        chat_id: i64,
        msg_id: i64,
    ) -> Option<(usize, Client)> {
        let clients = self.clients.read().await;
        if clients.len() < 2 {
            return None;
        }
        clients
            .iter()
            .find(|(idx, _)| {
                !avoid_bots.contains(idx) && !self.is_bot_in_cooldown(*idx, chat_id, msg_id)
            })
            .cloned()
    }

    async fn next_failover_target(
        &self,
        tried_bots: &mut Vec<usize>,
        stream_ref: &StreamRef,
    ) -> Option<(usize, Client, Arc<CachedDocument>)> {
        while let Some((alt_idx, alt_client)) = self
            .pick_alternate_client_for(tried_bots, stream_ref.chat_id, stream_ref.msg_id)
            .await
        {
            tried_bots.push(alt_idx);
            match self.resolve_document(alt_idx, &alt_client, stream_ref).await {
                Ok(alt_doc) => {
                    if let Some(dc_id) =
                        alt_doc.dc_id.map(i32::from).filter(|dc| (1..=5).contains(dc))
                    {
                        let _ = self.ensure_dc_auth(alt_idx, &alt_client, dc_id).await;
                    }
                    return Some((alt_idx, alt_client, alt_doc));
                }
                Err(err) => {
                    if is_failover_backend_error(&err) {
                        let channel_wide = match &err {
                            BackendError::Upstream(msg) => is_channel_level_miss_msg(msg),
                            _ => false,
                        };
                        self.mark_bot_cooldown(
                            alt_idx,
                            stream_ref.chat_id,
                            stream_ref.msg_id,
                            channel_wide,
                        );
                    }
                    tracing::warn!(
                        alt_bot = alt_idx,
                        chat_id = stream_ref.chat_id,
                        msg_id = stream_ref.msg_id,
                        error = %err,
                        "alternate bot resolve_document failed during failover; trying next"
                    );
                }
            }
        }
        None
    }

    async fn resolve_document_with_failover(
        &self,
        stream_ref: &StreamRef,
        preferred_bot_idx: Option<usize>,
    ) -> Result<(usize, Client, Arc<CachedDocument>), BackendError> {
        let candidates = self
            .candidate_clients_for(stream_ref.chat_id, stream_ref.msg_id, preferred_bot_idx)
            .await?;

        let mut last_err: Option<BackendError> = None;
        for (bot_idx, client) in candidates {
            match self.resolve_document(bot_idx, &client, stream_ref).await {
                Ok(doc) => return Ok((bot_idx, client, doc)),
                Err(err) => {
                    if is_failover_backend_error(&err) {
                        let channel_wide = match &err {
                            BackendError::Upstream(msg) => is_channel_level_miss_msg(msg),
                            _ => false,
                        };
                        self.mark_bot_cooldown(
                            bot_idx,
                            stream_ref.chat_id,
                            stream_ref.msg_id,
                            channel_wide,
                        );
                        tracing::warn!(
                            bot_idx,
                            chat_id = stream_ref.chat_id,
                            msg_id = stream_ref.msg_id,
                            channel_wide,
                            error = %err,
                            "resolve_document failed on bot; failing over to next healthy bot"
                        );
                        last_err = Some(err);
                        continue;
                    }
                    return Err(err);
                }
            }
        }

        Err(last_err.unwrap_or(BackendError::NotFound))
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

    async fn load_from_file_refs_json(
        &self,
        bot_idx: usize,
        chat_id: i64,
        msg_id: i64,
    ) -> Option<Arc<CachedDocument>> {
        let path = file_refs_path().clone();
        let cache = Arc::clone(&self.file_refs_cache);
        let lookup_key = format!("{bot_idx}:{chat_id}:{msg_id}");

        tokio::task::spawn_blocking(move || {
            let meta = std::fs::metadata(&path).ok()?;
            let mtime = meta.modified().ok()?;
            let stamp = (mtime, meta.len());

            {
                let guard = cache.read();
                if guard.stamp == Some(stamp) {
                    return guard.entries.get(&lookup_key).cloned();
                }
            }

            let raw = std::fs::read_to_string(&path).ok()?;
            let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
            let obj = val.as_object()?;
            let mut entries = HashMap::with_capacity(obj.len());
            for (k, v) in obj {
                if let Some(doc) = Self::parse_cached_document_json(v) {
                    entries.insert(k.clone(), Arc::new(doc));
                }
            }
            let found = entries.get(&lookup_key).cloned();
            let mut guard = cache.write();
            guard.stamp = Some(stamp);
            guard.entries = entries;
            found
        })
        .await
        .ok()
        .flatten()
    }

    async fn fetch_from_broker(
        &self,
        bot_idx: usize,
        chat_id: i64,
        msg_id: i64,
        force_refresh: bool,
    ) -> Result<Arc<CachedDocument>, BackendError> {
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

        Self::parse_cached_document_json(&json)
            .map(Arc::new)
            .ok_or_else(|| {
                BackendError::Upstream("file-ref broker JSON missing required fields".to_string())
            })
    }

    async fn resolve_document(
        &self,
        bot_idx: usize,
        client: &Client,
        stream_ref: &StreamRef,
    ) -> Result<Arc<CachedDocument>, BackendError> {
        let key = (bot_idx, stream_ref.chat_id, stream_ref.msg_id);
        {
            let guard = self.doc_cache.read();
            if let Some(doc) = guard.get(&key) {
                return Ok(Arc::clone(doc));
            }
        }

        if let Some(doc) = self
            .load_from_file_refs_json(bot_idx, stream_ref.chat_id, stream_ref.msg_id)
            .await
        {
            tracing::info!(
                bot_idx,
                chat_id = stream_ref.chat_id,
                msg_id = stream_ref.msg_id,
                file_size = doc.file_size,
                dc_id = ?doc.dc_id,
                "resolved document from cached file_refs.json"
            );
            self.doc_cache.write().insert(key, Arc::clone(&doc));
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
                self.doc_cache.write().insert(key, Arc::clone(&doc));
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

        let channel_id =
            Self::channel_id_from_chat_id(stream_ref.chat_id).ok_or(BackendError::NotFound)?;
        let msg_id = i32::try_from(stream_ref.msg_id).map_err(|_| BackendError::NotFound)?;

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
                Some(Arc::new(CachedDocument {
                    file_size,
                    mime_type: d.mime_type,
                    file_name,
                    dc_id: u8::try_from(d.dc_id).ok(),
                    id: d.id,
                    access_hash: d.access_hash,
                    file_reference: d.file_reference,
                }))
            })
            .ok_or(BackendError::NotFound)?;

        self.doc_cache.write().insert(key, Arc::clone(&doc));
        Ok(doc)
    }

    async fn ensure_dc_auth(
        &self,
        bot_idx: usize,
        client: &Client,
        dc_id: i32,
    ) -> Result<(), BackendError> {
        let cell = {
            let mut guard = self.authed_dcs.lock();
            Arc::clone(
                guard
                    .entry((bot_idx, dc_id))
                    .or_insert_with(|| Arc::new(OnceCell::new())),
            )
        };
        let client = client.clone();
        cell.get_or_try_init(|| async move {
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
            tracing::info!(bot_idx, dc_id, "foreign media DC authorized");
            Ok(())
        })
        .await?;
        Ok(())
    }

    async fn invoke_get_file(
        client: &Client,
        doc: &CachedDocument,
        aligned_offset: u64,
        chunk_limit: u64,
    ) -> Result<Bytes, String> {
        let offset_i64 =
            i64::try_from(aligned_offset).map_err(|_| "offset exceeds i64".to_string())?;
        let limit_i32 =
            i32::try_from(chunk_limit).map_err(|_| "chunk limit exceeds i32".to_string())?;
        let req = tl::functions::upload::GetFile {
            precise: true,
            cdn_supported: false,
            location: tl::enums::InputFileLocation::InputDocumentFileLocation(
                tl::types::InputDocumentFileLocation {
                    id: doc.id,
                    access_hash: doc.access_hash,
                    file_reference: doc.file_reference.clone(),
                    thumb_size: String::new(),
                },
            ),
            offset: offset_i64,
            limit: limit_i32,
        };
        let dc = doc.dc_id.map(i32::from).filter(|x| (1..=5).contains(x));
        let resp = match dc {
            Some(dc_id) => client.invoke_in_dc(dc_id, &req).await,
            None => client.invoke(&req).await,
        };
        match resp {
            Ok(tl::enums::upload::File::File(file)) => Ok(Bytes::from(file.bytes)),
            Ok(tl::enums::upload::File::CdnRedirect(_)) => {
                Err("telegram CDN redirect unsupported".to_string())
            }
            Err(e) => Err(e.to_string()),
        }
    }

    async fn try_read_cached_block(
        &self,
        stream_ref: &StreamRef,
        file_size: u64,
        sparse_opt: Option<&Arc<SparseEntry>>,
        aligned_offset: u64,
    ) -> Option<Bytes> {
        let block_size = u64::from(BITSET_BLOCK_SIZE);
        let chunk_key = (stream_ref.chat_id, stream_ref.msg_id, aligned_offset);

        // 1. RAM LRU hit.
        if let Some(cached) = self.chunk_cache.lock().get(&chunk_key) {
            return Some(cached);
        }

        // 2. Sparse NVMe hit (`pread`, zero open/seek/close).
        if let Some(entry) = sparse_opt {
            if let Ok(block_idx) = u32::try_from(aligned_offset / block_size) {
                if entry.bitset.is_block_cached(block_idx) {
                    let expected = file_size
                        .saturating_sub(aligned_offset)
                        .min(block_size) as usize;
                    if expected > 0 {
                        let file = Arc::clone(&entry.file);
                        let read_res =
                            tokio::task::spawn_blocking(move || -> std::io::Result<Bytes> {
                                let mut buf = vec![0u8; expected];
                                read_exact_at_portable(&file, aligned_offset, &mut buf)?;
                                Ok(Bytes::from(buf))
                            })
                            .await;
                        match read_res {
                            Ok(Ok(bytes)) => {
                                self.chunk_cache.lock().insert(chunk_key, bytes.clone());
                                return Some(bytes);
                            }
                            Ok(Err(err)) => {
                                tracing::warn!(
                                    chat_id = stream_ref.chat_id,
                                    msg_id = stream_ref.msg_id,
                                    block_idx,
                                    error = %err,
                                    "sparse cache pread failed; falling back to MTProto"
                                );
                            }
                            Err(err) => {
                                tracing::warn!(
                                    chat_id = stream_ref.chat_id,
                                    msg_id = stream_ref.msg_id,
                                    block_idx,
                                    error = %err,
                                    "sparse cache pread task panicked; falling back to MTProto"
                                );
                            }
                        }
                    }
                }
            }
        }

        None
    }

    async fn fetch_block_with_failover(
        self: &Arc<Self>,
        mut bot_idx: usize,
        mut client: Client,
        stream_ref: &StreamRef,
        mut doc: Arc<CachedDocument>,
        aligned_offset: u64,
        chunk_limit: u64,
        initial_avoid: &[usize],
    ) -> Result<Bytes, BackendError> {
        if let Some(dc_id) = doc.dc_id.map(i32::from).filter(|dc| (1..=5).contains(dc)) {
            if let Err(err) = self.ensure_dc_auth(bot_idx, &client, dc_id).await {
                tracing::warn!(
                    bot_idx,
                    dc_id,
                    error = %err,
                    "ensure_dc_auth returned error; continuing"
                );
            }
        }

        let mut tried_bots = Vec::with_capacity(initial_avoid.len() + 2);
        tried_bots.extend_from_slice(initial_avoid);
        if !tried_bots.contains(&bot_idx) {
            tried_bots.push(bot_idx);
        }
        let mut refreshed_once = false;
        let mut flood_waited_once = false;

        loop {
            match Self::invoke_get_file(&client, &doc, aligned_offset, chunk_limit).await {
                Ok(bytes) => return Ok(bytes),
                Err(msg) => {
                    if !refreshed_once && msg.contains("FILE_REFERENCE_EXPIRED") {
                        refreshed_once = true;
                        tracing::info!(
                            bot_idx,
                            chat_id = stream_ref.chat_id,
                            msg_id = stream_ref.msg_id,
                            "FILE_REFERENCE_EXPIRED; refreshing from broker"
                        );
                        match self
                            .fetch_from_broker(
                                bot_idx,
                                stream_ref.chat_id,
                                stream_ref.msg_id,
                                true,
                            )
                            .await
                        {
                            Ok(fresh) => {
                                self.doc_cache.write().insert(
                                    (bot_idx, stream_ref.chat_id, stream_ref.msg_id),
                                    Arc::clone(&fresh),
                                );
                                doc = fresh;
                                continue;
                            }
                            Err(broker_err) => {
                                self.mark_bot_cooldown(
                                    bot_idx,
                                    stream_ref.chat_id,
                                    stream_ref.msg_id,
                                    false,
                                );
                                tracing::warn!(
                                    bot_idx,
                                    chat_id = stream_ref.chat_id,
                                    msg_id = stream_ref.msg_id,
                                    error = %broker_err,
                                    "broker refresh failed after FILE_REFERENCE_EXPIRED; failing over"
                                );
                                if let Some((alt_idx, alt_client, alt_doc)) = self
                                    .next_failover_target(&mut tried_bots, stream_ref)
                                    .await
                                {
                                    bot_idx = alt_idx;
                                    client = alt_client;
                                    doc = alt_doc;
                                    refreshed_once = false;
                                    continue;
                                }
                                return Err(broker_err);
                            }
                        }
                    }

                    if is_failover_error_msg(&msg) {
                        let channel_wide = is_channel_level_miss_msg(&msg);
                        self.mark_bot_cooldown(
                            bot_idx,
                            stream_ref.chat_id,
                            stream_ref.msg_id,
                            channel_wide,
                        );
                        tracing::warn!(
                            bot_idx,
                            chat_id = stream_ref.chat_id,
                            msg_id = stream_ref.msg_id,
                            channel_wide,
                            error = %msg,
                            "upload.getFile failed with failover error; trying next healthy bot"
                        );
                        if let Some((alt_idx, alt_client, alt_doc)) = self
                            .next_failover_target(&mut tried_bots, stream_ref)
                            .await
                        {
                            bot_idx = alt_idx;
                            client = alt_client;
                            doc = alt_doc;
                            refreshed_once = false;
                            continue;
                        }
                        return Err(BackendError::Upstream(format!(
                            "upload.getFile failed: {msg}"
                        )));
                    }

                    if let Some(wait_secs) = parse_flood_wait_secs(&msg) {
                        tracing::warn!(
                            bot_idx,
                            wait_secs,
                            chat_id = stream_ref.chat_id,
                            msg_id = stream_ref.msg_id,
                            "FLOOD_WAIT encountered on upload.getFile; failing over"
                        );
                        if let Some((alt_idx, alt_client, alt_doc)) = self
                            .next_failover_target(&mut tried_bots, stream_ref)
                            .await
                        {
                            bot_idx = alt_idx;
                            client = alt_client;
                            doc = alt_doc;
                            refreshed_once = false;
                            continue;
                        }
                        if !flood_waited_once && wait_secs > 0 {
                            flood_waited_once = true;
                            tokio::time::sleep(Duration::from_secs(wait_secs.min(5))).await;
                            continue;
                        }
                    }

                    return Err(BackendError::Upstream(format!(
                        "upload.getFile failed: {msg}"
                    )));
                }
            }
        }
    }

    async fn fetch_aligned_block_hedged(
        self: &Arc<Self>,
        bot_idx: usize,
        client: Client,
        stream_ref: &StreamRef,
        doc: Arc<CachedDocument>,
        aligned_offset: u64,
        chunk_limit: u64,
    ) -> Result<Bytes, BackendError> {
        let primary_inner = Arc::clone(self);
        let primary_sref = stream_ref.clone();
        let primary_doc = Arc::clone(&doc);
        let primary_client = client.clone();

        let mut primary = AbortOnDrop(tokio::spawn(async move {
            primary_inner
                .fetch_block_with_failover(
                    bot_idx,
                    primary_client,
                    &primary_sref,
                    primary_doc,
                    aligned_offset,
                    chunk_limit,
                    &[],
                )
                .await
        }));

        // Fast hits (<< HEDGE_DELAY) return immediately with zero hedge overhead.
        tokio::select! {
            res = &mut primary.0 => {
                return res.map_err(|e| BackendError::Upstream(format!("chunk fetch task panicked: {e}")))?;
            }
            () = tokio::time::sleep(HEDGE_DELAY) => {}
        }

        let Some(permit) = HedgePermit::try_acquire(&self.active_hedges) else {
            return primary
                .0
                .await
                .map_err(|e| BackendError::Upstream(format!("chunk fetch task panicked: {e}")))?;
        };
        let Some((alt_idx, alt_client)) = self
            .pick_alternate_client_for(&[bot_idx], stream_ref.chat_id, stream_ref.msg_id)
            .await
        else {
            drop(permit);
            return primary
                .0
                .await
                .map_err(|e| BackendError::Upstream(format!("chunk fetch task panicked: {e}")))?;
        };

        tracing::debug!(
            primary_bot = bot_idx,
            hedge_bot = alt_idx,
            chat_id = stream_ref.chat_id,
            msg_id = stream_ref.msg_id,
            aligned_offset,
            delay_ms = HEDGE_DELAY.as_millis() as u64,
            "slow chunk fetch; firing hedged retry on alternate healthy bot"
        );

        let hedge_inner = Arc::clone(self);
        let hedge_sref = stream_ref.clone();
        let mut hedge = AbortOnDrop(tokio::spawn(async move {
            let alt_doc = hedge_inner
                .resolve_document(alt_idx, &alt_client, &hedge_sref)
                .await?;
            hedge_inner
                .fetch_block_with_failover(
                    alt_idx,
                    alt_client,
                    &hedge_sref,
                    alt_doc,
                    aligned_offset,
                    chunk_limit,
                    &[bot_idx],
                )
                .await
        }));

        let result = tokio::select! {
            res = &mut primary.0 => {
                match res {
                    Ok(Ok(bytes)) => Ok(bytes),
                    Ok(Err(primary_err)) => {
                        tracing::debug!(
                            primary_bot = bot_idx,
                            hedge_bot = alt_idx,
                            error = %primary_err,
                            "primary chunk fetch failed after hedge started; awaiting hedge"
                        );
                        hedge
                            .0
                            .await
                            .map_err(|e| BackendError::Upstream(format!("hedge chunk task panicked: {e}")))?
                            .or(Err(primary_err))
                    }
                    Err(join_err) => {
                        hedge
                            .0
                            .await
                            .map_err(|_| BackendError::Upstream(format!("chunk fetch task panicked: {join_err}")))?
                    }
                }
            }
            res = &mut hedge.0 => {
                match res {
                    Ok(Ok(bytes)) => Ok(bytes),
                    Ok(Err(hedge_err)) => {
                        tracing::debug!(
                            primary_bot = bot_idx,
                            hedge_bot = alt_idx,
                            error = %hedge_err,
                            "hedge chunk fetch failed; awaiting primary"
                        );
                        primary
                            .0
                            .await
                            .map_err(|e| BackendError::Upstream(format!("chunk fetch task panicked: {e}")))?
                    }
                    Err(_) => {
                        primary
                            .0
                            .await
                            .map_err(|e| BackendError::Upstream(format!("chunk fetch task panicked: {e}")))?
                    }
                }
            }
        };

        // Dropping `primary`, `hedge`, and `permit` aborts any still-running loser and releases
        // the hedge slot.
        drop(permit);
        result
    }

    /// Fetch a single aligned 512 KiB block from RAM LRU, sparse NVMe (`pread`), or MTProto.
    ///
    /// Coalesces concurrent uncached requests for the same `(chat_id, msg_id, aligned_offset)`
    /// via `in_flight_chunks`, retries slow fetches with a hedged call on a second healthy bot,
    /// handles `FILE_REFERENCE_EXPIRED` / `FLOOD_WAIT_X` / `stream not found` / `CHANNEL_INVALID`
    /// / `MSG_ID_INVALID` failover across healthy bots.
    #[allow(clippy::too_many_arguments)]
    async fn fetch_aligned_block(
        self: &Arc<Self>,
        bot_idx: usize,
        client: Client,
        stream_ref: &StreamRef,
        doc: Arc<CachedDocument>,
        sparse_opt: Option<&Arc<SparseEntry>>,
        aligned_offset: u64,
        sync_persist: bool,
    ) -> Result<Bytes, BackendError> {
        let chunk_key = (stream_ref.chat_id, stream_ref.msg_id, aligned_offset);

        loop {
            // 1-2. Fast path: RAM LRU or sparse NVMe hit.
            if let Some(bytes) = self
                .try_read_cached_block(stream_ref, doc.file_size, sparse_opt, aligned_offset)
                .await
            {
                return Ok(bytes);
            }

            // 3. Single-flight coalescing for concurrent uncached requests.
            enum SingleFlight {
                Leader(watch::Sender<Option<Result<Bytes, BackendError>>>),
                Follower(watch::Receiver<Option<Result<Bytes, BackendError>>>),
            }

            let slot = {
                let mut map = self.in_flight_chunks.lock();
                if let Some(existing_rx) = map.get(&chunk_key) {
                    SingleFlight::Follower(existing_rx.clone())
                } else {
                    let (tx, rx) = watch::channel(None);
                    map.insert(chunk_key, rx);
                    SingleFlight::Leader(tx)
                }
            };

            match slot {
                SingleFlight::Leader(tx) => {
                    // Guard guarantees map cleanup on completion, cancellation, or panic.
                    let guard = InFlightGuard {
                        inner: Arc::clone(self),
                        key: chunk_key,
                        tx: Some(tx),
                    };
                    let bytes_until_mib =
                        MTPROTO_BOUNDARY_BYTES - (aligned_offset % MTPROTO_BOUNDARY_BYTES);
                    let chunk_limit = MTPROTO_MAX_CHUNK_BYTES.min(bytes_until_mib);
                    let result = self
                        .fetch_aligned_block_hedged(
                            bot_idx,
                            client,
                            stream_ref,
                            doc,
                            aligned_offset,
                            chunk_limit,
                        )
                        .await;
                    if let Ok(ref bytes) = result {
                        self.chunk_cache.lock().insert(chunk_key, bytes.clone());
                        if let Some(entry) = sparse_opt {
                            if sync_persist {
                                self.persist_block_sync(
                                    stream_ref.chat_id,
                                    stream_ref.msg_id,
                                    entry,
                                    aligned_offset,
                                    bytes.clone(),
                                )
                                .await;
                            } else {
                                self.enqueue_persist_block(
                                    stream_ref.chat_id,
                                    stream_ref.msg_id,
                                    entry,
                                    aligned_offset,
                                    bytes.clone(),
                                );
                            }
                        }
                    }
                    guard.finish(result.clone());
                    return result;
                }
                SingleFlight::Follower(rx) => {
                    // If leader was cancelled before producing a result, loop and retry.
                    if let Some(result) = wait_for_in_flight(rx).await {
                        return result;
                    }
                }
            }
        }
    }

    /// Fetch an aligned 512 KiB block using `preferred_bot_idx` (for cross-bot striping), falling
    /// back to `(fallback_bot_idx, fallback_client, fallback_doc)` if the striped bot cannot
    /// resolve the document. Checks RAM LRU and sparse NVMe before calling `resolve_document`.
    #[allow(clippy::too_many_arguments)]
    async fn fetch_block_striped(
        self: &Arc<Self>,
        preferred_bot_idx: usize,
        preferred_client: Client,
        fallback_bot_idx: usize,
        fallback_client: Client,
        fallback_doc: Arc<CachedDocument>,
        stream_ref: &StreamRef,
        sparse_opt: Option<&Arc<SparseEntry>>,
        aligned_offset: u64,
        sync_persist: bool,
    ) -> Result<Bytes, BackendError> {
        if preferred_bot_idx == fallback_bot_idx {
            return self
                .fetch_aligned_block(
                    fallback_bot_idx,
                    fallback_client,
                    stream_ref,
                    fallback_doc,
                    sparse_opt,
                    aligned_offset,
                    sync_persist,
                )
                .await;
        }

        if let Some(bytes) = self
            .try_read_cached_block(stream_ref, fallback_doc.file_size, sparse_opt, aligned_offset)
            .await
        {
            return Ok(bytes);
        }

        match self
            .resolve_document(preferred_bot_idx, &preferred_client, stream_ref)
            .await
        {
            Ok(pref_doc) => {
                self.fetch_aligned_block(
                    preferred_bot_idx,
                    preferred_client,
                    stream_ref,
                    pref_doc,
                    sparse_opt,
                    aligned_offset,
                    sync_persist,
                )
                .await
            }
            Err(err) => {
                if is_failover_backend_error(&err) {
                    let channel_wide = match &err {
                        BackendError::Upstream(msg) => is_channel_level_miss_msg(msg),
                        _ => false,
                    };
                    self.mark_bot_cooldown(
                        preferred_bot_idx,
                        stream_ref.chat_id,
                        stream_ref.msg_id,
                        channel_wide,
                    );
                }
                tracing::debug!(
                    preferred_bot = preferred_bot_idx,
                    fallback_bot = fallback_bot_idx,
                    chat_id = stream_ref.chat_id,
                    msg_id = stream_ref.msg_id,
                    error = %err,
                    "striped bot could not resolve document; falling back to primary bot"
                );
                self.fetch_aligned_block(
                    fallback_bot_idx,
                    fallback_client,
                    stream_ref,
                    fallback_doc,
                    sparse_opt,
                    aligned_offset,
                    sync_persist,
                )
                .await
            }
        }
    }

    /// Non-blocking bidirectional pre-warm around the stream end cursor:
    /// `-4 MiB` behind `cursor` and `+12 MiB` ahead of `cursor`, capped to 2 concurrent calls.
    fn spawn_bidirectional_prewarm(
        self: &Arc<Self>,
        bot_idx: usize,
        client: Client,
        stream_ref: StreamRef,
        doc: Arc<CachedDocument>,
        entry: Arc<SparseEntry>,
        cursor: u64,
    ) {
        if entry.file_size == 0 {
            return;
        }
        let block_size = u64::from(BITSET_BLOCK_SIZE);
        let max_block = (entry.file_size - 1) / block_size;
        let behind_start = cursor.saturating_sub(BIDIR_PREWARM_BEHIND_BYTES) / block_size;
        let ahead_end = cursor
            .saturating_add(BIDIR_PREWARM_AHEAD_BYTES)
            .min(entry.file_size - 1)
            / block_size;
        let mut blocks_to_warm: Vec<u64> = Vec::new();
        for b in behind_start..=ahead_end.min(max_block) {
            let Ok(b_u32) = u32::try_from(b) else {
                continue;
            };
            if !entry.bitset.is_block_cached(b_u32) {
                blocks_to_warm.push(b);
            }
        }
        if blocks_to_warm.is_empty() {
            return;
        }

        let inner = Arc::clone(self);
        tokio::spawn(async move {
            let mut set = tokio::task::JoinSet::new();
            let mut iter = blocks_to_warm.into_iter();
            loop {
                while set.len() < BIDIR_PREWARM_CONCURRENCY {
                    let Some(block) = iter.next() else {
                        break;
                    };
                    let inner_c = Arc::clone(&inner);
                    let client_c = client.clone();
                    let sref_c = stream_ref.clone();
                    let doc_c = Arc::clone(&doc);
                    let entry_c = Arc::clone(&entry);
                    let aligned_offset = block * block_size;
                    set.spawn(async move {
                        let _ = inner_c
                            .fetch_aligned_block(
                                bot_idx,
                                client_c,
                                &sref_c,
                                doc_c,
                                Some(&entry_c),
                                aligned_offset,
                                false,
                            )
                            .await;
                    });
                }
                if set.join_next().await.is_none() {
                    break;
                }
            }
        });
    }

    async fn fetch_range_mtproto(
        self: &Arc<Self>,
        bot_idx: usize,
        client: &Client,
        stream_ref: &StreamRef,
        doc: Arc<CachedDocument>,
        range: ByteRange,
    ) -> Result<Bytes, BackendError> {
        if doc.file_size == 0 || range.start >= doc.file_size || range.end >= doc.file_size {
            return Err(BackendError::RangeNotSatisfiable);
        }

        let total_len = usize::try_from(range.end - range.start + 1)
            .map_err(|_| BackendError::RangeNotSatisfiable)?;

        struct ChunkPlan {
            idx: usize,
            aligned_offset: u64,
            slice_start: usize,
            slice_len: usize,
        }
        let block_size = u64::from(BITSET_BLOCK_SIZE);
        let mut plans: Vec<ChunkPlan> = Vec::new();
        let mut cursor = range.start;
        while cursor <= range.end {
            let aligned_offset = (cursor / block_size) * block_size;
            let slice_start = usize::try_from(cursor - aligned_offset)
                .map_err(|_| BackendError::RangeNotSatisfiable)?;
            let max_in_chunk = (block_size as usize).saturating_sub(slice_start);
            let remaining = usize::try_from(range.end - cursor + 1)
                .map_err(|_| BackendError::RangeNotSatisfiable)?;
            let slice_len = remaining.min(max_in_chunk);
            if slice_len == 0 {
                return Err(BackendError::Upstream("zero-length chunk plan".to_string()));
            }
            plans.push(ChunkPlan {
                idx: plans.len(),
                aligned_offset,
                slice_start,
                slice_len,
            });
            cursor += slice_len as u64;
        }

        let sparse_opt = self
            .open_or_create_sparse_entry(stream_ref.chat_id, stream_ref.msg_id, doc.file_size)
            .await;

        let stripe_bots = self
            .healthy_clients_for_striping(stream_ref.chat_id, stream_ref.msg_id, bot_idx)
            .await;
        let mut stripe_idx = 0usize;

        let mut results: Vec<Option<Bytes>> = vec![None; plans.len()];
        let mut batch_start = 0usize;
        while batch_start < plans.len() {
            let batch_end = (batch_start + MTPROTO_PARALLEL_CHUNKS).min(plans.len());
            let mut set = tokio::task::JoinSet::new();
            for p in &plans[batch_start..batch_end] {
                let inner_c = Arc::clone(self);
                let (chunk_bot_idx, chunk_client) = if stripe_bots.is_empty() {
                    (bot_idx, client.clone())
                } else {
                    let pair = &stripe_bots[stripe_idx % stripe_bots.len()];
                    stripe_idx = stripe_idx.wrapping_add(1);
                    pair.clone()
                };
                let fallback_client = client.clone();
                let sref_c = stream_ref.clone();
                let doc_c = Arc::clone(&doc);
                let sparse_c = sparse_opt.clone();
                let idx = p.idx;
                let aligned = p.aligned_offset;
                set.spawn(async move {
                    let res = inner_c
                        .fetch_block_striped(
                            chunk_bot_idx,
                            chunk_client,
                            bot_idx,
                            fallback_client,
                            doc_c,
                            &sref_c,
                            sparse_c.as_ref(),
                            aligned,
                            false,
                        )
                        .await;
                    (idx, res)
                });
            }
            while let Some(joined) = set.join_next().await {
                let (idx, res) = joined
                    .map_err(|e| BackendError::Upstream(format!("chunk task panicked: {e}")))?;
                results[idx] = Some(res?);
            }
            batch_start = batch_end;
        }

        let mut out = Vec::with_capacity(total_len);
        for p in &plans {
            let chunk = results[p.idx].as_ref().ok_or_else(|| {
                BackendError::Upstream("missing chunk after parallel fetch".to_string())
            })?;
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

    async fn read_or_fetch_window(
        self: &Arc<Self>,
        bot_idx: usize,
        client: &Client,
        stream_ref: &StreamRef,
        doc: &Arc<CachedDocument>,
        entry: &Arc<SparseEntry>,
        start: u64,
        end: u64,
    ) -> Result<Vec<u8>, BackendError> {
        if end < start || entry.file_size == 0 {
            return Ok(Vec::new());
        }
        let block_size = u64::from(BITSET_BLOCK_SIZE);
        let first_block = start / block_size;
        let last_block = end / block_size;
        let blocks: Vec<u64> = (first_block..=last_block).collect();
        let mut fetched: HashMap<u64, Bytes> = HashMap::with_capacity(blocks.len());

        let stripe_bots = self
            .healthy_clients_for_striping(stream_ref.chat_id, stream_ref.msg_id, bot_idx)
            .await;
        let mut stripe_idx = 0usize;

        let mut set = tokio::task::JoinSet::new();
        let mut iter = blocks.into_iter();
        loop {
            while set.len() < BIDIR_PREWARM_CONCURRENCY {
                let Some(block) = iter.next() else {
                    break;
                };
                let inner_c = Arc::clone(self);
                let (chunk_bot_idx, chunk_client) = if stripe_bots.is_empty() {
                    (bot_idx, client.clone())
                } else {
                    let pair = &stripe_bots[stripe_idx % stripe_bots.len()];
                    stripe_idx = stripe_idx.wrapping_add(1);
                    pair.clone()
                };
                let fallback_client = client.clone();
                let sref_c = stream_ref.clone();
                let doc_c = Arc::clone(doc);
                let entry_c = Arc::clone(entry);
                let aligned_offset = block * block_size;
                set.spawn(async move {
                    let data = inner_c
                        .fetch_block_striped(
                            chunk_bot_idx,
                            chunk_client,
                            bot_idx,
                            fallback_client,
                            doc_c,
                            &sref_c,
                            Some(&entry_c),
                            aligned_offset,
                            true,
                        )
                        .await?;
                    Ok::<(u64, Bytes), BackendError>((aligned_offset, data))
                });
            }
            match set.join_next().await {
                Some(Ok(Ok((off, data)))) => {
                    fetched.insert(off, data);
                }
                Some(Ok(Err(e))) => return Err(e),
                Some(Err(e)) => {
                    return Err(BackendError::Upstream(format!(
                        "warm window task panicked: {e}"
                    )));
                }
                None => break,
            }
        }

        let total_len = usize::try_from(end - start + 1)
            .map_err(|_| BackendError::RangeNotSatisfiable)?;
        let mut out = Vec::with_capacity(total_len);
        for block in first_block..=last_block {
            let aligned = block * block_size;
            let Some(chunk) = fetched.get(&aligned) else {
                continue;
            };
            let s = start.saturating_sub(aligned) as usize;
            let e = (end.saturating_sub(aligned).saturating_add(1) as usize).min(chunk.len());
            if s < e {
                out.extend_from_slice(&chunk[s..e]);
            }
        }
        Ok(out)
    }
}

/// Live Telegram MTProto streaming backend with persistent sparse NVMe write-through cache.
pub struct LiveMtprotoBackend {
    inner: Arc<Inner>,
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
            inner: Arc::new(Inner {
                disk: DiskCacheBackend::new(cache_dir.clone()),
                cache_dir,
                cache_max_bytes,
                api_id,
                api_hash,
                bot_tokens,
                session_dir,
                broker_url,
                http_client,
                clients: AsyncRwLock::new(Vec::new()),
                rr_cursor: AtomicUsize::new(0),
                doc_cache: SyncRwLock::new(HashMap::new()),
                file_refs_cache: Arc::new(SyncRwLock::new(FileRefsCache::default())),
                authed_dcs: SyncMutex::new(HashMap::new()),
                bot_cooldowns: SyncMutex::new(HashMap::new()),
                in_flight_chunks: SyncMutex::new(HashMap::new()),
                active_hedges: AtomicUsize::new(0),
                chunk_cache: SyncMutex::new(ChunkCache::default()),
                sparse_cache: SyncRwLock::new(HashMap::new()),
                sparse_locks: SyncMutex::new(HashMap::new()),
                seek_cache: SyncRwLock::new(HashMap::new()),
                disk_writer: SyncMutex::new(None),
            }),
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
            bot_clients = backend.inner.bot_tokens.len(),
            session_dir = %backend.inner.session_dir.display(),
            cache_max_bytes = backend.inner.cache_max_bytes,
            ram_chunk_cap = MAX_CACHED_CHUNKS,
            "live-mtproto backend configured"
        );
        Some(backend)
    }

    /// Synchronously flush all open [`ExtentBitset`] mmaps on graceful shutdown (`SIGTERM`).
    pub async fn flush_bitsets(&self) {
        let handles: Vec<Arc<ExtentBitset>> = {
            let guard = self.inner.sparse_cache.read();
            guard.values().map(|e| Arc::clone(&e.bitset)).collect()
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

    /// Pre-connect all configured bot clients concurrently, then pre-authenticate DC 4 in the
    /// background so the first uncached click skips cross-DC export/import latency.
    pub async fn warm_pool(&self) {
        let started = Instant::now();
        match self.inner.ensure_clients().await {
            Ok(clients) => {
                tracing::info!(
                    connected_bots = clients.len(),
                    total_bots = self.inner.bot_tokens.len(),
                    elapsed_ms = started.elapsed().as_millis(),
                    "live-mtproto client pool warm-up complete"
                );
                let inner = Arc::clone(&self.inner);
                tokio::spawn(async move {
                    let mut set = tokio::task::JoinSet::new();
                    for (bot_idx, client) in clients {
                        let inner_c = Arc::clone(&inner);
                        set.spawn(async move {
                            if let Err(err) = inner_c
                                .ensure_dc_auth(bot_idx, &client, DEFAULT_DC_PREAUTH)
                                .await
                            {
                                tracing::debug!(
                                    bot_idx,
                                    dc_id = DEFAULT_DC_PREAUTH,
                                    error = %err,
                                    "background DC pre-auth failed"
                                );
                            }
                        });
                    }
                    while set.join_next().await.is_some() {}
                });
            }
            Err(err) => {
                tracing::warn!(
                    total_bots = self.inner.bot_tokens.len(),
                    elapsed_ms = started.elapsed().as_millis(),
                    error = %err,
                    "live-mtproto client pool warm-up failed"
                );
            }
        }
    }
}

impl StreamBackend for LiveMtprotoBackend {
    fn file_meta(
        &self,
        stream_ref: &StreamRef,
    ) -> BoxFuture<'_, Result<StreamFileMeta, BackendError>> {
        let stream_ref = stream_ref.clone();
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            if !inner.idx_path(stream_ref.chat_id, stream_ref.msg_id).exists() {
                match inner.disk.file_meta(&stream_ref).await {
                    Ok(meta) => return Ok(meta),
                    Err(BackendError::NotFound) => {}
                    Err(err) => return Err(err),
                }
            }
            let (_bot_idx, _client, doc) = inner
                .resolve_document_with_failover(&stream_ref, None)
                .await?;
            Ok(doc.to_stream_meta())
        })
    }

    fn read_range(
        &self,
        stream_ref: &StreamRef,
        range: ByteRange,
    ) -> BoxFuture<'_, Result<Bytes, BackendError>> {
        let stream_ref = stream_ref.clone();
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            if range.end < range.start {
                return Err(BackendError::RangeNotSatisfiable);
            }
            let canonical_key = format!("{}_{}", stream_ref.chat_id, stream_ref.msg_id);
            let idx_exists = inner.idx_path(stream_ref.chat_id, stream_ref.msg_id).exists();
            if !idx_exists || self.is_range_cached_on_disk(&canonical_key, range) {
                match inner.disk.read_range(&stream_ref, range).await {
                    Ok(bytes) => return Ok(bytes),
                    Err(BackendError::NotFound) => {}
                    Err(err) => return Err(err),
                }
            }
            let (bot_idx, client, doc) = inner
                .resolve_document_with_failover(&stream_ref, None)
                .await?;
            inner
                .fetch_range_mtproto(bot_idx, &client, &stream_ref, doc, range)
                .await
        })
    }

    fn open_stream(
        &self,
        stream_ref: &StreamRef,
        range_spec: Option<RangeSpec>,
        is_head: bool,
        allow_accel: bool,
    ) -> BoxFuture<'_, Result<StreamOpenResult, BackendError>> {
        let stream_ref = stream_ref.clone();
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            // Fast path for legacy non-sparse complete files on disk.
            if !inner.idx_path(stream_ref.chat_id, stream_ref.msg_id).exists() {
                match inner
                    .disk
                    .open_stream(&stream_ref, range_spec, is_head, allow_accel)
                    .await
                {
                    Ok(res) => return Ok(res),
                    Err(BackendError::NotFound) => {}
                    Err(err) => return Err(err),
                }
            }

            // Single lookup with cross-bot failover on cold miss / invalid channel / expired ref.
            let (bot_idx, client, doc) = inner
                .resolve_document_with_failover(&stream_ref, None)
                .await?;
            let meta = doc.to_stream_meta();

            let range = match range_spec {
                Some(spec) => resolve_range(spec, meta.file_size)
                    .map_err(|()| BackendError::RangeNotSatisfiable)?,
                None => ByteRange {
                    start: 0,
                    end: meta.file_size.saturating_sub(1),
                },
            };

            if is_head || meta.file_size == 0 {
                return Ok(StreamOpenResult::Head { meta, range });
            }

            let sparse_opt = inner
                .open_or_create_sparse_entry(stream_ref.chat_id, stream_ref.msg_id, meta.file_size)
                .await;

            // Zero-copy X-Accel-Redirect offload when the full requested range is cached.
            if allow_accel {
                if let Some(ref entry) = sparse_opt {
                    let bs = u64::from(BITSET_BLOCK_SIZE);
                    if let (Ok(sb), Some(eb_u64)) = (
                        u32::try_from(range.start / bs),
                        (range.end / bs).checked_add(1),
                    ) {
                        if let Ok(eb) = u32::try_from(eb_u64) {
                            if range.end < entry.file_size && entry.bitset.is_range_cached(sb, eb) {
                                return Ok(StreamOpenResult::Accel {
                                    meta,
                                    range,
                                    accel_path: format!(
                                        "{X_ACCEL_CACHE_PREFIX}{}_{}",
                                        stream_ref.chat_id, stream_ref.msg_id
                                    ),
                                });
                            }
                        }
                    }
                }
            }

            let block_size = u64::from(BITSET_BLOCK_SIZE);
            let start_block = range.start / block_size;
            let end_block = range.end / block_size;
            let (tx, stream) = ChannelByteStream::channel(STREAM_CHANNEL_CAP);

            let stripe_bots = inner
                .healthy_clients_for_striping(stream_ref.chat_id, stream_ref.msg_id, bot_idx)
                .await;

            tokio::spawn(async move {
                let mut in_flight: VecDeque<(
                    u64,
                    tokio::task::JoinHandle<Result<Bytes, BackendError>>,
                )> = VecDeque::with_capacity(STREAM_PREFETCH_WINDOW);
                let mut next_block = start_block;
                let mut stripe_idx = 0usize;
                let mut completed_cleanly = true;

                loop {
                    while in_flight.len() < STREAM_PREFETCH_WINDOW && next_block <= end_block {
                        let block = next_block;
                        let aligned_offset = block * block_size;
                        let inner_c = Arc::clone(&inner);
                        let (chunk_bot_idx, chunk_client) = if stripe_bots.is_empty() {
                            (bot_idx, client.clone())
                        } else {
                            let pair = &stripe_bots[stripe_idx % stripe_bots.len()];
                            stripe_idx = stripe_idx.wrapping_add(1);
                            pair.clone()
                        };
                        let fallback_client = client.clone();
                        let sref_c = stream_ref.clone();
                        let doc_c = Arc::clone(&doc);
                        let sparse_c = sparse_opt.clone();
                        let handle = tokio::spawn(async move {
                            inner_c
                                .fetch_block_striped(
                                    chunk_bot_idx,
                                    chunk_client,
                                    bot_idx,
                                    fallback_client,
                                    doc_c,
                                    &sref_c,
                                    sparse_c.as_ref(),
                                    aligned_offset,
                                    false,
                                )
                                .await
                        });
                        in_flight.push_back((aligned_offset, handle));
                        next_block += 1;
                    }

                    let Some((aligned_offset, handle)) = in_flight.pop_front() else {
                        break;
                    };

                    match handle.await {
                        Ok(Ok(chunk)) => {
                            let slice_start =
                                range.start.saturating_sub(aligned_offset) as usize;
                            let slice_end = (range
                                .end
                                .saturating_sub(aligned_offset)
                                .saturating_add(1) as usize)
                                .min(chunk.len());
                            if slice_start >= slice_end {
                                let _ = tx
                                    .send(Err(BackendError::Upstream(
                                        "short read from telegram upload.getFile".to_string(),
                                    )))
                                    .await;
                                completed_cleanly = false;
                                break;
                            }
                            let payload = chunk.slice(slice_start..slice_end);
                            if tx.send(Ok(payload)).await.is_err() {
                                // Client disconnected: stop immediately & abort in-flight RPCs.
                                completed_cleanly = false;
                                break;
                            }
                        }
                        Ok(Err(err)) => {
                            let _ = tx.send(Err(err)).await;
                            completed_cleanly = false;
                            break;
                        }
                        Err(join_err) => {
                            let _ = tx
                                .send(Err(BackendError::Upstream(format!(
                                    "stream block task panicked: {join_err}"
                                ))))
                                .await;
                            completed_cleanly = false;
                            break;
                        }
                    }
                }

                if !completed_cleanly {
                    for (_, h) in in_flight {
                        h.abort();
                    }
                    return;
                }

                if let Some(entry) = sparse_opt {
                    inner.spawn_bidirectional_prewarm(
                        bot_idx,
                        client,
                        stream_ref,
                        doc,
                        entry,
                        range.end,
                    );
                }
            });

            Ok(StreamOpenResult::Stream {
                meta,
                range,
                body: Box::pin(stream),
            })
        })
    }

    fn warm_stream(&self, stream_ref: &StreamRef) -> BoxFuture<'_, Result<(), BackendError>> {
        let stream_ref = stream_ref.clone();
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let (bot_idx, client, doc) = inner
                .resolve_document_with_failover(&stream_ref, Some(0))
                .await?;
            if doc.file_size == 0 {
                return Ok(());
            }
            let Some(entry) = inner
                .open_or_create_sparse_entry(stream_ref.chat_id, stream_ref.msg_id, doc.file_size)
                .await
            else {
                return Ok(());
            };

            let file_size = entry.file_size;
            let head_end = PREWARM_HEAD_BYTES.min(file_size).saturating_sub(1);
            let tail_start = file_size.saturating_sub(PREWARM_TAIL_BYTES);
            let tail_end = file_size.saturating_sub(1);

            let head = inner
                .read_or_fetch_window(bot_idx, &client, &stream_ref, &doc, &entry, 0, head_end)
                .await?;
            let tail = if tail_start > head_end {
                inner
                    .read_or_fetch_window(
                        bot_idx,
                        &client,
                        &stream_ref,
                        &doc,
                        &entry,
                        tail_start,
                        tail_end,
                    )
                    .await?
            } else {
                Vec::new()
            };

            let seek_path = inner.seek_path(stream_ref.chat_id, stream_ref.msg_id);
            let chat_id = stream_ref.chat_id;
            let msg_id = stream_ref.msg_id;

            let parsed = tokio::task::spawn_blocking(move || -> Option<SeekIndex> {
                let seek_opt = if let Ok(meta) = parse_mkv(&head) {
                    let seg_off = meta.segment_data_offset.unwrap_or(0);
                    meta.cues_offset.and_then(|cues_off| {
                        let abs_cues = seg_off.saturating_add(cues_off);
                        if !tail.is_empty() && abs_cues >= tail_start && abs_cues < file_size {
                            let rel = (abs_cues - tail_start) as usize;
                            parse_mkv_cues(
                                &tail[rel..],
                                meta.timestamp_scale_ns,
                                seg_off,
                                meta.duration_ms,
                                MAX_SEEK_KEYFRAMES,
                            )
                        } else if abs_cues < head.len() as u64 {
                            parse_mkv_cues(
                                &head[abs_cues as usize..],
                                meta.timestamp_scale_ns,
                                seg_off,
                                meta.duration_ms,
                                MAX_SEEK_KEYFRAMES,
                            )
                        } else {
                            None
                        }
                    })
                } else {
                    parse_mp4_seek_index(&head, MAX_SEEK_KEYFRAMES).or_else(|| {
                        if !tail.is_empty() {
                            parse_mp4_seek_index(&tail, MAX_SEEK_KEYFRAMES)
                        } else {
                            None
                        }
                    })
                };

                if let Some(ref seek_idx) = seek_opt {
                    let encoded = seek_idx.encode();
                    let tmp_path = seek_path.with_extension("tgseek.tmp");
                    if let Err(err) = std::fs::write(&tmp_path, &encoded)
                        .and_then(|()| std::fs::rename(&tmp_path, &seek_path))
                    {
                        tracing::warn!(
                            chat_id,
                            msg_id,
                            error = %err,
                            "failed to persist .tgseek index atomically"
                        );
                    }
                }
                seek_opt
            })
            .await;

            if let Ok(Some(seek_idx)) = parsed {
                let keyframes = seek_idx.entries.len();
                let container = seek_idx.container;
                inner
                    .seek_cache
                    .write()
                    .insert((stream_ref.chat_id, stream_ref.msg_id), Arc::new(seek_idx));
                tracing::info!(
                    chat_id = stream_ref.chat_id,
                    msg_id = stream_ref.msg_id,
                    container,
                    keyframes,
                    "warm_stream persisted .tgseek index"
                );
            }

            Ok(())
        })
    }

    fn is_range_cached_on_disk(&self, cache_key: &str, range: ByteRange) -> bool {
        if range.end < range.start {
            return false;
        }
        if let Some((chat_id, msg_id)) = parse_canonical_key(cache_key) {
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

            // Zero-syscall fast path when entry is already open in memory.
            if let Some(guard) = self.inner.sparse_cache.try_read() {
                if let Some(entry) = guard.get(&(chat_id, msg_id)) {
                    return range.end < entry.file_size
                        && entry.bitset.is_range_cached(start_block, end_block);
                }
            }

            let idx_path = self.inner.idx_path(chat_id, msg_id);
            if idx_path.exists() {
                let data_path = self.inner.data_path(chat_id, msg_id);
                let Ok(meta) = std::fs::metadata(&data_path) else {
                    return false;
                };
                if !meta.is_file() {
                    return false;
                }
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
                if let Ok(file) = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&data_path)
                {
                    if let Some(mut guard) = self.inner.sparse_cache.try_write() {
                        guard.entry((chat_id, msg_id)).or_insert_with(|| {
                            Arc::new(SparseEntry {
                                bitset: Arc::new(bitset),
                                file: Arc::new(file),
                                file_size,
                            })
                        });
                    }
                }
                return cached;
            }
        }
        self.inner.disk.is_range_cached_on_disk(cache_key, range)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_backend() -> LiveMtprotoBackend {
        LiveMtprotoBackend::new(
            std::env::temp_dir().join("tgstream_live_mtproto_unit_test"),
            12345,
            "test_hash".to_string(),
            vec!["token0".to_string()],
        )
    }

    #[test]
    fn failover_error_classification() {
        assert!(is_failover_error_msg("stream not found"));
        assert!(is_failover_error_msg("rpc error 400: CHANNEL_INVALID"));
        assert!(is_failover_error_msg("rpc error 400: MSG_ID_INVALID"));
        assert!(is_failover_error_msg("rpc error 400: FILE_REFERENCE_EXPIRED"));
        assert!(is_failover_error_msg("rpc error 400: CHANNEL_PRIVATE"));
        assert!(!is_failover_error_msg("FLOOD_WAIT_3"));
        assert!(!is_failover_error_msg("connection reset by peer"));

        assert!(is_failover_backend_error(&BackendError::NotFound));
        assert!(is_failover_backend_error(&BackendError::Upstream(
            "channels.getMessages failed: CHANNEL_INVALID".to_string()
        )));
        assert!(!is_failover_backend_error(&BackendError::RangeNotSatisfiable));
        assert!(!is_failover_backend_error(&BackendError::Unavailable));

        assert!(is_channel_level_miss_msg("CHANNEL_INVALID"));
        assert!(is_channel_level_miss_msg("CHANNEL_PRIVATE"));
        assert!(!is_channel_level_miss_msg("MSG_ID_INVALID"));
        assert!(!is_channel_level_miss_msg("stream not found"));
    }

    #[test]
    fn bot_negative_cooldown_per_msg_and_channel_wide() {
        let backend = test_backend();
        assert!(!backend.inner.is_bot_in_cooldown(5, -1001, 558));

        backend.inner.mark_bot_cooldown(5, -1001, 558, false);
        assert!(backend.inner.is_bot_in_cooldown(5, -1001, 558));
        assert!(!backend.inner.is_bot_in_cooldown(5, -1001, 559));
        assert!(!backend.inner.is_bot_in_cooldown(4, -1001, 558));

        backend.inner.mark_bot_cooldown(6, -1001, 558, true);
        assert!(backend.inner.is_bot_in_cooldown(6, -1001, 558));
        assert!(backend.inner.is_bot_in_cooldown(6, -1001, 999));
        assert!(!backend.inner.is_bot_in_cooldown(6, -1002, 558));
    }

    #[test]
    fn hedge_permit_caps_and_releases_on_drop() {
        let counter = AtomicUsize::new(0);
        let mut permits = Vec::new();
        for _ in 0..MAX_ACTIVE_HEDGES {
            permits.push(HedgePermit::try_acquire(&counter).expect("permit available"));
        }
        assert!(HedgePermit::try_acquire(&counter).is_none());
        permits.pop();
        assert!(HedgePermit::try_acquire(&counter).is_some());
        drop(permits);
        assert_eq!(counter.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn in_flight_guard_coalesces_and_cleans_up_on_drop() {
        let backend = test_backend();
        let key = (-1001, 558, 0);

        // Normal completion delivers result to waiter and clears map entry.
        let (tx, rx) = watch::channel(None);
        backend.inner.in_flight_chunks.lock().insert(key, rx.clone());
        let guard = InFlightGuard {
            inner: Arc::clone(&backend.inner),
            key,
            tx: Some(tx),
        };
        let waiter = tokio::spawn(wait_for_in_flight(rx));
        guard.finish(Ok(Bytes::from_static(b"hello")));
        assert!(backend.inner.in_flight_chunks.lock().is_empty());
        let waited = waiter.await.expect("waiter task ok");
        assert_eq!(waited, Some(Ok(Bytes::from_static(b"hello"))));

        // Drop without finish (simulating cancellation/panic) clears map entry and returns None.
        let (tx2, rx2) = watch::channel(None);
        backend.inner.in_flight_chunks.lock().insert(key, rx2.clone());
        let guard2 = InFlightGuard {
            inner: Arc::clone(&backend.inner),
            key,
            tx: Some(tx2),
        };
        let waiter2 = tokio::spawn(wait_for_in_flight(rx2));
        drop(guard2);
        assert!(backend.inner.in_flight_chunks.lock().is_empty());
        let waited2 = waiter2.await.expect("waiter2 task ok");
        assert_eq!(waited2, None);
    }
}

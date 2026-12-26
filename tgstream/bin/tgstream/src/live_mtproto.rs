//! Optional live Telegram MTProto streaming backend powered by `grammers-client`.
//!
//! Enabled via the `live-mtproto` Cargo feature. Falls back to [`DiskCacheBackend`]
//! for cache hits so cached byte ranges still emit zero-copy Nginx `X-Accel-Redirect`.
//!
//! Security: NEVER log bot tokens, `API_HASH`, or other credentials.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use control_plane::{
    BackendError, BoxFuture, ByteRange, DiskCacheBackend, StreamBackend, StreamFileMeta, StreamRef,
};
use grammers_client::sender::SenderPool;
use grammers_client::session::storages::MemorySession;
use grammers_client::tl;
use grammers_client::Client;
use tokio::sync::RwLock;

/// Alignment required by Telegram `upload.getFile`.
const MTPROTO_OFFSET_ALIGN: u64 = 4096;
/// Maximum chunk size per `upload.getFile` invocation (512 KiB).
const MTPROTO_MAX_CHUNK_BYTES: u64 = 512 * 1024;
/// Maximum concurrent `upload.getFile` calls per range fetch (8 × 512 KiB = 4 MiB).
const MTPROTO_PARALLEL_CHUNKS: usize = 8;
/// Cap on in-memory aligned 512 KiB chunk cache (32 × 512 KiB = 16 MiB max RSS impact).
const MAX_CACHED_CHUNKS: usize = 32;
/// Default localhost-only Python file-reference broker endpoint.
const DEFAULT_FILE_REF_BROKER_URL: &str = "http://127.0.0.1:8000/internal/file-ref";
/// Request timeout for loopback broker calls.
const BROKER_HTTP_TIMEOUT: Duration = Duration::from_secs(10);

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

/// `upload.getFile` chunks must not cross a 1 MiB boundary.
const MTPROTO_BOUNDARY_BYTES: u64 = 1024 * 1024;

/// Live Telegram MTProto streaming backend with disk-cache fast path.
pub struct LiveMtprotoBackend {
    disk: DiskCacheBackend,
    api_id: i32,
    api_hash: String,
    bot_tokens: Vec<String>,
    session_dir: PathBuf,
    broker_url: String,
    http_client: reqwest::Client,
    clients: Arc<RwLock<Vec<Client>>>,
    rr_cursor: AtomicUsize,
    doc_cache: Arc<RwLock<HashMap<(i64, i64), CachedDocument>>>,
    authed_dcs: Arc<RwLock<HashSet<i32>>>,
    chunk_cache: Arc<RwLock<HashMap<(i64, i64, u64), Bytes>>>,
}

impl LiveMtprotoBackend {
    /// Construct a new [`LiveMtprotoBackend`] without immediately connecting.
    ///
    /// Clients are lazily initialized on the first cache miss via `ensure_clients`.
    pub fn new(
        cache_dir: PathBuf,
        api_id: i32,
        api_hash: String,
        bot_tokens: Vec<String>,
    ) -> Self {
        let session_dir = cache_dir.join("sessions");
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
            disk: DiskCacheBackend::new(cache_dir),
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
            chunk_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Build a [`LiveMtprotoBackend`] from environment variables (`API_ID`, `API_HASH`,
    /// and `MULTI_TOKEN1..5,7,8`).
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
            "live-mtproto backend configured (lazy connect)"
        );
        Some(backend)
    }

    /// Lazily connect and authorize configured bot clients.
    async fn ensure_clients(&self) -> Result<Vec<Client>, BackendError> {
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

        let mut connected = Vec::with_capacity(self.bot_tokens.len());
        for (idx, token) in self.bot_tokens.iter().enumerate() {
            let session = Arc::new(MemorySession::default());

            let pool = SenderPool::new(Arc::clone(&session), self.api_id);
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
                    continue;
                }
            };

            if !authorized {
                if let Err(e) = client.bot_sign_in(token, &self.api_hash).await {
                    tracing::warn!(
                        bot_idx = idx,
                        error = %e,
                        "failed to sign in telegram bot client"
                    );
                    continue;
                }
            }

            connected.push(client);
        }

        if connected.is_empty() {
            return Err(BackendError::Unavailable);
        }

        tracing::info!(
            connected_bots = connected.len(),
            total_bots = self.bot_tokens.len(),
            "live-mtproto client pool initialized"
        );
        *guard = connected.clone();
        Ok(connected)
    }

    async fn pick_client(&self) -> Result<Client, BackendError> {
        let clients = self.ensure_clients().await?;
        let _ = self.rr_cursor.fetch_add(1, Ordering::Relaxed);
        // Primary client (index 0 = BOT_TOKEN) matches Python's StreamBot file_reference scope.
        Ok(clients[0].clone())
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

    fn load_from_file_refs_json(chat_id: i64, msg_id: i64) -> Option<CachedDocument> {
        let path = std::env::var("TGSTREAM_FILE_REFS_PATH")
            .unwrap_or_else(|_| "/mnt/stremio-downloads/cache/file_refs.json".to_string());
        let raw = std::fs::read_to_string(&path).ok()?;
        let map: serde_json::Value = serde_json::from_str(&raw).ok()?;
        let obj = map.as_object()?;
        let suffix = format!(":{chat_id}:{msg_id}");
        let entry = obj
            .get(&format!("0:{chat_id}:{msg_id}"))
            .or_else(|| obj.iter().find(|(k, _)| k.ends_with(&suffix)).map(|(_, v)| v))?;

        Self::parse_cached_document_json(entry)
    }

    async fn fetch_from_broker(
        &self,
        chat_id: i64,
        msg_id: i64,
        force_refresh: bool,
    ) -> Result<CachedDocument, BackendError> {
        let sep = if self.broker_url.contains('?') { '&' } else { '?' };
        let url = format!(
            "{}{sep}chat_id={chat_id}&msg_id={msg_id}&force_refresh={force_refresh}",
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

    async fn resolve_document(&self, stream_ref: &StreamRef) -> Result<CachedDocument, BackendError> {
        let key = (stream_ref.chat_id, stream_ref.msg_id);
        {
            let guard = self.doc_cache.read().await;
            if let Some(doc) = guard.get(&key) {
                return Ok(doc.clone());
            }
        }

        if let Some(doc) = Self::load_from_file_refs_json(stream_ref.chat_id, stream_ref.msg_id) {
            tracing::info!(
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
            .fetch_from_broker(stream_ref.chat_id, stream_ref.msg_id, false)
            .await
        {
            Ok(doc) => {
                tracing::info!(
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
        let client = self.pick_client().await?;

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

    async fn ensure_dc_auth(&self, client: &Client, dc_id: i32) -> Result<(), BackendError> {
        {
            if self.authed_dcs.read().await.contains(&dc_id) {
                return Ok(());
            }
        }
        let mut guard = self.authed_dcs.write().await;
        if guard.contains(&dc_id) {
            return Ok(());
        }
        tracing::info!(dc_id, "exporting authorization to foreign media DC");
        let exported = client
            .invoke(&tl::functions::auth::ExportAuthorization { dc_id })
            .await
            .map_err(|e| BackendError::Upstream(format!("auth.exportAuthorization(dc={dc_id}) failed: {e}")))?;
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
            .map_err(|e| BackendError::Upstream(format!("auth.importAuthorization(dc={dc_id}) failed: {e}")))?;
        guard.insert(dc_id);
        tracing::info!(dc_id, "foreign media DC authorized");
        Ok(())
    }

    async fn fetch_range_mtproto(
        &self,
        stream_ref: &StreamRef,
        mut doc: CachedDocument,
        range: ByteRange,
    ) -> Result<Bytes, BackendError> {
        if doc.file_size == 0 || range.start >= doc.file_size || range.end >= doc.file_size {
            return Err(BackendError::RangeNotSatisfiable);
        }

        let total_len = usize::try_from(range.end - range.start + 1)
            .map_err(|_| BackendError::RangeNotSatisfiable)?;
        let client = self.pick_client().await?;
        let dc_opt = doc.dc_id.map(i32::from).filter(|dc| (1..=5).contains(dc));
        if let Some(dc_id) = dc_opt {
            if let Err(err) = self.ensure_dc_auth(&client, dc_id).await {
                tracing::warn!(dc_id, error = %err, "ensure_dc_auth returned error; continuing");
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

        // Pre-fill any chunks already warm in the bounded RAM chunk cache.
        let mut results: Vec<Option<Bytes>> = vec![None; plans.len()];
        let mut missing: Vec<usize> = Vec::new();
        {
            let guard = self.chunk_cache.read().await;
            for p in &plans {
                let key = (stream_ref.chat_id, stream_ref.msg_id, p.aligned_offset);
                if let Some(cached) = guard.get(&key) {
                    if cached.len() >= p.slice_start + p.slice_len {
                        results[p.idx] = Some(cached.clone());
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
                while let Some(joined) = set.join_next().await {
                    let (pidx, aligned, resp) = joined
                        .map_err(|e| BackendError::Upstream(format!("chunk task panicked: {e}")))?;
                    match resp {
                        Ok(tl::enums::upload::File::File(file)) => {
                            let b = Bytes::from(file.bytes);
                            results[pidx] = Some(b.clone());
                            let mut guard = self.chunk_cache.write().await;
                            if guard.len() >= MAX_CACHED_CHUNKS {
                                if let Some(evict_key) = guard.keys().next().copied() {
                                    guard.remove(&evict_key);
                                }
                            }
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
                                first_err.get_or_insert_with(|| format!("upload.getFile failed: {msg}"));
                            }
                        }
                    }
                }

                if need_refresh && !refreshed_once {
                    tracing::info!(
                        chat_id = stream_ref.chat_id,
                        msg_id = stream_ref.msg_id,
                        "FILE_REFERENCE_EXPIRED in parallel batch; refreshing from broker and retrying batch"
                    );
                    refreshed_once = true;
                    let fresh = self
                        .fetch_from_broker(stream_ref.chat_id, stream_ref.msg_id, true)
                        .await?;
                    self.doc_cache
                        .write()
                        .await
                        .insert((stream_ref.chat_id, stream_ref.msg_id), fresh.clone());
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
            match self.disk.file_meta(&stream_ref).await {
                Ok(meta) => return Ok(meta),
                Err(BackendError::NotFound) => {}
                Err(err) => return Err(err),
            }
            let doc = self.resolve_document(&stream_ref).await?;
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
            match self.disk.read_range(&stream_ref, range).await {
                Ok(bytes) => return Ok(bytes),
                Err(BackendError::NotFound) => {}
                Err(err) => return Err(err),
            }
            let doc = self.resolve_document(&stream_ref).await?;
            self.fetch_range_mtproto(&stream_ref, doc, range).await
        })
    }

    fn is_range_cached_on_disk(&self, cache_key: &str, range: ByteRange) -> bool {
        self.disk.is_range_cached_on_disk(cache_key, range)
    }
}

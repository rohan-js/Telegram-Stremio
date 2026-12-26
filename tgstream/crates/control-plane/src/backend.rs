//! Streaming backend abstraction and disk-cache implementation for `/dl-rs/` and `/dl/`.
//!
//! Uses boxed pinned futures (`BoxFuture`) to avoid an `async-trait` dependency.

use crate::routes::{resolve_range, RangeSpec, X_ACCEL_CACHE_PREFIX};
use crate::url_codec::{encode_stream_ref, StreamRef};
use axum::body::Bytes;
use futures_core::Stream;
use std::future::Future;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::mpsc;

/// Chunk size used by [`DiskCacheBackend::open_stream`] when streaming from disk (256 KiB).
const DISK_STREAM_CHUNK_BYTES: usize = 256 * 1024;

/// Boxed, `Send` future alias used by [`StreamBackend`] methods.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Boxed, `Send` streaming byte body returned by [`StreamBackend::open_stream`].
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, BackendError>> + Send>>;

/// Lightweight [`Stream`] wrapper around a bounded [`tokio::sync::mpsc::Receiver`].
pub struct ChannelByteStream {
    rx: mpsc::Receiver<Result<Bytes, BackendError>>,
}

impl ChannelByteStream {
    /// Wrap an existing receiver into a [`ChannelByteStream`].
    pub fn new(rx: mpsc::Receiver<Result<Bytes, BackendError>>) -> Self {
        Self { rx }
    }

    /// Create a bounded channel pair `(tx, stream)` with the given capacity.
    pub fn channel(capacity: usize) -> (mpsc::Sender<Result<Bytes, BackendError>>, Self) {
        let (tx, rx) = mpsc::channel(capacity);
        (tx, Self { rx })
    }
}

impl Stream for ChannelByteStream {
    type Item = Result<Bytes, BackendError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// Outcome of a single [`StreamBackend::open_stream`] call.
pub enum StreamOpenResult {
    /// Full requested range is cached on local disk; emit `X-Accel-Redirect`.
    Accel {
        meta: StreamFileMeta,
        range: ByteRange,
        accel_path: String,
    },
    /// `HEAD` request or zero-byte file: headers only, no body stream.
    Head {
        meta: StreamFileMeta,
        range: ByteRange,
    },
    /// True streaming response body covering `range`.
    Stream {
        meta: StreamFileMeta,
        range: ByteRange,
        body: ByteStream,
    },
}

/// Metadata for a streamable file resolved by a [`StreamBackend`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamFileMeta {
    pub file_size: u64,
    pub mime_type: String,
    pub file_name: Option<String>,
    pub dc_id: Option<u8>,
}

/// Inclusive byte range `[start, end]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

impl ByteRange {
    /// Number of bytes covered by this inclusive range. Returns `0` if `end < start`.
    pub fn len(self) -> u64 {
        if self.end < self.start {
            0
        } else {
            self.end - self.start + 1
        }
    }

    /// Returns `true` if `end < start`.
    pub fn is_empty(self) -> bool {
        self.end < self.start
    }
}

/// Errors returned by [`StreamBackend`] operations.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum BackendError {
    #[error("stream not found")]
    NotFound,
    #[error("range not satisfiable")]
    RangeNotSatisfiable,
    #[error("upstream error: {0}")]
    Upstream(String),
    #[error("backend unavailable")]
    Unavailable,
}

/// Trait implemented by real or mock streaming backends (e.g. disk cache, MTProto fetcher).
pub trait StreamBackend: Send + Sync {
    /// Retrieve size, MIME type, and optional filename/DC hint for a stream reference.
    fn file_meta(
        &self,
        stream_ref: &StreamRef,
    ) -> BoxFuture<'_, Result<StreamFileMeta, BackendError>>;

    /// Read an inclusive byte range from the stream.
    fn read_range(
        &self,
        stream_ref: &StreamRef,
        range: ByteRange,
    ) -> BoxFuture<'_, Result<Bytes, BackendError>>;

    /// Return `true` only when the full requested `range` is already present on local disk
    /// under `cache_key`, allowing Nginx `X-Accel-Redirect` offload.
    fn is_range_cached_on_disk(&self, cache_key: &str, range: ByteRange) -> bool {
        let _ = (cache_key, range);
        false
    }

    /// Open a stream in a single backend lookup.
    ///
    /// Default implementation calls `file_meta`, resolves `range_spec`, checks
    /// `is_range_cached_on_disk` when `allow_accel` is `true`, and falls back to a
    /// single-item [`ChannelByteStream`] backed by `read_range`.
    fn open_stream(
        &self,
        stream_ref: &StreamRef,
        range_spec: Option<RangeSpec>,
        is_head: bool,
        allow_accel: bool,
    ) -> BoxFuture<'_, Result<StreamOpenResult, BackendError>> {
        let stream_ref = stream_ref.clone();
        Box::pin(async move {
            let meta = self.file_meta(&stream_ref).await?;
            let range = match range_spec {
                Some(spec) => resolve_range(spec, meta.file_size)
                    .map_err(|()| BackendError::RangeNotSatisfiable)?,
                None => ByteRange {
                    start: 0,
                    end: meta.file_size.saturating_sub(1),
                },
            };

            if allow_accel && meta.file_size > 0 {
                let canonical_key = format!("{}_{}", stream_ref.chat_id, stream_ref.msg_id);
                let accel_key = if self.is_range_cached_on_disk(&canonical_key, range) {
                    Some(canonical_key)
                } else {
                    match encode_stream_ref(&stream_ref) {
                        Ok(encoded) if self.is_range_cached_on_disk(&encoded, range) => {
                            Some(encoded)
                        }
                        _ => None,
                    }
                };
                if let Some(key) = accel_key {
                    return Ok(StreamOpenResult::Accel {
                        meta,
                        range,
                        accel_path: format!("{X_ACCEL_CACHE_PREFIX}{key}"),
                    });
                }
            }

            if is_head || meta.file_size == 0 {
                return Ok(StreamOpenResult::Head { meta, range });
            }

            let data = self.read_range(&stream_ref, range).await?;
            let (tx, stream) = ChannelByteStream::channel(1);
            let _ = tx.send(Ok(data)).await;
            Ok(StreamOpenResult::Stream {
                meta,
                range,
                body: Box::pin(stream),
            })
        })
    }

    /// Best-effort background warm/prefetch hook triggered by `POST /internal/warm`.
    fn warm_stream(&self, _stream_ref: &StreamRef) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async { Ok(()) })
    }
}

/// Concrete [`StreamBackend`] backed by files stored in a local cache directory
/// (e.g. `/mnt/stremio-downloads/cache-rs/<cache_key>` or `<cache_key>.bin`).
#[derive(Debug, Clone)]
pub struct DiskCacheBackend {
    cache_dir: PathBuf,
}

impl DiskCacheBackend {
    pub fn new(cache_dir: impl Into<PathBuf>) -> Self {
        Self {
            cache_dir: cache_dir.into(),
        }
    }

    pub fn cache_dir(&self) -> &Path {
        &self.cache_dir
    }

    fn is_safe_cache_key(key: &str) -> bool {
        !key.is_empty()
            && key != "."
            && key != ".."
            && !key.contains('/')
            && !key.contains('\\')
            && !key.contains('\0')
    }

    fn resolve_key_path(&self, cache_key: &str) -> Option<PathBuf> {
        if !Self::is_safe_cache_key(cache_key) {
            return None;
        }
        let direct = self.cache_dir.join(cache_key);
        if direct.is_file() {
            return Some(direct);
        }
        let with_ext = self.cache_dir.join(format!("{cache_key}.bin"));
        if with_ext.is_file() {
            return Some(with_ext);
        }
        None
    }

    fn resolve_stream_path_with_key(&self, stream_ref: &StreamRef) -> Option<(PathBuf, String)> {
        let canonical_key = format!("{}_{}", stream_ref.chat_id, stream_ref.msg_id);
        if let Some(p) = self.resolve_key_path(&canonical_key) {
            return Some((p, canonical_key));
        }
        if let Ok(encoded) = encode_stream_ref(stream_ref) {
            if let Some(p) = self.resolve_key_path(&encoded) {
                return Some((p, encoded));
            }
        }
        None
    }

    fn resolve_stream_path(&self, stream_ref: &StreamRef) -> Option<PathBuf> {
        self.resolve_stream_path_with_key(stream_ref)
            .map(|(path, _)| path)
    }
}

impl StreamBackend for DiskCacheBackend {
    fn file_meta(
        &self,
        stream_ref: &StreamRef,
    ) -> BoxFuture<'_, Result<StreamFileMeta, BackendError>> {
        let stream_ref = stream_ref.clone();
        Box::pin(async move {
            let path = self
                .resolve_stream_path(&stream_ref)
                .ok_or(BackendError::NotFound)?;
            let meta = tokio::fs::metadata(&path).await.map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    BackendError::NotFound
                } else {
                    BackendError::Upstream(e.to_string())
                }
            })?;
            if !meta.is_file() {
                return Err(BackendError::NotFound);
            }
            Ok(StreamFileMeta {
                file_size: meta.len(),
                mime_type: "application/octet-stream".to_string(),
                file_name: None,
                dc_id: None,
            })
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
            let path = self
                .resolve_stream_path(&stream_ref)
                .ok_or(BackendError::NotFound)?;
            let mut file = tokio::fs::File::open(&path).await.map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    BackendError::NotFound
                } else {
                    BackendError::Upstream(e.to_string())
                }
            })?;
            let meta = file
                .metadata()
                .await
                .map_err(|e| BackendError::Upstream(e.to_string()))?;
            let file_size = meta.len();
            if file_size == 0 || range.start >= file_size || range.end >= file_size {
                return Err(BackendError::RangeNotSatisfiable);
            }
            let to_read_u64 = range.end - range.start + 1;
            let to_read =
                usize::try_from(to_read_u64).map_err(|_| BackendError::RangeNotSatisfiable)?;

            file.seek(SeekFrom::Start(range.start))
                .await
                .map_err(|e| BackendError::Upstream(e.to_string()))?;
            let mut buf = vec![0u8; to_read];
            file.read_exact(&mut buf)
                .await
                .map_err(|e| BackendError::Upstream(e.to_string()))?;
            Ok(Bytes::from(buf))
        })
    }

    fn is_range_cached_on_disk(&self, cache_key: &str, range: ByteRange) -> bool {
        if range.end < range.start {
            return false;
        }
        let Some(path) = self.resolve_key_path(cache_key) else {
            return false;
        };
        let Ok(meta) = std::fs::metadata(path) else {
            return false;
        };
        meta.is_file() && range.end < meta.len()
    }

    fn open_stream(
        &self,
        stream_ref: &StreamRef,
        range_spec: Option<RangeSpec>,
        is_head: bool,
        allow_accel: bool,
    ) -> BoxFuture<'_, Result<StreamOpenResult, BackendError>> {
        let stream_ref = stream_ref.clone();
        Box::pin(async move {
            let (path, matched_key) = self
                .resolve_stream_path_with_key(&stream_ref)
                .ok_or(BackendError::NotFound)?;
            let mut file = tokio::fs::File::open(&path).await.map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    BackendError::NotFound
                } else {
                    BackendError::Upstream(e.to_string())
                }
            })?;
            let file_meta = file
                .metadata()
                .await
                .map_err(|e| BackendError::Upstream(e.to_string()))?;
            if !file_meta.is_file() {
                return Err(BackendError::NotFound);
            }
            let file_size = file_meta.len();
            let meta = StreamFileMeta {
                file_size,
                mime_type: "application/octet-stream".to_string(),
                file_name: None,
                dc_id: None,
            };

            let range = match range_spec {
                Some(spec) => resolve_range(spec, file_size)
                    .map_err(|()| BackendError::RangeNotSatisfiable)?,
                None => ByteRange {
                    start: 0,
                    end: file_size.saturating_sub(1),
                },
            };

            if allow_accel && file_size > 0 && range.end < file_size {
                return Ok(StreamOpenResult::Accel {
                    meta,
                    range,
                    accel_path: format!("{X_ACCEL_CACHE_PREFIX}{matched_key}"),
                });
            }

            if is_head || file_size == 0 {
                return Ok(StreamOpenResult::Head { meta, range });
            }

            file.seek(SeekFrom::Start(range.start))
                .await
                .map_err(|e| BackendError::Upstream(e.to_string()))?;

            let mut remaining = range.len();
            let (tx, stream) = ChannelByteStream::channel(2);
            tokio::spawn(async move {
                let mut buf = vec![0u8; DISK_STREAM_CHUNK_BYTES];
                while remaining > 0 {
                    let to_read = remaining.min(DISK_STREAM_CHUNK_BYTES as u64) as usize;
                    match file.read(&mut buf[..to_read]).await {
                        Ok(0) => {
                            let _ = tx
                                .send(Err(BackendError::Upstream(
                                    "unexpected EOF while streaming cache file".to_string(),
                                )))
                                .await;
                            break;
                        }
                        Ok(n) => {
                            remaining -= n as u64;
                            if tx.send(Ok(Bytes::copy_from_slice(&buf[..n]))).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(Err(BackendError::Upstream(e.to_string()))).await;
                            break;
                        }
                    }
                }
            });

            Ok(StreamOpenResult::Stream {
                meta,
                range,
                body: Box::pin(stream),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn make_temp_dir(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "tgstream_cp_backend_{label}_{}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn disk_cache_backend_meta_range_and_bounds() {
        let dir = make_temp_dir("meta_range");
        let stream_ref = StreamRef {
            chat_id: -1001234567890,
            msg_id: 77,
            quality_id: Some("q1".to_string()),
        };
        let encoded = encode_stream_ref(&stream_ref).unwrap();
        let payload: Vec<u8> = (0u8..64).collect();
        std::fs::write(dir.join(&encoded), &payload).unwrap();

        let backend = DiskCacheBackend::new(&dir);
        assert!(backend.is_range_cached_on_disk(&encoded, ByteRange { start: 0, end: 63 }));
        assert!(!backend.is_range_cached_on_disk(&encoded, ByteRange { start: 0, end: 64 }));
        assert!(!backend.is_range_cached_on_disk("../escape", ByteRange { start: 0, end: 1 }));

        let meta = backend.file_meta(&stream_ref).await.unwrap();
        assert_eq!(meta.file_size, 64);

        let slice = backend
            .read_range(&stream_ref, ByteRange { start: 10, end: 19 })
            .await
            .unwrap();
        assert_eq!(slice.as_ref(), &payload[10..20]);

        let oob = backend
            .read_range(&stream_ref, ByteRange { start: 64, end: 64 })
            .await;
        assert_eq!(oob, Err(BackendError::RangeNotSatisfiable));

        let missing = backend
            .file_meta(&StreamRef {
                chat_id: -100999,
                msg_id: 1,
                quality_id: None,
            })
            .await;
        assert_eq!(missing, Err(BackendError::NotFound));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn disk_cache_backend_supports_bin_extension() {
        let dir = make_temp_dir("bin_ext");
        let stream_ref = StreamRef {
            chat_id: -100111222333,
            msg_id: 9,
            quality_id: None,
        };
        let encoded = encode_stream_ref(&stream_ref).unwrap();
        let payload = b"hello-tgstream-bin-cache";
        std::fs::write(dir.join(format!("{encoded}.bin")), payload).unwrap();

        let backend = DiskCacheBackend::new(&dir);
        assert!(backend.is_range_cached_on_disk(
            &encoded,
            ByteRange {
                start: 0,
                end: (payload.len() - 1) as u64
            }
        ));
        let data = backend
            .read_range(
                &stream_ref,
                ByteRange {
                    start: 6,
                    end: 13,
                },
            )
            .await
            .unwrap();
        assert_eq!(data.as_ref(), b"tgstream");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn disk_cache_backend_open_stream_streams_over_4_mib() {
        let dir = make_temp_dir("stream_large");
        let stream_ref = StreamRef {
            chat_id: -100111222444,
            msg_id: 21,
            quality_id: Some("4k".to_string()),
        };
        let key = format!("{}_{}", stream_ref.chat_id, stream_ref.msg_id);
        let total_size = 5 * 1024 * 1024 + 123;
        let payload: Vec<u8> = (0..total_size).map(|i| (i % 251) as u8).collect();
        std::fs::write(dir.join(&key), &payload).unwrap();

        let backend = DiskCacheBackend::new(&dir);
        let opened = backend
            .open_stream(&stream_ref, None, false, false)
            .await
            .unwrap();
        match opened {
            StreamOpenResult::Stream { meta, range, body } => {
                assert_eq!(meta.file_size, total_size as u64);
                assert_eq!(
                    range,
                    ByteRange {
                        start: 0,
                        end: (total_size - 1) as u64,
                    }
                );
                let collected = axum::body::to_bytes(
                    axum::body::Body::from_stream(body),
                    total_size + 1024,
                )
                .await
                .unwrap();
                assert_eq!(collected.len(), total_size);
                assert_eq!(collected.as_ref(), payload.as_slice());
            }
            _ => panic!("expected StreamOpenResult::Stream"),
        }

        // With allow_accel=true, returns Accel without spawning a reader task.
        let accel = backend
            .open_stream(&stream_ref, Some(RangeSpec::FromTo(0, 1023)), false, true)
            .await
            .unwrap();
        match accel {
            StreamOpenResult::Accel { accel_path, range, .. } => {
                assert_eq!(accel_path, format!("{X_ACCEL_CACHE_PREFIX}{key}"));
                assert_eq!(range, ByteRange { start: 0, end: 1023 });
            }
            _ => panic!("expected StreamOpenResult::Accel"),
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}

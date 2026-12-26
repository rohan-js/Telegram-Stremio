//! Streaming backend abstraction and disk-cache implementation for `/dl-rs/` and `/dl/`.
//!
//! Uses boxed pinned futures (`BoxFuture`) to avoid an `async-trait` dependency.

use crate::url_codec::{encode_stream_ref, StreamRef};
use axum::body::Bytes;
use std::future::Future;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

/// Boxed, `Send` future alias used by [`StreamBackend`] methods.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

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

    fn resolve_stream_path(&self, stream_ref: &StreamRef) -> Option<PathBuf> {
        let canonical_key = format!("{}_{}", stream_ref.chat_id, stream_ref.msg_id);
        if let Some(p) = self.resolve_key_path(&canonical_key) {
            return Some(p);
        }
        if let Ok(encoded) = encode_stream_ref(stream_ref) {
            return self.resolve_key_path(&encoded);
        }
        None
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
}

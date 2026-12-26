//! Axum `0.8.9` control-plane router.
//!
//! Routes:
//! - `GET /healthz`
//! - `GET /internal/health`
//! - `GET /internal/stats`
//! - `GET /internal/metrics`
//! - `POST /internal/warm`
//! - `GET /dl/{token}/{id}/{name}` & `HEAD /dl/{token}/{id}/{name}`
//! - `GET /dl-rs/{token}/{id}/{name}` & `HEAD /dl-rs/{token}/{id}/{name}`
//! - `GET /nuvio/{token}/collections/{bucket}.json` (5 buckets)

use crate::auth::{verify_link_signature, verify_token_in_set, AuthConfig};
use crate::backend::{BackendError, ByteRange, ByteStream, StreamBackend, StreamOpenResult};
use crate::telemetry::{FlightRecorder, METRICS};
use crate::url_codec::{decode_stream_ref, StreamRef};
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_core::Stream;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

/// Nginx X-Accel-Redirect internal cache location prefix for `/dl-rs/`.
pub const X_ACCEL_CACHE_PREFIX: &str = "/_cache_rs/";

/// Maximum bytes read into memory in a single direct (non-X-Accel) HTTP response (4 MiB).
pub const MAX_DIRECT_RANGE_BYTES: u64 = 4 * 1024 * 1024;

/// All 5 supported Nuvio collection buckets.
pub const NUVIO_BUCKETS: [&str; 5] = ["full", "discover", "ott", "franchises", "spotlight"];

#[derive(Clone)]
pub struct AppState {
    pub auth: AuthConfig,
    pub valid_tokens: Vec<String>,
    pub flight_recorder: Arc<FlightRecorder>,
    pub x_accel_enabled: bool,
    pub backend: Option<Arc<dyn StreamBackend>>,
    pub cache_dir: Option<PathBuf>,
}

impl Default for AppState {
    fn default() -> Self {
        Self {
            auth: AuthConfig::default(),
            valid_tokens: Vec::new(),
            flight_recorder: Arc::new(FlightRecorder::default()),
            x_accel_enabled: true,
            backend: None,
            cache_dir: None,
        }
    }
}

/// Parsed RFC 9110 single byte-range specifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeSpec {
    FromTo(u64, u64),
    From(u64),
    Suffix(u64),
}

struct ActiveStreamGuard;

impl ActiveStreamGuard {
    fn new() -> Self {
        METRICS.active_streams.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        METRICS.active_streams.fetch_sub(1, Ordering::Relaxed);
    }
}

struct GuardedByteStream {
    inner: ByteStream,
    _guard: ActiveStreamGuard,
}

impl Stream for GuardedByteStream {
    type Item = Result<Bytes, BackendError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

#[derive(Debug, Deserialize)]
struct WarmRequest {
    chat_id: i64,
    msg_id: i64,
    #[serde(default)]
    quality_id: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct DlQuery {
    pub exp: Option<i64>,
    pub sig: Option<String>,
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
    service: &'static str,
}

#[derive(Debug, Serialize)]
struct StatsResponse {
    active_streams: u64,
    requests_total: u64,
    dl_requests_total: u64,
    dl_rs_requests_total: u64,
    x_accel_hits_total: u64,
}

#[derive(Debug, Serialize)]
struct NuvioCollectionResponse {
    bucket: String,
    addon_id: String,
    collections: Vec<serde_json::Value>,
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/internal/health", get(internal_health))
        .route("/internal/stats", get(internal_stats))
        .route("/internal/metrics", get(internal_metrics))
        .route("/internal/warm", post(internal_warm))
        .route("/dl/{token}/{id}/{name}", get(dl_get).head(dl_head))
        .route(
            "/dl-rs/{token}/{id}/{name}",
            get(dl_rs_get).head(dl_rs_head),
        )
        .route(
            "/nuvio/{token}/collections/{bucket}",
            get(nuvio_collection),
        )
        .with_state(state)
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

async fn healthz() -> Json<HealthResponse> {
    METRICS.requests_total.fetch_add(1, Ordering::Relaxed);
    Json(HealthResponse {
        status: "ok",
        service: "tgstream-control-plane",
    })
}

async fn internal_health() -> Json<HealthResponse> {
    METRICS.requests_total.fetch_add(1, Ordering::Relaxed);
    Json(HealthResponse {
        status: "ok",
        service: "tgstream-control-plane",
    })
}

async fn internal_stats() -> Json<StatsResponse> {
    METRICS.requests_total.fetch_add(1, Ordering::Relaxed);
    Json(StatsResponse {
        active_streams: METRICS.active_streams.load(Ordering::Relaxed),
        requests_total: METRICS.requests_total.load(Ordering::Relaxed),
        dl_requests_total: METRICS.dl_requests_total.load(Ordering::Relaxed),
        dl_rs_requests_total: METRICS.dl_rs_requests_total.load(Ordering::Relaxed),
        x_accel_hits_total: METRICS.x_accel_hits_total.load(Ordering::Relaxed),
    })
}

async fn internal_metrics() -> Response {
    METRICS.requests_total.fetch_add(1, Ordering::Relaxed);
    let body = METRICS.render_prometheus();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}

async fn internal_warm(State(state): State<AppState>, Json(req): Json<WarmRequest>) -> Response {
    METRICS.requests_total.fetch_add(1, Ordering::Relaxed);
    let Some(backend) = state.backend else {
        return (StatusCode::SERVICE_UNAVAILABLE, "backend unavailable").into_response();
    };
    let stream_ref = StreamRef {
        chat_id: req.chat_id,
        msg_id: req.msg_id,
        quality_id: req.quality_id,
    };
    tokio::spawn(async move {
        let _ = backend.warm_stream(&stream_ref).await;
    });
    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({ "status": "accepted" })),
    )
        .into_response()
}

/// Parse a single RFC 9110 `Range: bytes=...` header value into a [`RangeSpec`].
pub fn parse_range_spec(value: &str) -> Result<Option<RangeSpec>, ()> {
    let trimmed = value.trim();
    let Some(spec) = trimmed.strip_prefix("bytes=") else {
        return Err(());
    };
    if spec.contains(',') {
        // Multi-range not supported on single-object streaming path.
        return Err(());
    }
    let Some((start_s, end_s)) = spec.split_once('-') else {
        return Err(());
    };
    if start_s.is_empty() && end_s.is_empty() {
        return Err(());
    }
    if start_s.is_empty() {
        let suffix: u64 = end_s.parse().map_err(|_| ())?;
        if suffix == 0 {
            return Err(());
        }
        return Ok(Some(RangeSpec::Suffix(suffix)));
    }
    let start: u64 = start_s.parse().map_err(|_| ())?;
    if end_s.is_empty() {
        return Ok(Some(RangeSpec::From(start)));
    }
    let end: u64 = end_s.parse().map_err(|_| ())?;
    if end < start {
        return Err(());
    }
    Ok(Some(RangeSpec::FromTo(start, end)))
}

/// Resolve a parsed [`RangeSpec`] against a known `file_size` into an inclusive [`ByteRange`].
pub fn resolve_range(spec: RangeSpec, file_size: u64) -> Result<ByteRange, ()> {
    if file_size == 0 {
        return Err(());
    }
    match spec {
        RangeSpec::FromTo(start, end) => {
            if start >= file_size {
                return Err(());
            }
            Ok(ByteRange {
                start,
                end: end.min(file_size - 1),
            })
        }
        RangeSpec::From(start) => {
            if start >= file_size {
                return Err(());
            }
            Ok(ByteRange {
                start,
                end: file_size - 1,
            })
        }
        RangeSpec::Suffix(n) => {
            if n == 0 {
                return Err(());
            }
            let start = file_size.saturating_sub(n);
            Ok(ByteRange {
                start,
                end: file_size - 1,
            })
        }
    }
}

/// Validate a single RFC 9110 `Range: bytes=start-end` header value.
/// Returns `Ok(Some((start, end_opt)))` for valid single byte range, `Ok(None)` if absent,
/// or `Err(())` for malformed/unsatisfiable ranges.
pub fn parse_range_header(value: &str) -> Result<Option<(u64, Option<u64>)>, ()> {
    match parse_range_spec(value)? {
        None => Ok(None),
        Some(RangeSpec::FromTo(start, end)) => Ok(Some((start, Some(end)))),
        Some(RangeSpec::From(start)) => Ok(Some((start, None))),
        Some(RangeSpec::Suffix(_)) => Ok(Some((0, None))),
    }
}

fn backend_error_response(err: BackendError, file_size: Option<u64>) -> Response {
    match err {
        BackendError::NotFound => (StatusCode::NOT_FOUND, "stream not found").into_response(),
        BackendError::RangeNotSatisfiable => {
            let mut resp_headers = HeaderMap::new();
            if let Some(size) = file_size {
                if let Ok(val) = HeaderValue::from_str(&format!("bytes */{size}")) {
                    resp_headers.insert(header::CONTENT_RANGE, val);
                }
            }
            (
                StatusCode::RANGE_NOT_SATISFIABLE,
                resp_headers,
                "range not satisfiable",
            )
                .into_response()
        }
        BackendError::Unavailable => {
            (StatusCode::SERVICE_UNAVAILABLE, "backend unavailable").into_response()
        }
        BackendError::Upstream(msg) => (StatusCode::BAD_GATEWAY, msg).into_response(),
    }
}

fn set_content_headers(
    resp_headers: &mut HeaderMap,
    mime_type: &str,
    content_len: u64,
    partial_range: Option<(ByteRange, u64)>,
) {
    resp_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    let ct = HeaderValue::from_str(mime_type)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    resp_headers.insert(header::CONTENT_TYPE, ct);
    if let Ok(val) = HeaderValue::from_str(&content_len.to_string()) {
        resp_headers.insert(header::CONTENT_LENGTH, val);
    }
    if let Some((range, file_size)) = partial_range {
        if let Ok(val) =
            HeaderValue::from_str(&format!("bytes {}-{}/{file_size}", range.start, range.end))
        {
            resp_headers.insert(header::CONTENT_RANGE, val);
        }
    }
}

async fn handle_dl(
    state: AppState,
    token: String,
    id: String,
    _name: String,
    query: DlQuery,
    headers: HeaderMap,
    is_head: bool,
    is_rs: bool,
) -> Response {
    METRICS.requests_total.fetch_add(1, Ordering::Relaxed);
    if is_rs {
        METRICS.dl_rs_requests_total.fetch_add(1, Ordering::Relaxed);
    } else {
        METRICS.dl_requests_total.fetch_add(1, Ordering::Relaxed);
    }

    if verify_token_in_set(&token, &state.valid_tokens).is_err() {
        METRICS.auth_failures_total.fetch_add(1, Ordering::Relaxed);
        state
            .flight_recorder
            .record(&format!("auth fail token={token} id={id}"));
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }

    if let Err(err) = verify_link_signature(
        &state.auth,
        &token,
        &id,
        query.exp,
        query.sig.as_deref(),
        unix_now(),
    ) {
        METRICS.auth_failures_total.fetch_add(1, Ordering::Relaxed);
        state
            .flight_recorder
            .record(&format!("sig fail id={id} err={err}"));
        return (StatusCode::FORBIDDEN, err.to_string()).into_response();
    }

    let Ok(stream_ref) = decode_stream_ref(&id) else {
        return (StatusCode::BAD_REQUEST, "invalid stream id").into_response();
    };

    let active = ActiveStreamGuard::new();

    if let Some(ref backend) = state.backend {
        let range_spec =
            if let Some(raw_range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
                match parse_range_spec(raw_range) {
                    Ok(spec) => spec,
                    Err(()) => {
                        return (
                            StatusCode::RANGE_NOT_SATISFIABLE,
                            "range not satisfiable",
                        )
                            .into_response();
                    }
                }
            } else {
                None
            };

        let is_partial = range_spec.is_some();
        let status = if is_partial {
            METRICS.range_requests_total.fetch_add(1, Ordering::Relaxed);
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        };

        let allow_accel = is_rs && state.x_accel_enabled;
        let opened = match backend
            .open_stream(&stream_ref, range_spec, is_head, allow_accel)
            .await
        {
            Ok(res) => res,
            Err(BackendError::RangeNotSatisfiable) => {
                let size = backend.file_meta(&stream_ref).await.ok().map(|m| m.file_size);
                return backend_error_response(BackendError::RangeNotSatisfiable, size);
            }
            Err(err) => return backend_error_response(err, None),
        };

        let mut resp_headers = HeaderMap::new();
        match opened {
            StreamOpenResult::Accel {
                meta,
                range,
                accel_path,
            } => {
                set_content_headers(
                    &mut resp_headers,
                    &meta.mime_type,
                    range.len(),
                    is_partial.then_some((range, meta.file_size)),
                );
                if let Ok(val) = HeaderValue::from_str(&accel_path) {
                    resp_headers.insert("x-accel-redirect", val);
                    METRICS.x_accel_hits_total.fetch_add(1, Ordering::Relaxed);
                }
                return (status, resp_headers, "").into_response();
            }
            StreamOpenResult::Head { meta, range } => {
                let content_len = if meta.file_size == 0 { 0 } else { range.len() };
                let head_status = if meta.file_size == 0 {
                    StatusCode::OK
                } else {
                    status
                };
                set_content_headers(
                    &mut resp_headers,
                    &meta.mime_type,
                    content_len,
                    (is_partial && meta.file_size > 0).then_some((range, meta.file_size)),
                );
                if is_head {
                    return (head_status, resp_headers).into_response();
                }
                return (head_status, resp_headers, "").into_response();
            }
            StreamOpenResult::Stream { meta, range, body } => {
                set_content_headers(
                    &mut resp_headers,
                    &meta.mime_type,
                    range.len(),
                    is_partial.then_some((range, meta.file_size)),
                );
                resp_headers.insert(
                    header::HeaderName::from_static("x-accel-buffering"),
                    HeaderValue::from_static("no"),
                );
                let stream_body = Body::from_stream(GuardedByteStream {
                    inner: body,
                    _guard: active,
                });
                return (status, resp_headers, stream_body).into_response();
            }
        }
    }

    // Fallback lightweight readiness behavior when no StreamBackend is configured.
    let mut range_status = StatusCode::OK;
    if let Some(raw_range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        match parse_range_header(raw_range) {
            Ok(Some(_)) => {
                METRICS.range_requests_total.fetch_add(1, Ordering::Relaxed);
                range_status = StatusCode::PARTIAL_CONTENT;
            }
            Ok(None) => {}
            Err(()) => {
                return (StatusCode::RANGE_NOT_SATISFIABLE, "invalid range").into_response();
            }
        }
    }

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));

    if is_rs && state.x_accel_enabled {
        let accel_path = format!("{X_ACCEL_CACHE_PREFIX}{id}");
        if let Ok(val) = HeaderValue::from_str(&accel_path) {
            resp_headers.insert("x-accel-redirect", val);
            METRICS.x_accel_hits_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    if is_head {
        (range_status, resp_headers).into_response()
    } else {
        (range_status, resp_headers, "").into_response()
    }
}

async fn dl_get(
    State(state): State<AppState>,
    Path((token, id, name)): Path<(String, String, String)>,
    Query(query): Query<DlQuery>,
    headers: HeaderMap,
) -> Response {
    handle_dl(state, token, id, name, query, headers, false, false).await
}

async fn dl_head(
    State(state): State<AppState>,
    Path((token, id, name)): Path<(String, String, String)>,
    Query(query): Query<DlQuery>,
    headers: HeaderMap,
) -> Response {
    handle_dl(state, token, id, name, query, headers, true, false).await
}

async fn dl_rs_get(
    State(state): State<AppState>,
    Path((token, id, name)): Path<(String, String, String)>,
    Query(query): Query<DlQuery>,
    headers: HeaderMap,
) -> Response {
    handle_dl(state, token, id, name, query, headers, false, true).await
}

async fn dl_rs_head(
    State(state): State<AppState>,
    Path((token, id, name)): Path<(String, String, String)>,
    Query(query): Query<DlQuery>,
    headers: HeaderMap,
) -> Response {
    handle_dl(state, token, id, name, query, headers, true, true).await
}

async fn nuvio_collection(
    State(state): State<AppState>,
    Path((token, raw_bucket)): Path<(String, String)>,
) -> Response {
    METRICS.requests_total.fetch_add(1, Ordering::Relaxed);
    METRICS.nuvio_requests_total.fetch_add(1, Ordering::Relaxed);

    let Some(bucket) = raw_bucket.strip_suffix(".json").map(str::to_string) else {
        return (StatusCode::NOT_FOUND, "unknown collection bucket").into_response();
    };

    if verify_token_in_set(&token, &state.valid_tokens).is_err() {
        METRICS.auth_failures_total.fetch_add(1, Ordering::Relaxed);
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }

    if !NUVIO_BUCKETS.contains(&bucket.as_str()) {
        return (StatusCode::NOT_FOUND, "unknown collection bucket").into_response();
    }

    let prefix_len = token.len().min(8);
    let body = NuvioCollectionResponse {
        bucket,
        addon_id: format!("telegram.media.{}", &token[..prefix_len]),
        collections: Vec::new(),
    };
    (StatusCode::OK, Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{BoxFuture, DiskCacheBackend, StreamFileMeta};
    use crate::url_codec::{encode_stream_ref, StreamRef};
    use axum::body::{to_bytes, Body, Bytes};
    use axum::http::Request;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tower::ServiceExt;

    struct MockBackend {
        payload: Vec<u8>,
        cached: bool,
    }

    impl StreamBackend for MockBackend {
        fn file_meta(
            &self,
            _stream_ref: &StreamRef,
        ) -> BoxFuture<'_, Result<StreamFileMeta, BackendError>> {
            let size = self.payload.len() as u64;
            Box::pin(async move {
                Ok(StreamFileMeta {
                    file_size: size,
                    mime_type: "video/mp4".to_string(),
                    file_name: Some("video.mp4".to_string()),
                    dc_id: Some(4),
                })
            })
        }

        fn read_range(
            &self,
            _stream_ref: &StreamRef,
            range: ByteRange,
        ) -> BoxFuture<'_, Result<Bytes, BackendError>> {
            let start = range.start as usize;
            let end = (range.end as usize)
                .checked_add(1)
                .unwrap_or(self.payload.len());
            let slice = if start < self.payload.len() && end <= self.payload.len() && start < end {
                Ok(Bytes::copy_from_slice(&self.payload[start..end]))
            } else {
                Err(BackendError::RangeNotSatisfiable)
            };
            Box::pin(async move { slice })
        }

        fn is_range_cached_on_disk(&self, _cache_key: &str, _range: ByteRange) -> bool {
            self.cached
        }
    }

    fn make_temp_dir(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "tgstream_cp_routes_{label}_{}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn validates_range_header() {
        assert_eq!(parse_range_header("bytes=0-1023"), Ok(Some((0, Some(1023)))));
        assert_eq!(parse_range_header("bytes=512-"), Ok(Some((512, None))));
        assert_eq!(parse_range_header("bytes=-512"), Ok(Some((0, None))));
        assert_eq!(parse_range_header("bytes=-0"), Err(()));
        assert_eq!(parse_range_header("bytes=100-50"), Err(()));
        assert_eq!(parse_range_header("items=0-10"), Err(()));
    }

    #[test]
    fn parses_and_resolves_range_spec() {
        assert_eq!(
            parse_range_spec("bytes=-16"),
            Ok(Some(RangeSpec::Suffix(16)))
        );
        assert_eq!(parse_range_spec("bytes=10-"), Ok(Some(RangeSpec::From(10))));
        assert_eq!(
            parse_range_spec("bytes=2-5"),
            Ok(Some(RangeSpec::FromTo(2, 5)))
        );
        assert_eq!(parse_range_spec("bytes=-0"), Err(()));

        assert_eq!(
            resolve_range(RangeSpec::Suffix(16), 100),
            Ok(ByteRange { start: 84, end: 99 })
        );
        assert_eq!(
            resolve_range(RangeSpec::Suffix(200), 100),
            Ok(ByteRange { start: 0, end: 99 })
        );
        assert_eq!(
            resolve_range(RangeSpec::FromTo(90, 500), 100),
            Ok(ByteRange { start: 90, end: 99 })
        );
        assert_eq!(resolve_range(RangeSpec::From(100), 100), Err(()));
        assert_eq!(resolve_range(RangeSpec::From(0), 0), Err(()));
    }

    #[tokio::test]
    async fn router_handles_health_metrics_dl_rs_and_nuvio() {
        let state = AppState {
            valid_tokens: vec!["validtok123".to_string()],
            ..Default::default()
        };
        let app = build_router(state);

        let health = app
            .clone()
            .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);

        let metrics = app
            .clone()
            .oneshot(
                Request::get("/internal/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(metrics.status(), StatusCode::OK);

        let encoded = encode_stream_ref(&StreamRef {
            chat_id: -1001234567890,
            msg_id: 42,
            quality_id: Some("q1".to_string()),
        })
        .unwrap();

        let dl_rs = app
            .clone()
            .oneshot(
                Request::get(format!("/dl-rs/validtok123/{encoded}/video.mkv"))
                    .header(header::RANGE, "bytes=0-1023")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dl_rs.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            dl_rs.headers().get("x-accel-redirect").unwrap(),
            &format!("/_cache_rs/{encoded}")
        );

        let nuvio_ok = app
            .clone()
            .oneshot(
                Request::get("/nuvio/validtok123/collections/discover.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(nuvio_ok.status(), StatusCode::OK);

        let nuvio_404 = app
            .oneshot(
                Request::get("/nuvio/validtok123/collections/invalid.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(nuvio_404.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn disk_cache_backend_serves_full_partial_head_suffix_and_416() {
        let dir = make_temp_dir("disk_ranges");
        let stream_ref = StreamRef {
            chat_id: -100555666777,
            msg_id: 12,
            quality_id: Some("1080p".to_string()),
        };
        let encoded = encode_stream_ref(&stream_ref).unwrap();
        let payload: Vec<u8> = (0u8..100).collect();
        std::fs::write(dir.join(&encoded), &payload).unwrap();

        let state = AppState {
            valid_tokens: vec!["tok".to_string()],
            x_accel_enabled: false,
            backend: Some(Arc::new(DiskCacheBackend::new(&dir))),
            cache_dir: Some(dir.clone()),
            ..Default::default()
        };
        let app = build_router(state);

        // 200 OK full body
        let full = app
            .clone()
            .oneshot(
                Request::get(format!("/dl-rs/tok/{encoded}/video.bin"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(full.status(), StatusCode::OK);
        assert_eq!(full.headers().get(header::CONTENT_LENGTH).unwrap(), "100");
        assert!(full.headers().get("x-accel-redirect").is_none());
        let full_body = to_bytes(full.into_body(), 1024).await.unwrap();
        assert_eq!(full_body.as_ref(), payload.as_slice());

        // 206 Partial Content
        let partial = app
            .clone()
            .oneshot(
                Request::get(format!("/dl-rs/tok/{encoded}/video.bin"))
                    .header(header::RANGE, "bytes=10-25")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            partial.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes 10-25/100"
        );
        assert_eq!(partial.headers().get(header::CONTENT_LENGTH).unwrap(), "16");
        let partial_body = to_bytes(partial.into_body(), 1024).await.unwrap();
        assert_eq!(partial_body.as_ref(), &payload[10..26]);

        // HEAD (empty body + exact Content-Length)
        let head = app
            .clone()
            .oneshot(
                Request::head(format!("/dl-rs/tok/{encoded}/video.bin"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(head.status(), StatusCode::OK);
        assert_eq!(head.headers().get(header::CONTENT_LENGTH).unwrap(), "100");
        let head_body = to_bytes(head.into_body(), 1024).await.unwrap();
        assert!(head_body.is_empty());

        // Suffix range bytes=-16
        let suffix = app
            .clone()
            .oneshot(
                Request::get(format!("/dl-rs/tok/{encoded}/video.bin"))
                    .header(header::RANGE, "bytes=-16")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(suffix.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            suffix.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes 84-99/100"
        );
        let suffix_body = to_bytes(suffix.into_body(), 1024).await.unwrap();
        assert_eq!(suffix_body.as_ref(), &payload[84..100]);

        // 416 Range Not Satisfiable
        let oob = app
            .oneshot(
                Request::get(format!("/dl-rs/tok/{encoded}/video.bin"))
                    .header(header::RANGE, "bytes=150-200")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(oob.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(
            oob.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes */100"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn x_accel_redirect_only_when_cached_on_disk() {
        let stream_ref = StreamRef {
            chat_id: -100777888999,
            msg_id: 5,
            quality_id: None,
        };
        let encoded = encode_stream_ref(&stream_ref).unwrap();
        let payload = b"0123456789abcdef".to_vec();

        // NOT cached -> stream bytes directly, NO X-Accel-Redirect
        let uncached_app = build_router(AppState {
            valid_tokens: vec!["tok".to_string()],
            x_accel_enabled: true,
            backend: Some(Arc::new(MockBackend {
                payload: payload.clone(),
                cached: false,
            })),
            ..Default::default()
        });
        let resp_uncached = uncached_app
            .oneshot(
                Request::get(format!("/dl-rs/tok/{encoded}/video.mp4"))
                    .header(header::RANGE, "bytes=2-7")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_uncached.status(), StatusCode::PARTIAL_CONTENT);
        assert!(resp_uncached.headers().get("x-accel-redirect").is_none());
        assert_eq!(
            resp_uncached.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes 2-7/16"
        );
        let body = to_bytes(resp_uncached.into_body(), 1024).await.unwrap();
        assert_eq!(body.as_ref(), b"234567");

        // Cached -> emit X-Accel-Redirect, empty body
        let cached_app = build_router(AppState {
            valid_tokens: vec!["tok".to_string()],
            x_accel_enabled: true,
            backend: Some(Arc::new(MockBackend {
                payload,
                cached: true,
            })),
            ..Default::default()
        });
        let resp_cached = cached_app
            .oneshot(
                Request::get(format!("/dl-rs/tok/{encoded}/video.mp4"))
                    .header(header::RANGE, "bytes=2-7")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_cached.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp_cached.headers().get("x-accel-redirect").unwrap(),
            &format!("/_cache_rs/{}_{}", stream_ref.chat_id, stream_ref.msg_id)
        );
        assert_eq!(
            resp_cached.headers().get(header::CONTENT_LENGTH).unwrap(),
            "6"
        );
        let body = to_bytes(resp_cached.into_body(), 1024).await.unwrap();
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn streams_unclamped_over_4_mib_and_sets_no_buffering() {
        let dir = make_temp_dir("unclamped_stream");
        let stream_ref = StreamRef {
            chat_id: -100333444555,
            msg_id: 99,
            quality_id: Some("1080p".to_string()),
        };
        let encoded = encode_stream_ref(&stream_ref).unwrap();
        let total_size = 5 * 1024 * 1024 + 512;
        let payload: Vec<u8> = (0..total_size).map(|i| (i % 253) as u8).collect();
        std::fs::write(dir.join(&encoded), &payload).unwrap();

        let app = build_router(AppState {
            valid_tokens: vec!["tok".to_string()],
            x_accel_enabled: false,
            backend: Some(Arc::new(DiskCacheBackend::new(&dir))),
            cache_dir: Some(dir.clone()),
            ..Default::default()
        });

        let resp = app
            .oneshot(
                Request::get(format!("/dl-rs/tok/{encoded}/movie.mkv"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            &total_size.to_string()
        );
        assert_eq!(resp.headers().get("x-accel-buffering").unwrap(), "no");
        let body = to_bytes(resp.into_body(), total_size + 1024).await.unwrap();
        assert_eq!(body.len(), total_size);
        assert_eq!(body.as_ref(), payload.as_slice());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn internal_warm_returns_202_or_503() {
        let no_backend = build_router(AppState::default());
        let resp_503 = no_backend
            .oneshot(
                Request::post("/internal/warm")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"chat_id":-100123,"msg_id":7}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_503.status(), StatusCode::SERVICE_UNAVAILABLE);

        let with_backend = build_router(AppState {
            backend: Some(Arc::new(MockBackend {
                payload: vec![1, 2, 3],
                cached: false,
            })),
            ..Default::default()
        });
        let resp_202 = with_backend
            .oneshot(
                Request::post("/internal/warm")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"chat_id":-100123,"msg_id":7,"quality_id":"q1"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_202.status(), StatusCode::ACCEPTED);
    }
}

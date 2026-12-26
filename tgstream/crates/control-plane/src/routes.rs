//! Axum `0.8.9` control-plane router.
//!
//! Routes:
//! - `GET /healthz`
//! - `GET /internal/health`
//! - `GET /internal/stats`
//! - `GET /internal/metrics`
//! - `GET /dl/{token}/{id}/{name}` & `HEAD /dl/{token}/{id}/{name}`
//! - `GET /dl-rs/{token}/{id}/{name}` & `HEAD /dl-rs/{token}/{id}/{name}`
//! - `GET /nuvio/{token}/collections/{bucket}.json` (5 buckets)

use crate::auth::{verify_link_signature, verify_token_in_set, AuthConfig};
use crate::telemetry::{FlightRecorder, METRICS};
use crate::url_codec::decode_stream_ref;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Nginx X-Accel-Redirect internal cache location prefix for `/dl-rs/`.
pub const X_ACCEL_CACHE_PREFIX: &str = "/_cache_rs/";

/// All 5 supported Nuvio collection buckets.
pub const NUVIO_BUCKETS: [&str; 5] = ["full", "discover", "ott", "franchises", "spotlight"];

#[derive(Clone)]
pub struct AppState {
    pub auth: AuthConfig,
    pub valid_tokens: Vec<String>,
    pub flight_recorder: Arc<FlightRecorder>,
    pub x_accel_enabled: bool,
}

impl Default for AppState {
    fn default() -> Self {
        Self {
            auth: AuthConfig::default(),
            valid_tokens: Vec::new(),
            flight_recorder: Arc::new(FlightRecorder::default()),
            x_accel_enabled: true,
        }
    }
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

/// Validate a single RFC 9110 `Range: bytes=start-end` header value.
/// Returns `Ok(Some((start, end_opt)))` for valid single byte range, `Ok(None)` if absent,
/// or `Err(())` for malformed/unsatisfiable ranges.
pub fn parse_range_header(value: &str) -> Result<Option<(u64, Option<u64>)>, ()> {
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
        // Suffix byte range bytes=-N (valid syntactic form)
        let _suffix: u64 = end_s.parse().map_err(|_| ())?;
        return Ok(Some((0, None)));
    }
    let start: u64 = start_s.parse().map_err(|_| ())?;
    if end_s.is_empty() {
        return Ok(Some((start, None)));
    }
    let end: u64 = end_s.parse().map_err(|_| ())?;
    if end < start {
        return Err(());
    }
    Ok(Some((start, Some(end))))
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

    if decode_stream_ref(&id).is_err() {
        return (StatusCode::BAD_REQUEST, "invalid stream id").into_response();
    }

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
    use crate::url_codec::{encode_stream_ref, StreamRef};
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[test]
    fn validates_range_header() {
        assert_eq!(parse_range_header("bytes=0-1023"), Ok(Some((0, Some(1023)))));
        assert_eq!(parse_range_header("bytes=512-"), Ok(Some((512, None))));
        assert_eq!(parse_range_header("bytes=-512"), Ok(Some((0, None))));
        assert_eq!(parse_range_header("bytes=100-50"), Err(()));
        assert_eq!(parse_range_header("items=0-10"), Err(()));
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
}

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use clap::Parser;
use serde::Serialize;
use subtle::ConstantTimeEq;
use tokio::io::AsyncWriteExt;
use zeroize::Zeroizing;

/// Live `wg-warp` fwmark shared across VPS hosts. MUST stay `0x5741` (never `0x200`).
pub const WG_WARP_FWMARK: u32 = 0x5741;
pub const DEFAULT_LISTEN_ADDR: &str = "10.77.0.2:9077";
pub const DEFAULT_VAULT_DIR: &str = "/home/ubuntu/stremio_backups/wal-rs";
pub const MAX_VAULT_ARCHIVES: usize = 14;
const MAX_AUTH_SKEW_SECS: u64 = 300;
const SIG_HEADER: &str = "x-tgstream-signature";
const TS_HEADER: &str = "x-tgstream-timestamp";
const KEY_CONTEXT: &str = "tgstream-worker-blake3-hmac-v1";

const _: () = assert!(WG_WARP_FWMARK == 0x5741 && WG_WARP_FWMARK != 0x200);

#[derive(Debug, Parser)]
#[command(name = "tgstream-worker", version, about = "Box B companion egress & encrypted WAL vault daemon")]
struct Cli {
    /// Listen socket address (WireGuard interface on Box B).
    #[arg(long, env = "TGSTREAM_WORKER_LISTEN", default_value = DEFAULT_LISTEN_ADDR)]
    listen: SocketAddr,

    /// Directory for atomic encrypted WAL archive storage.
    #[arg(long, env = "TGSTREAM_VAULT_DIR", default_value = DEFAULT_VAULT_DIR)]
    vault_dir: PathBuf,
}

#[derive(Clone)]
struct AppState {
    auth_key: Arc<Zeroizing<[u8; 32]>>,
    vault_dir: Arc<PathBuf>,
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
    service: &'static str,
    fwmark: String,
    vault_retain: usize,
}

#[derive(Debug, Serialize)]
struct VaultWriteResponse {
    status: &'static str,
    filename: String,
    bytes: usize,
    pruned: usize,
}

fn derive_auth_key(secret: &str) -> Zeroizing<[u8; 32]> {
    let key = blake3::derive_key(KEY_CONTEXT, secret.as_bytes());
    Zeroizing::new(key)
}

fn compute_mac_hex(key: &[u8; 32], timestamp: &str, body: &[u8]) -> String {
    let mut hasher = blake3::Hasher::new_keyed(key);
    hasher.update(timestamp.as_bytes());
    hasher.update(b".");
    hasher.update(body);
    hasher.finalize().to_hex().to_string()
}

fn verify_request_auth(state: &AppState, headers: &HeaderMap, body: &[u8]) -> Result<(), (StatusCode, &'static str)> {
    let sig_hex = headers
        .get(SIG_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or((StatusCode::UNAUTHORIZED, "missing x-tgstream-signature"))?;

    let ts_str = headers
        .get(TS_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .ok_or((StatusCode::UNAUTHORIZED, "missing x-tgstream-timestamp"))?;

    let ts: u64 = ts_str
        .parse()
        .map_err(|_| (StatusCode::UNAUTHORIZED, "invalid timestamp header"))?;

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);

    if now.abs_diff(ts) > MAX_AUTH_SKEW_SECS {
        return Err((StatusCode::UNAUTHORIZED, "request timestamp expired"));
    }

    let expected = compute_mac_hex(&state.auth_key, ts_str, body);
    let provided = sig_hex.to_ascii_lowercase();
    if expected.len() != provided.len() || expected.as_bytes().ct_eq(provided.as_bytes()).unwrap_u8() != 1 {
        return Err((StatusCode::UNAUTHORIZED, "invalid blake3 hmac signature"));
    }

    Ok(())
}

fn sanitize_archive_name(raw: Option<&str>) -> String {
    let fallback = format!(
        "wal-{}.enc",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    );
    let Some(name) = raw else {
        return fallback;
    };
    let filtered: String = name
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .collect();
    if filtered.is_empty() || filtered.contains("..") {
        fallback
    } else if filtered.ends_with(".enc") {
        filtered
    } else {
        format!("{filtered}.enc")
    }
}

async fn atomic_write_vault(vault_dir: &Path, filename: &str, payload: &[u8]) -> Result<usize> {
    tokio::fs::create_dir_all(vault_dir)
        .await
        .with_context(|| format!("failed to create vault dir {}", vault_dir.display()))?;

    let final_path = vault_dir.join(filename);
    let tmp_name = format!(".{filename}.tmp.{}", std::process::id());
    let tmp_path = vault_dir.join(tmp_name);

    let mut file = tokio::fs::File::create(&tmp_path)
        .await
        .with_context(|| format!("failed to create temp archive {}", tmp_path.display()))?;
    file.write_all(payload)
        .await
        .with_context(|| format!("failed to write temp archive {}", tmp_path.display()))?;
    file.sync_all()
        .await
        .with_context(|| format!("failed to fsync temp archive {}", tmp_path.display()))?;
    drop(file);

    tokio::fs::rename(&tmp_path, &final_path)
        .await
        .with_context(|| format!("failed to atomically rename archive to {}", final_path.display()))?;

    prune_old_archives(vault_dir, MAX_VAULT_ARCHIVES).await
}

/// Retains only the newest `keep` `*.enc` archives in `vault_dir` (by mtime, then name).
async fn prune_old_archives(vault_dir: &Path, keep: usize) -> Result<usize> {
    let mut entries = tokio::fs::read_dir(vault_dir).await?;
    let mut archives: Vec<(SystemTime, String, PathBuf)> = Vec::new();

    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.ends_with(".enc") || name.starts_with('.') {
            continue;
        }
        let mtime = entry
            .metadata()
            .await
            .and_then(|m| m.modified())
            .unwrap_or(UNIX_EPOCH);
        archives.push((mtime, name, path));
    }

    if archives.len() <= keep {
        return Ok(0);
    }

    // Sort newest first; break ties deterministically by filename descending.
    archives.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));

    let mut pruned = 0usize;
    for (_, _, path) in archives.into_iter().skip(keep) {
        if let Err(err) = tokio::fs::remove_file(&path).await {
            tracing::warn!(path = %path.display(), error = %err, "failed to prune old WAL archive");
        } else {
            pruned += 1;
        }
    }
    Ok(pruned)
}

async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        service: "tgstream-worker",
        fwmark: format!("0x{WG_WARP_FWMARK:04x}"),
        vault_retain: MAX_VAULT_ARCHIVES,
    })
}

async fn write_wal_archive(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if let Err((code, msg)) = verify_request_auth(&state, &headers, &body) {
        return (code, Json(serde_json::json!({ "error": msg }))).into_response();
    }

    if body.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "empty WAL archive payload" })),
        )
            .into_response();
    }

    let raw_name = headers
        .get("x-tgstream-archive-name")
        .and_then(|v| v.to_str().ok());
    let filename = sanitize_archive_name(raw_name);

    match atomic_write_vault(&state.vault_dir, &filename, &body).await {
        Ok(pruned) => (
            StatusCode::OK,
            Json(VaultWriteResponse {
                status: "stored",
                filename,
                bytes: body.len(),
                pruned,
            }),
        )
            .into_response(),
        Err(err) => {
            tracing::error!(error = %err, "failed to store encrypted WAL archive");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": "vault write failed" })),
            )
                .into_response()
        }
    }
}

fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/vault/wal", post(write_wal_archive))
        .with_state(state)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => tracing::info!("received SIGINT"),
        () = terminate => tracing::info!("received SIGTERM"),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let secret = std::env::var("TGSTREAM_WORKER_SECRET")
        .context("TGSTREAM_WORKER_SECRET environment variable must be set")?;
    let trimmed = secret.trim();
    if trimmed.is_empty() {
        anyhow::bail!("TGSTREAM_WORKER_SECRET must not be empty");
    }

    let state = AppState {
        auth_key: Arc::new(derive_auth_key(trimmed)),
        vault_dir: Arc::new(cli.vault_dir),
    };

    let listener = tokio::net::TcpListener::bind(cli.listen)
        .await
        .with_context(|| format!("failed to bind {}", cli.listen))?;

    tracing::info!(
        listen = %cli.listen,
        fwmark = %format!("0x{WG_WARP_FWMARK:04x}"),
        vault_retain = MAX_VAULT_ARCHIVES,
        "tgstream-worker listening"
    );

    axum::serve(listener, build_router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("tgstream-worker server failed")?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blake3_auth_round_trip() {
        let state = AppState {
            auth_key: Arc::new(derive_auth_key("test-secret-value")),
            vault_dir: Arc::new(PathBuf::from("/tmp/unused")),
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .to_string();
        let body = b"encrypted-wal-bytes";
        let sig = compute_mac_hex(&state.auth_key, &now, body);

        let mut headers = HeaderMap::new();
        headers.insert(SIG_HEADER, sig.parse().unwrap());
        headers.insert(TS_HEADER, now.parse().unwrap());
        assert!(verify_request_auth(&state, &headers, body).is_ok());
        assert!(verify_request_auth(&state, &headers, b"tampered").is_err());
    }

    #[tokio::test]
    async fn vault_prunes_to_newest_14_archives() {
        let dir = std::env::temp_dir().join(format!("tgstream-worker-test-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;

        for i in 0..17u32 {
            let name = format!("wal-2026-12-{i:02}.enc");
            let _ = atomic_write_vault(&dir, &name, b"ciphertext").await.unwrap();
        }

        let mut count = 0usize;
        let mut rd = tokio::fs::read_dir(&dir).await.unwrap();
        while let Some(entry) = rd.next_entry().await.unwrap() {
            if entry.file_name().to_string_lossy().ends_with(".enc") {
                count += 1;
            }
        }
        assert_eq!(count, MAX_VAULT_ARCHIVES);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use serde::Serialize;

#[cfg(feature = "live-mtproto")]
mod live_mtproto;

/// Live `wg-warp` fwmark used by the existing VPS WireGuard policy routing.
/// MUST stay `0x5741` (never `0x200`).
pub const WG_WARP_FWMARK: u32 = 0x5741;

/// Default Unix domain socket path for Nginx canary (`/dl-rs/`).
pub const DEFAULT_UNIX_SOCKET: &str = "/run/tgstream/app.sock";

/// Default isolated Rust cache directory.
pub const DEFAULT_CACHE_DIR: &str = "/mnt/stremio-downloads/cache-rs";

/// Default SQLite database path.
pub const DEFAULT_SQLITE_PATH: &str = "/mnt/stremio-downloads/cache-rs/tgstream.sqlite";

/// Slab/pool defaults tuned for Oracle E2.1.Micro (956 MiB RAM, 160 MiB service cap).
const SLAB_CHUNK_BYTES: usize = 512 * 1024;
const SLAB_POOL_SLOTS: usize = 32;
const MAX_MEMLOCK_BYTES: usize = 64 * 1024 * 1024;

// Compile-time guard against accidentally reusing the deprecated fwmark.
const _: () = assert!(WG_WARP_FWMARK == 0x5741 && WG_WARP_FWMARK != 0x200);

#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static MALLOC_CONF: &[u8] =
    b"narenas:2,dirty_decay_ms:1000,muzzy_decay_ms:0,background_thread:false,tcache_max:16384\0";

#[derive(Debug, Parser)]
#[command(name = "tgstream", version, about = "Rust streaming dataplane for Telegram-Stremio")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the HTTP streaming & control-plane server on a Unix domain socket.
    Serve {
        /// Path to the Unix domain socket.
        #[arg(long, env = "TGSTREAM_UNIX_SOCKET", default_value = DEFAULT_UNIX_SOCKET)]
        unix_socket: PathBuf,
        /// Isolated cache directory for `/dl-rs/`.
        #[arg(long, env = "TGSTREAM_CACHE_DIR", default_value = DEFAULT_CACHE_DIR)]
        cache_dir: PathBuf,
        /// Path to the SQLite metadata database.
        #[arg(long, env = "TGSTREAM_SQLITE_PATH", default_value = DEFAULT_SQLITE_PATH)]
        sqlite_path: PathBuf,
    },
    /// Print compiled slab, pool, allocator, and wg-warp fwmark configuration.
    ProbeInfo,
    /// Query `/dl-rs/healthz` on the local Unix domain socket.
    Health {
        /// Path to the Unix domain socket.
        #[arg(long, env = "TGSTREAM_UNIX_SOCKET", default_value = DEFAULT_UNIX_SOCKET)]
        unix_socket: PathBuf,
    },
    /// Open the SQLite database read-only and print its canonical parity SHA-256 digest.
    VerifyParity {
        /// Path to the SQLite metadata database.
        #[arg(long, env = "TGSTREAM_SQLITE_PATH", default_value = DEFAULT_SQLITE_PATH)]
        sqlite_path: PathBuf,
    },
    /// Report cached file count and total byte size in the isolated cache directory.
    CheckCache {
        /// Isolated cache directory for `/dl-rs/`.
        #[arg(long, env = "TGSTREAM_CACHE_DIR", default_value = DEFAULT_CACHE_DIR)]
        cache_dir: PathBuf,
    },
}

#[derive(Debug, Serialize)]
struct ProbeInfo {
    service: &'static str,
    fwmark_hex: String,
    fwmark_dec: u32,
    slab_chunk_bytes: usize,
    slab_pool_slots: usize,
    slab_total_bytes: usize,
    limit_memlock_bytes: usize,
    allocator: &'static str,
    runtime: &'static str,
    default_unix_socket: &'static str,
}

#[derive(Debug, Serialize)]
struct ParityReport {
    sqlite_path: String,
    parity_sha256: String,
    row_count: usize,
}

#[derive(Debug, Serialize)]
struct CacheReport {
    cache_dir: String,
    exists: bool,
    file_count: u64,
    total_bytes: u64,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::ProbeInfo => print_probe_info(),
        Commands::Serve {
            unix_socket,
            cache_dir,
            sqlite_path,
        } => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("failed to build current-thread Tokio runtime")?;
            rt.block_on(serve_unix(unix_socket, cache_dir, sqlite_path))
        }
        Commands::Health { unix_socket } => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("failed to build current-thread Tokio runtime")?;
            rt.block_on(check_health(unix_socket))
        }
        Commands::VerifyParity { sqlite_path } => verify_parity(sqlite_path),
        Commands::CheckCache { cache_dir } => check_cache(cache_dir),
    }
}

fn print_probe_info() -> Result<()> {
    let info = ProbeInfo {
        service: "tgstream",
        fwmark_hex: format!("0x{WG_WARP_FWMARK:04x}"),
        fwmark_dec: WG_WARP_FWMARK,
        slab_chunk_bytes: SLAB_CHUNK_BYTES,
        slab_pool_slots: SLAB_POOL_SLOTS,
        slab_total_bytes: SLAB_CHUNK_BYTES * SLAB_POOL_SLOTS,
        limit_memlock_bytes: MAX_MEMLOCK_BYTES,
        allocator: if cfg!(target_os = "linux") {
            "tikv-jemalloc (narenas:2,dirty_decay_ms:1000,muzzy_decay_ms:0,background_thread:false,tcache_max:16384)"
        } else {
            "system (non-linux)"
        },
        runtime: "tokio::current_thread",
        default_unix_socket: DEFAULT_UNIX_SOCKET,
    };
    println!("{}", serde_json::to_string_pretty(&info)?);
    Ok(())
}

fn verify_parity(sqlite_path: PathBuf) -> Result<()> {
    let conn = storage::open_reader(&sqlite_path)
        .with_context(|| format!("failed to open sqlite read-only: {}", sqlite_path.display()))?;

    let mut stmt = conn
        .prepare(
            r#"
            SELECT m.tmdb_id,
                   m.imdb_id,
                   COUNT(q.id) AS quality_count,
                   COALESCE(SUM(q.file_size), 0) AS sum_file_size
            FROM media_items m
            LEFT JOIN quality_details q ON q.media_id = m.id
            GROUP BY m.id, m.tmdb_id, m.imdb_id
            ORDER BY m.tmdb_id ASC, m.imdb_id ASC, quality_count ASC, sum_file_size ASC
            "#,
        )
        .context("failed to prepare parity query")?;

    let rows: Vec<storage::ParityRow> = stmt
        .query_map([], |r| {
            Ok(storage::ParityRow {
                tmdb_id: r.get(0)?,
                imdb_id: r.get(1)?,
                quality_count: r.get(2)?,
                sum_file_size: r.get(3)?,
            })
        })
        .context("failed to execute parity query")?
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("failed to read parity rows")?;

    let parity_sha256 = storage::db::compute_parity_digest(&rows);
    let report = ParityReport {
        sqlite_path: sqlite_path.display().to_string(),
        parity_sha256,
        row_count: rows.len(),
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn scan_cache_dir(dir: &Path) -> Result<(u64, u64)> {
    let mut file_count: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut stack = vec![dir.to_path_buf()];

    while let Some(current) = stack.pop() {
        let entries = std::fs::read_dir(&current)
            .with_context(|| format!("failed to read cache directory {}", current.display()))?;
        for entry in entries {
            let entry = entry
                .with_context(|| format!("failed to read entry in {}", current.display()))?;
            let file_type = entry
                .file_type()
                .with_context(|| format!("failed to stat {}", entry.path().display()))?;
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                stack.push(entry.path());
            } else if file_type.is_file() {
                let meta = entry.metadata().with_context(|| {
                    format!("failed to read metadata for {}", entry.path().display())
                })?;
                file_count += 1;
                total_bytes = total_bytes.saturating_add(meta.len());
            }
        }
    }
    Ok((file_count, total_bytes))
}

fn check_cache(cache_dir: PathBuf) -> Result<()> {
    let exists = cache_dir.exists();
    let (file_count, total_bytes) = if exists {
        scan_cache_dir(&cache_dir)?
    } else {
        (0, 0)
    };
    let report = CacheReport {
        cache_dir: cache_dir.display().to_string(),
        exists,
        file_count,
        total_bytes,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

#[cfg(unix)]
async fn serve_unix(
    unix_socket: PathBuf,
    cache_dir: PathBuf,
    sqlite_path: PathBuf,
) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    if let Some(parent) = unix_socket.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("failed to create socket dir {}", parent.display()))?;
    }
    if unix_socket.exists() {
        tokio::fs::remove_file(&unix_socket)
            .await
            .with_context(|| format!("failed to remove stale socket {}", unix_socket.display()))?;
    }

    let listener = tokio::net::UnixListener::bind(&unix_socket)
        .with_context(|| format!("failed to bind unix socket {}", unix_socket.display()))?;

    // Allow Nginx (www-data/ubuntu group) to connect to the socket.
    let perms = std::fs::Permissions::from_mode(0o660);
    std::fs::set_permissions(&unix_socket, perms)
        .with_context(|| format!("failed to chmod unix socket {}", unix_socket.display()))?;

    let mut state = control_plane::AppState::default();
    if let Ok(tok) = std::env::var("DEFAULT_ADDON_TOKEN") {
        let trimmed = tok.trim();
        if !trimmed.is_empty() {
            state.valid_tokens.push(trimmed.to_string());
        }
    }
    state.cache_dir = Some(cache_dir.clone());
    #[cfg(feature = "live-mtproto")]
    let live_backend: Option<std::sync::Arc<live_mtproto::LiveMtprotoBackend>> = {
        if let Some(live) = live_mtproto::LiveMtprotoBackend::from_env(cache_dir.clone()) {
            let live = std::sync::Arc::new(live);
            state.backend = Some(std::sync::Arc::clone(&live) as std::sync::Arc<dyn control_plane::StreamBackend>);
            Some(live)
        } else {
            tracing::info!(
                "live-mtproto feature enabled but API_ID/API_HASH/MULTI_TOKEN* incomplete; falling back to DiskCacheBackend"
            );
            state.backend = Some(std::sync::Arc::new(control_plane::DiskCacheBackend::new(
                cache_dir.clone(),
            )));
            None
        }
    };
    #[cfg(not(feature = "live-mtproto"))]
    {
        state.backend = Some(std::sync::Arc::new(control_plane::DiskCacheBackend::new(
            cache_dir.clone(),
        )));
    }

    let bots = mtproto_core::parse_multi_tokens_from_std_env();
    let mut direct_lanes = 0usize;
    let mut warp_lanes = 0usize;
    let mut relay_lanes = 0usize;
    for bot in &bots {
        match bot.lane {
            mtproto_core::EgressLane::Direct => direct_lanes += 1,
            mtproto_core::EgressLane::Warp => warp_lanes += 1,
            mtproto_core::EgressLane::Relay => relay_lanes += 1,
        }
    }
    tracing::info!(
        cache_dir = %cache_dir.display(),
        cache_dir_exists = cache_dir.exists(),
        sqlite_path = %sqlite_path.display(),
        sqlite_exists = sqlite_path.exists(),
        bot_total = bots.len(),
        bot_direct = direct_lanes,
        bot_warp = warp_lanes,
        bot_relay = relay_lanes,
        "tgstream runtime paths and bot lanes inspected"
    );

    #[cfg(feature = "live-mtproto")]
    if let Some(ref live) = live_backend {
        let w = std::sync::Arc::clone(live);
        tokio::spawn(async move {
            w.warm_pool().await;
        });
    }

    let app = control_plane::build_router(state);
    tracing::info!(
        socket = %unix_socket.display(),
        fwmark = %format!("0x{WG_WARP_FWMARK:04x}"),
        "tgstream listening"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("axum unix server failed")?;

    #[cfg(feature = "live-mtproto")]
    if let Some(live) = live_backend {
        live.flush_bitsets().await;
    }

    let _ = tokio::fs::remove_file(&unix_socket).await;
    tracing::info!("tgstream shutdown complete");
    Ok(())
}

#[cfg(not(unix))]
async fn serve_unix(
    unix_socket: PathBuf,
    _cache_dir: PathBuf,
    _sqlite_path: PathBuf,
) -> Result<()> {
    anyhow::bail!(
        "unix domain socket serving is only supported on Unix targets (requested {})",
        unix_socket.display()
    )
}

#[cfg(unix)]
async fn check_health(unix_socket: PathBuf) -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::UnixStream::connect(&unix_socket)
        .await
        .with_context(|| format!("failed to connect to {}", unix_socket.display()))?;

    stream
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .context("failed to write health request")?;

    let mut buf = Vec::with_capacity(1024);
    stream
        .read_to_end(&mut buf)
        .await
        .context("failed to read health response")?;

    let resp = String::from_utf8_lossy(&buf);
    let status_line = resp.lines().next().unwrap_or_default();
    if status_line.contains(" 200 ") {
        println!("{status_line}");
        Ok(())
    } else {
        anyhow::bail!("unhealthy response from {}: {status_line}", unix_socket.display())
    }
}

#[cfg(not(unix))]
async fn check_health(unix_socket: PathBuf) -> Result<()> {
    anyhow::bail!(
        "unix domain socket health check is only supported on Unix targets (requested {})",
        unix_socket.display()
    )
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => tracing::info!("received SIGINT, shutting down gracefully"),
        () = terminate => tracing::info!("received SIGTERM, shutting down gracefully"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fwmark_matches_wg_warp() {
        assert_eq!(WG_WARP_FWMARK, 0x5741);
        assert_ne!(WG_WARP_FWMARK, 0x200);
    }
}

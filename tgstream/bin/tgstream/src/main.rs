use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use serde::Serialize;

/// Live `wg-warp` fwmark used by the existing VPS WireGuard policy routing.
/// MUST stay `0x5741` (never `0x200`).
pub const WG_WARP_FWMARK: u32 = 0x5741;

/// Default Unix domain socket path for Nginx canary (`/dl-rs/`).
pub const DEFAULT_UNIX_SOCKET: &str = "/run/tgstream/app.sock";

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
    },
    /// Print compiled slab, pool, allocator, and wg-warp fwmark configuration.
    ProbeInfo,
    /// Query `/dl-rs/healthz` on the local Unix domain socket.
    Health {
        /// Path to the Unix domain socket.
        #[arg(long, env = "TGSTREAM_UNIX_SOCKET", default_value = DEFAULT_UNIX_SOCKET)]
        unix_socket: PathBuf,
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
        Commands::Serve { unix_socket } => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("failed to build current-thread Tokio runtime")?;
            rt.block_on(serve_unix(unix_socket))
        }
        Commands::Health { unix_socket } => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("failed to build current-thread Tokio runtime")?;
            rt.block_on(check_health(unix_socket))
        }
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

#[cfg(unix)]
async fn serve_unix(unix_socket: PathBuf) -> Result<()> {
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

    let _ = tokio::fs::remove_file(&unix_socket).await;
    tracing::info!("tgstream shutdown complete");
    Ok(())
}

#[cfg(not(unix))]
async fn serve_unix(unix_socket: PathBuf) -> Result<()> {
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
        .write_all(b"GET /dl-rs/healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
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

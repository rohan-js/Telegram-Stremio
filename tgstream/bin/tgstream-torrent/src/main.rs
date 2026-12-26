#[cfg(feature = "live-torrent")]
mod engine;
mod ipc;
mod magnet;
mod peer_filter;

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;

use crate::ipc::{
    IPC_STATUS_INVALID_FRAME, MAX_READAHEAD_BYTES, PieceWindowController, TorrentIpcFrame,
    dispatch_frame,
};

pub const DEFAULT_IPC_SOCKET: &str = "/run/tgstream-torrent/ipc.sock";
pub const DEFAULT_IDLE_EXIT_SECS: u64 = 60;
#[cfg(feature = "live-torrent")]
pub const DEFAULT_DOWNLOAD_DIR: &str = "/mnt/stremio-downloads/torrents/rs-exp";

#[derive(Debug, Parser)]
#[command(name = "tgstream-torrent", version, about = "On-demand isolated torrent IPC worker")]
struct Cli {
    /// Path to the Unix domain IPC socket.
    #[arg(long, env = "TGSTREAM_TORRENT_SOCKET", default_value = DEFAULT_IPC_SOCKET)]
    socket: PathBuf,

    /// Exit cleanly after this many seconds without IPC traffic.
    #[arg(long, env = "TGSTREAM_TORRENT_IDLE_EXIT_SECS", default_value_t = DEFAULT_IDLE_EXIT_SECS)]
    idle_exit_secs: u64,

    /// Download directory used when compiled with the `live-torrent` feature.
    #[cfg(feature = "live-torrent")]
    #[arg(long, env = "TGSTREAM_TORRENT_DOWNLOAD_DIR", default_value = DEFAULT_DOWNLOAD_DIR)]
    download_dir: PathBuf,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    // Multi-thread runtime with 1 worker thread enables safe `tokio::task::block_in_place`
    // while keeping memory footprint minimal on E2.1.Micro.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(8)
        .enable_all()
        .build()
        .context("failed to build tgstream-torrent Tokio runtime")?;

    rt.block_on(run_worker(cli))
}

#[cfg(unix)]
async fn run_worker(cli: Cli) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    if let Some(parent) = cli.socket.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("failed to create socket dir {}", parent.display()))?;
    }
    if cli.socket.exists() {
        tokio::fs::remove_file(&cli.socket)
            .await
            .with_context(|| format!("failed to remove stale socket {}", cli.socket.display()))?;
    }

    let listener = tokio::net::UnixListener::bind(&cli.socket)
        .with_context(|| format!("failed to bind ipc socket {}", cli.socket.display()))?;
    std::fs::set_permissions(&cli.socket, std::fs::Permissions::from_mode(0o660))
        .with_context(|| format!("failed to chmod ipc socket {}", cli.socket.display()))?;

    let idle_timeout = Duration::from_secs(cli.idle_exit_secs.max(1));
    let mut window = PieceWindowController::new(2 * 1024 * 1024, MAX_READAHEAD_BYTES);
    #[cfg(feature = "live-torrent")]
    tracing::info!(
        download_dir = %cli.download_dir.display(),
        "live-torrent feature enabled"
    );
    tracing::info!(
        socket = %cli.socket.display(),
        idle_exit_secs = cli.idle_exit_secs,
        readahead_cap_bytes = MAX_READAHEAD_BYTES,
        "tgstream-torrent IPC worker ready"
    );

    loop {
        tokio::select! {
            () = shutdown_signal() => {
                tracing::info!("received shutdown signal");
                break;
            }
            accept_res = tokio::time::timeout(idle_timeout, listener.accept()) => {
                match accept_res {
                    Err(_) => {
                        tracing::info!(idle_exit_secs = cli.idle_exit_secs, "idle timer expired, exiting");
                        break;
                    }
                    Ok(Ok((mut stream, _))) => {
                        let mut buf = [0u8; 64];
                        match stream.read_exact(&mut buf).await {
                            Ok(_) => match TorrentIpcFrame::from_bytes(&buf) {
                                Ok(req) => {
                                    let (resp, should_shutdown) = dispatch_frame(&req, &mut window);
                                    let _ = stream.write_all(&resp.to_bytes()).await;
                                    if should_shutdown {
                                        tracing::info!("received IPC SHUTDOWN opcode, exiting");
                                        break;
                                    }
                                }
                                Err(err) => {
                                    tracing::warn!(error = %err, "rejected malformed IPC frame");
                                    let mut resp = TorrentIpcFrame::new(0, 0, 0, 0);
                                    resp.status = IPC_STATUS_INVALID_FRAME;
                                    let _ = stream.write_all(&resp.to_bytes()).await;
                                }
                            },
                            Err(err) => {
                                tracing::warn!(error = %err, "failed to read 64-byte IPC frame");
                            }
                        }
                    }
                    Ok(Err(err)) => {
                        tracing::error!(error = %err, "ipc accept error");
                    }
                }
            }
        }
    }

    let _ = tokio::fs::remove_file(&cli.socket).await;
    Ok(())
}

#[cfg(not(unix))]
async fn run_worker(cli: Cli) -> Result<()> {
    anyhow::bail!(
        "tgstream-torrent Unix socket IPC is only supported on Unix targets (requested {})",
        cli.socket.display()
    )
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
        () = ctrl_c => {}
        () = terminate => {}
    }
}

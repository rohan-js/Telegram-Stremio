//! SQLite 3.55.0 storage engine tuned for the 956 MiB Oracle Micro VPS.
//!
//! Architecture:
//! - Thread 2 sole writer actor behind a bounded `flume` channel, coalescing
//!   deferred writes for up to 250 ms or flushing immediately when requested.
//! - Multi-reader pool via [`open_reader`] with `query_only=ON` and `mmap_size=0`.
//! - Exact memory-safe PRAGMAs: `journal_mode=WAL`, `page_size=4096`,
//!   `synchronous=NORMAL`, `mmap_size=0`, writer `cache_size=-4096`,
//!   reader `cache_size=-2048`, `temp_store=FILE`, `wal_autocheckpoint=0`,
//!   `busy_timeout=5000`, `foreign_keys=ON`.

use std::path::{Path, PathBuf};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use flume::{bounded, Receiver, RecvTimeoutError, Sender};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::schema::initialize_schema;
use crate::wal_shipper::nightly_scrub_sql;
use crate::StorageError;

/// Default coalescing window for deferred writer-actor mutations.
pub const WRITER_COALESCE_WINDOW: Duration = Duration::from_millis(250);

/// Default bounded capacity for the writer command queue.
pub const WRITER_QUEUE_CAPACITY: usize = 512;

/// Minimum progress percentage (inclusive) for Continue Watching.
pub const CONTINUE_WATCHING_MIN_PCT: f64 = 2.0;

/// Maximum progress percentage (inclusive) for Continue Watching.
pub const CONTINUE_WATCHING_MAX_PCT: f64 = 89.9;

/// Minimum progress percentage (inclusive) for Up Next.
pub const UP_NEXT_MIN_PCT: f64 = 90.0;

const WRITER_PRAGMAS_SQL: &str = "\
PRAGMA journal_mode=WAL;\
PRAGMA page_size=4096;\
PRAGMA synchronous=NORMAL;\
PRAGMA mmap_size=0;\
PRAGMA cache_size=-4096;\
PRAGMA temp_store=FILE;\
PRAGMA wal_autocheckpoint=0;\
PRAGMA busy_timeout=5000;\
PRAGMA foreign_keys=ON;\
";

const READER_PRAGMAS_SQL: &str = "\
PRAGMA query_only=ON;\
PRAGMA mmap_size=0;\
PRAGMA cache_size=-2048;\
PRAGMA temp_store=FILE;\
PRAGMA busy_timeout=5000;\
PRAGMA foreign_keys=ON;\
";

/// Configuration for [`StorageEngine`].
#[derive(Debug, Clone)]
pub struct StorageConfig {
    pub db_path: PathBuf,
    pub queue_capacity: usize,
    pub coalesce_window: Duration,
}

impl StorageConfig {
    pub fn new(db_path: impl Into<PathBuf>) -> Self {
        Self {
            db_path: db_path.into(),
            queue_capacity: WRITER_QUEUE_CAPACITY,
            coalesce_window: WRITER_COALESCE_WINDOW,
        }
    }
}

/// Core `media_items` record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MediaItem {
    pub id: i64,
    pub tmdb_id: i64,
    pub imdb_id: String,
    pub media_type: String,
    pub title: String,
    pub original_title: String,
    pub overview: String,
    pub release_year: Option<i64>,
    pub genres_json: String,
    pub languages_json: String,
    pub poster_url: String,
    pub backdrop_url: String,
    pub rating: f64,
    pub is_visible: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Core `api_tokens` record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiToken {
    pub token: String,
    pub user_id: Option<i64>,
    pub label: String,
    pub is_revoked: bool,
    pub scopes_json: String,
    pub expires_at: Option<i64>,
    pub last_used_at: Option<i64>,
    pub created_at: i64,
}

/// Core `user_activity` playback record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UserActivity {
    pub token: String,
    pub media_id: i64,
    pub episode_id: Option<i64>,
    pub media_type: String,
    pub position_sec: f64,
    pub duration_sec: f64,
    pub progress_pct: f64,
    pub last_play_at: i64,
    pub client_ip: String,
}

/// Core `anime_episode_mappings` record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnimeEpisodeMapping {
    pub provider: String,
    pub provider_id: String,
    pub tmdb_id: i64,
    pub imdb_id: String,
    pub season_number: i64,
    pub episode_offset: i64,
    pub episode_map_json: String,
    pub updated_at: i64,
}

/// Core `file_refs` record caching Telegram MTProto file references.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileRef {
    pub chat_id: i64,
    pub message_id: i64,
    pub dc_id: i64,
    pub file_id: i64,
    pub access_hash: i64,
    pub file_ref_blob: Vec<u8>,
    pub refreshed_at: i64,
    pub expires_at: Option<i64>,
    pub is_stale: bool,
}

/// Canonical tuple included in [`verify_parity_digest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParityRow {
    pub tmdb_id: i64,
    pub imdb_id: String,
    pub quality_count: i64,
    pub sum_file_size: i64,
}

type WriteTask = Box<dyn FnOnce(&Connection) -> Result<(), StorageError> + Send + 'static>;

enum WriteCmd {
    Deferred(WriteTask),
    Immediate {
        task: WriteTask,
        ack: Sender<Result<(), StorageError>>,
    },
    Flush(Sender<Result<(), StorageError>>),
    Shutdown(Sender<Result<(), StorageError>>),
}

/// Opens a writer connection with the exact 956 MiB PRAGMAs and initializes
/// the schema if needed.
fn open_writer(path: &Path) -> Result<Connection, StorageError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let conn = Connection::open(path)?;
    conn.execute_batch(WRITER_PRAGMAS_SQL)?;
    initialize_schema(&conn)?;
    Ok(conn)
}

/// Opens a read-only SQLite connection (`query_only=ON`, `mmap_size=0`,
/// `cache_size=-2048`).
pub fn open_reader(path: &Path) -> Result<Connection, StorageError> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.execute_batch(READER_PRAGMAS_SQL)?;
    Ok(conn)
}

fn flush_batch(conn: &mut Connection, batch: &mut Vec<WriteTask>) -> Result<(), StorageError> {
    if batch.is_empty() {
        return Ok(());
    }
    let tx = conn.transaction()?;
    for task in batch.drain(..) {
        task(&tx)?;
    }
    tx.commit()?;
    Ok(())
}

fn run_writer_loop(
    mut conn: Connection,
    rx: Receiver<WriteCmd>,
    coalesce_window: Duration,
) {
    let mut pending: Vec<WriteTask> = Vec::new();

    loop {
        let recv_result = if pending.is_empty() {
            rx.recv().map_err(|_| RecvTimeoutError::Disconnected)
        } else {
            rx.recv_timeout(coalesce_window)
        };

        match recv_result {
            Ok(WriteCmd::Deferred(task)) => {
                pending.push(task);
                if pending.len() >= 128 {
                    if let Err(err) = flush_batch(&mut conn, &mut pending) {
                        tracing::error!(error = %err, "deferred sqlite batch flush failed");
                    }
                }
            }
            Ok(WriteCmd::Immediate { task, ack }) => {
                let mut res = flush_batch(&mut conn, &mut pending);
                if res.is_ok() {
                    res = (|| -> Result<(), StorageError> {
                        let tx = conn.transaction()?;
                        task(&tx)?;
                        tx.commit()?;
                        Ok(())
                    })();
                }
                let _ = ack.send(res);
            }
            Ok(WriteCmd::Flush(ack)) => {
                let res = flush_batch(&mut conn, &mut pending);
                let _ = ack.send(res);
            }
            Ok(WriteCmd::Shutdown(ack)) => {
                let res = flush_batch(&mut conn, &mut pending);
                let _ = ack.send(res);
                break;
            }
            Err(RecvTimeoutError::Timeout) => {
                if let Err(err) = flush_batch(&mut conn, &mut pending) {
                    tracing::error!(error = %err, "coalesced sqlite batch flush failed");
                }
            }
            Err(RecvTimeoutError::Disconnected) => {
                if let Err(err) = flush_batch(&mut conn, &mut pending) {
                    tracing::error!(error = %err, "final sqlite batch flush failed on disconnect");
                }
                break;
            }
        }
    }
}

/// Sole-writer SQLite engine backed by a dedicated background actor thread.
pub struct StorageEngine {
    db_path: PathBuf,
    writer_tx: Sender<WriteCmd>,
    writer_handle: Option<JoinHandle<()>>,
}

impl StorageEngine {
    /// Opens the database, applies the 956 MiB PRAGMAs, creates all 27 tables +
    /// `media_fts`, and spawns Thread 2 (the sole writer actor).
    pub fn open(config: StorageConfig) -> Result<Self, StorageError> {
        let conn = open_writer(&config.db_path)?;
        let (writer_tx, writer_rx) = bounded(config.queue_capacity);
        let coalesce_window = config.coalesce_window;

        let writer_handle = thread::Builder::new()
            .name("tgstream-sqlite-writer".to_string())
            .spawn(move || run_writer_loop(conn, writer_rx, coalesce_window))
            .map_err(StorageError::Io)?;

        Ok(Self {
            db_path: config.db_path,
            writer_tx,
            writer_handle: Some(writer_handle),
        })
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Opens a read-only reader connection against this engine's database file.
    pub fn open_reader(&self) -> Result<Connection, StorageError> {
        open_reader(&self.db_path)
    }

    /// Enqueues a write task to be coalesced within the 250 ms writer window.
    pub fn write_deferred<F>(&self, task: F) -> Result<(), StorageError>
    where
        F: FnOnce(&Connection) -> Result<(), StorageError> + Send + 'static,
    {
        self.writer_tx
            .send(WriteCmd::Deferred(Box::new(task)))
            .map_err(|_| StorageError::WriterClosed)
    }

    /// Executes a write task immediately on the writer actor and waits for commit.
    pub fn write_immediate<F>(&self, task: F) -> Result<(), StorageError>
    where
        F: FnOnce(&Connection) -> Result<(), StorageError> + Send + 'static,
    {
        let (ack_tx, ack_rx) = bounded(1);
        self.writer_tx
            .send(WriteCmd::Immediate {
                task: Box::new(task),
                ack: ack_tx,
            })
            .map_err(|_| StorageError::WriterClosed)?;
        ack_rx
            .recv()
            .map_err(|e| StorageError::Channel(e.to_string()))?
    }

    /// Forces all queued deferred writes to commit immediately.
    pub fn flush(&self) -> Result<(), StorageError> {
        let (ack_tx, ack_rx) = bounded(1);
        self.writer_tx
            .send(WriteCmd::Flush(ack_tx))
            .map_err(|_| StorageError::WriterClosed)?;
        ack_rx
            .recv()
            .map_err(|e| StorageError::Channel(e.to_string()))?
    }

    /// Runs a manual `PRAGMA wal_checkpoint(TRUNCATE)` on the writer actor.
    pub fn checkpoint_truncate(&self) -> Result<(i64, i64, i64), StorageError> {
        let (res_tx, res_rx) = bounded(1);
        self.write_immediate(move |conn| {
            let row = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
            })?;
            let _ = res_tx.send(row);
            Ok(())
        })?;
        res_rx
            .recv()
            .map_err(|e| StorageError::Channel(e.to_string()))
    }

    /// Runs [`nightly_scrub_sql`] against this database (intended for a cloned
    /// snapshot prior to off-site WAL/backup shipping).
    pub fn run_nightly_scrub(&self) -> Result<(), StorageError> {
        self.write_immediate(|conn| {
            conn.execute_batch(nightly_scrub_sql())?;
            Ok(())
        })
    }

    // ------------------------------------------------------------------------
    // CRUD: media_items & FTS5
    // ------------------------------------------------------------------------

    pub fn upsert_media_item(&self, item: MediaItem) -> Result<i64, StorageError> {
        let (id_tx, id_rx) = bounded(1);
        self.write_immediate(move |conn| {
            conn.execute(
                r#"
                INSERT INTO media_items (
                    tmdb_id, imdb_id, media_type, title, original_title, overview,
                    release_year, genres_json, languages_json, poster_url, backdrop_url,
                    rating, is_visible, created_at, updated_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
                ON CONFLICT(tmdb_id, media_type) DO UPDATE SET
                    imdb_id = excluded.imdb_id,
                    title = excluded.title,
                    original_title = excluded.original_title,
                    overview = excluded.overview,
                    release_year = excluded.release_year,
                    genres_json = excluded.genres_json,
                    languages_json = excluded.languages_json,
                    poster_url = excluded.poster_url,
                    backdrop_url = excluded.backdrop_url,
                    rating = excluded.rating,
                    is_visible = excluded.is_visible,
                    updated_at = excluded.updated_at
                "#,
                params![
                    item.tmdb_id,
                    item.imdb_id,
                    item.media_type,
                    item.title,
                    item.original_title,
                    item.overview,
                    item.release_year,
                    item.genres_json,
                    item.languages_json,
                    item.poster_url,
                    item.backdrop_url,
                    item.rating,
                    i64::from(item.is_visible),
                    item.created_at,
                    item.updated_at,
                ],
            )?;
            let id: i64 = conn.query_row(
                "SELECT id FROM media_items WHERE tmdb_id = ?1 AND media_type = ?2",
                params![item.tmdb_id, item.media_type],
                |r| r.get(0),
            )?;
            let _ = id_tx.send(id);
            Ok(())
        })?;
        id_rx
            .recv()
            .map_err(|e| StorageError::Channel(e.to_string()))
    }

    pub fn get_media_item_by_tmdb(
        &self,
        tmdb_id: i64,
        media_type: &str,
    ) -> Result<Option<MediaItem>, StorageError> {
        let conn = self.open_reader()?;
        conn.query_row(
            r#"
            SELECT id, tmdb_id, imdb_id, media_type, title, original_title, overview,
                   release_year, genres_json, languages_json, poster_url, backdrop_url,
                   rating, is_visible, created_at, updated_at
            FROM media_items
            WHERE tmdb_id = ?1 AND media_type = ?2
            "#,
            params![tmdb_id, media_type],
            map_media_item,
        )
        .optional()
        .map_err(StorageError::from)
    }

    pub fn delete_media_item(&self, id: i64) -> Result<(), StorageError> {
        self.write_immediate(move |conn| {
            conn.execute("DELETE FROM media_items WHERE id = ?1", params![id])?;
            Ok(())
        })
    }

    pub fn search_media_fts(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<MediaItem>, StorageError> {
        let conn = self.open_reader()?;
        let mut stmt = conn.prepare(
            r#"
            SELECT m.id, m.tmdb_id, m.imdb_id, m.media_type, m.title, m.original_title,
                   m.overview, m.release_year, m.genres_json, m.languages_json, m.poster_url,
                   m.backdrop_url, m.rating, m.is_visible, m.created_at, m.updated_at
            FROM media_fts f
            JOIN media_items m ON m.id = f.rowid
            WHERE media_fts MATCH ?1
            ORDER BY bm25(media_fts)
            LIMIT ?2
            "#,
        )?;
        let rows = stmt
            .query_map(params![query, limit as i64], map_media_item)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    // ------------------------------------------------------------------------
    // CRUD: api_tokens
    // ------------------------------------------------------------------------

    pub fn upsert_api_token(&self, token: ApiToken) -> Result<(), StorageError> {
        self.write_immediate(move |conn| {
            conn.execute(
                r#"
                INSERT INTO api_tokens (
                    token, user_id, label, is_revoked, scopes_json,
                    expires_at, last_used_at, created_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ON CONFLICT(token) DO UPDATE SET
                    user_id = excluded.user_id,
                    label = excluded.label,
                    is_revoked = excluded.is_revoked,
                    scopes_json = excluded.scopes_json,
                    expires_at = excluded.expires_at,
                    last_used_at = excluded.last_used_at
                "#,
                params![
                    token.token,
                    token.user_id,
                    token.label,
                    i64::from(token.is_revoked),
                    token.scopes_json,
                    token.expires_at,
                    token.last_used_at,
                    token.created_at,
                ],
            )?;
            Ok(())
        })
    }

    pub fn get_api_token(&self, token: &str) -> Result<Option<ApiToken>, StorageError> {
        let conn = self.open_reader()?;
        conn.query_row(
            r#"
            SELECT token, user_id, label, is_revoked, scopes_json,
                   expires_at, last_used_at, created_at
            FROM api_tokens
            WHERE token = ?1
            "#,
            params![token],
            |r| {
                Ok(ApiToken {
                    token: r.get(0)?,
                    user_id: r.get(1)?,
                    label: r.get(2)?,
                    is_revoked: r.get::<_, i64>(3)? != 0,
                    scopes_json: r.get(4)?,
                    expires_at: r.get(5)?,
                    last_used_at: r.get(6)?,
                    created_at: r.get(7)?,
                })
            },
        )
        .optional()
        .map_err(StorageError::from)
    }

    pub fn revoke_api_token(&self, token: String) -> Result<(), StorageError> {
        self.write_immediate(move |conn| {
            conn.execute(
                "UPDATE api_tokens SET is_revoked = 1 WHERE token = ?1",
                params![token],
            )?;
            Ok(())
        })
    }

    // ------------------------------------------------------------------------
    // CRUD: user_activity (Continue Watching 2%..89.9%, Up Next >= 90%)
    // ------------------------------------------------------------------------

    pub fn upsert_user_activity(&self, activity: UserActivity) -> Result<(), StorageError> {
        self.write_immediate(move |conn| {
            // Note: SQLite UNIQUE treats NULLs as distinct, so normalize episode_id
            // conflicts via explicit update-then-insert when episode_id IS NULL.
            let updated = if activity.episode_id.is_none() {
                conn.execute(
                    r#"
                    UPDATE user_activity
                    SET media_type = ?1, position_sec = ?2, duration_sec = ?3,
                        progress_pct = ?4, last_play_at = ?5, client_ip = ?6
                    WHERE token = ?7 AND media_id = ?8 AND episode_id IS NULL
                    "#,
                    params![
                        activity.media_type,
                        activity.position_sec,
                        activity.duration_sec,
                        activity.progress_pct,
                        activity.last_play_at,
                        activity.client_ip,
                        activity.token,
                        activity.media_id,
                    ],
                )?
            } else {
                0
            };

            if updated == 0 {
                conn.execute(
                    r#"
                    INSERT INTO user_activity (
                        token, media_id, episode_id, media_type, position_sec,
                        duration_sec, progress_pct, last_play_at, client_ip
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                    ON CONFLICT(token, media_id, episode_id) DO UPDATE SET
                        media_type = excluded.media_type,
                        position_sec = excluded.position_sec,
                        duration_sec = excluded.duration_sec,
                        progress_pct = excluded.progress_pct,
                        last_play_at = excluded.last_play_at,
                        client_ip = excluded.client_ip
                    "#,
                    params![
                        activity.token,
                        activity.media_id,
                        activity.episode_id,
                        activity.media_type,
                        activity.position_sec,
                        activity.duration_sec,
                        activity.progress_pct,
                        activity.last_play_at,
                        activity.client_ip,
                    ],
                )?;
            }
            Ok(())
        })
    }

    /// Returns items with `progress_pct` in `[2.0, 89.9]`, newest first.
    pub fn get_continue_watching(
        &self,
        token: &str,
        limit: usize,
    ) -> Result<Vec<UserActivity>, StorageError> {
        let conn = self.open_reader()?;
        let mut stmt = conn.prepare(
            r#"
            SELECT token, media_id, episode_id, media_type, position_sec,
                   duration_sec, progress_pct, last_play_at, client_ip
            FROM user_activity
            WHERE token = ?1
              AND progress_pct >= ?2
              AND progress_pct <= ?3
            ORDER BY last_play_at DESC
            LIMIT ?4
            "#,
        )?;
        let rows = stmt
            .query_map(
                params![
                    token,
                    CONTINUE_WATCHING_MIN_PCT,
                    CONTINUE_WATCHING_MAX_PCT,
                    limit as i64
                ],
                map_user_activity,
            )?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Returns items with `progress_pct >= 90.0`, newest first.
    pub fn get_up_next(
        &self,
        token: &str,
        limit: usize,
    ) -> Result<Vec<UserActivity>, StorageError> {
        let conn = self.open_reader()?;
        let mut stmt = conn.prepare(
            r#"
            SELECT token, media_id, episode_id, media_type, position_sec,
                   duration_sec, progress_pct, last_play_at, client_ip
            FROM user_activity
            WHERE token = ?1
              AND progress_pct >= ?2
            ORDER BY last_play_at DESC
            LIMIT ?3
            "#,
        )?;
        let rows = stmt
            .query_map(params![token, UP_NEXT_MIN_PCT, limit as i64], map_user_activity)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    // ------------------------------------------------------------------------
    // CRUD: anime_episode_mappings
    // ------------------------------------------------------------------------

    pub fn upsert_anime_episode_mapping(
        &self,
        mapping: AnimeEpisodeMapping,
    ) -> Result<(), StorageError> {
        self.write_immediate(move |conn| {
            conn.execute(
                r#"
                INSERT INTO anime_episode_mappings (
                    provider, provider_id, tmdb_id, imdb_id, season_number,
                    episode_offset, episode_map_json, updated_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ON CONFLICT(provider, provider_id, season_number) DO UPDATE SET
                    tmdb_id = excluded.tmdb_id,
                    imdb_id = excluded.imdb_id,
                    episode_offset = excluded.episode_offset,
                    episode_map_json = excluded.episode_map_json,
                    updated_at = excluded.updated_at
                "#,
                params![
                    mapping.provider,
                    mapping.provider_id,
                    mapping.tmdb_id,
                    mapping.imdb_id,
                    mapping.season_number,
                    mapping.episode_offset,
                    mapping.episode_map_json,
                    mapping.updated_at,
                ],
            )?;
            Ok(())
        })
    }

    pub fn get_anime_episode_mapping(
        &self,
        provider: &str,
        provider_id: &str,
        season_number: i64,
    ) -> Result<Option<AnimeEpisodeMapping>, StorageError> {
        let conn = self.open_reader()?;
        conn.query_row(
            r#"
            SELECT provider, provider_id, tmdb_id, imdb_id, season_number,
                   episode_offset, episode_map_json, updated_at
            FROM anime_episode_mappings
            WHERE provider = ?1 AND provider_id = ?2 AND season_number = ?3
            "#,
            params![provider, provider_id, season_number],
            |r| {
                Ok(AnimeEpisodeMapping {
                    provider: r.get(0)?,
                    provider_id: r.get(1)?,
                    tmdb_id: r.get(2)?,
                    imdb_id: r.get(3)?,
                    season_number: r.get(4)?,
                    episode_offset: r.get(5)?,
                    episode_map_json: r.get(6)?,
                    updated_at: r.get(7)?,
                })
            },
        )
        .optional()
        .map_err(StorageError::from)
    }

    // ------------------------------------------------------------------------
    // CRUD: file_refs
    // ------------------------------------------------------------------------

    pub fn upsert_file_ref(&self, fref: FileRef) -> Result<(), StorageError> {
        self.write_immediate(move |conn| {
            conn.execute(
                r#"
                INSERT INTO file_refs (
                    chat_id, message_id, dc_id, file_id, access_hash,
                    file_ref_blob, refreshed_at, expires_at, is_stale
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                ON CONFLICT(chat_id, message_id) DO UPDATE SET
                    dc_id = excluded.dc_id,
                    file_id = excluded.file_id,
                    access_hash = excluded.access_hash,
                    file_ref_blob = excluded.file_ref_blob,
                    refreshed_at = excluded.refreshed_at,
                    expires_at = excluded.expires_at,
                    is_stale = excluded.is_stale
                "#,
                params![
                    fref.chat_id,
                    fref.message_id,
                    fref.dc_id,
                    fref.file_id,
                    fref.access_hash,
                    fref.file_ref_blob,
                    fref.refreshed_at,
                    fref.expires_at,
                    i64::from(fref.is_stale),
                ],
            )?;
            Ok(())
        })
    }

    pub fn get_file_ref(
        &self,
        chat_id: i64,
        message_id: i64,
    ) -> Result<Option<FileRef>, StorageError> {
        let conn = self.open_reader()?;
        conn.query_row(
            r#"
            SELECT chat_id, message_id, dc_id, file_id, access_hash,
                   file_ref_blob, refreshed_at, expires_at, is_stale
            FROM file_refs
            WHERE chat_id = ?1 AND message_id = ?2
            "#,
            params![chat_id, message_id],
            |r| {
                Ok(FileRef {
                    chat_id: r.get(0)?,
                    message_id: r.get(1)?,
                    dc_id: r.get(2)?,
                    file_id: r.get(3)?,
                    access_hash: r.get(4)?,
                    file_ref_blob: r.get(5)?,
                    refreshed_at: r.get(6)?,
                    expires_at: r.get(7)?,
                    is_stale: r.get::<_, i64>(8)? != 0,
                })
            },
        )
        .optional()
        .map_err(StorageError::from)
    }

    pub fn mark_file_ref_stale(&self, chat_id: i64, message_id: i64) -> Result<(), StorageError> {
        self.write_immediate(move |conn| {
            conn.execute(
                "UPDATE file_refs SET is_stale = 1 WHERE chat_id = ?1 AND message_id = ?2",
                params![chat_id, message_id],
            )?;
            Ok(())
        })
    }

    // ------------------------------------------------------------------------
    // Parity Verifier
    // ------------------------------------------------------------------------

    /// Computes a canonical lowercase hex SHA-256 digest over sorted
    /// `(tmdb_id, imdb_id, quality_count, sum_file_size)` rows.
    pub fn verify_parity_digest(&self) -> Result<String, StorageError> {
        let conn = self.open_reader()?;
        let mut stmt = conn.prepare(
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
        )?;

        let rows = stmt
            .query_map([], |r| {
                Ok(ParityRow {
                    tmdb_id: r.get(0)?,
                    imdb_id: r.get(1)?,
                    quality_count: r.get(2)?,
                    sum_file_size: r.get(3)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        Ok(compute_parity_digest(&rows))
    }
}

impl Drop for StorageEngine {
    fn drop(&mut self) {
        let (ack_tx, ack_rx) = bounded(1);
        if self.writer_tx.send(WriteCmd::Shutdown(ack_tx)).is_ok() {
            let _ = ack_rx.recv_timeout(Duration::from_secs(5));
        }
        if let Some(handle) = self.writer_handle.take() {
            let _ = handle.join();
        }
    }
}

/// Computes the canonical SHA-256 hex digest from parity rows (sorting them
/// first so callers supplying unsorted slices receive the same digest).
pub fn compute_parity_digest(rows: &[ParityRow]) -> String {
    let mut sorted = rows.to_vec();
    sorted.sort_by(|a, b| {
        a.tmdb_id
            .cmp(&b.tmdb_id)
            .then_with(|| a.imdb_id.cmp(&b.imdb_id))
            .then_with(|| a.quality_count.cmp(&b.quality_count))
            .then_with(|| a.sum_file_size.cmp(&b.sum_file_size))
    });

    let mut hasher = Sha256::new();
    for row in &sorted {
        hasher.update(row.tmdb_id.to_be_bytes());
        hasher.update((row.imdb_id.len() as u64).to_be_bytes());
        hasher.update(row.imdb_id.as_bytes());
        hasher.update(row.quality_count.to_be_bytes());
        hasher.update(row.sum_file_size.to_be_bytes());
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn map_media_item(r: &rusqlite::Row<'_>) -> rusqlite::Result<MediaItem> {
    Ok(MediaItem {
        id: r.get(0)?,
        tmdb_id: r.get(1)?,
        imdb_id: r.get(2)?,
        media_type: r.get(3)?,
        title: r.get(4)?,
        original_title: r.get(5)?,
        overview: r.get(6)?,
        release_year: r.get(7)?,
        genres_json: r.get(8)?,
        languages_json: r.get(9)?,
        poster_url: r.get(10)?,
        backdrop_url: r.get(11)?,
        rating: r.get(12)?,
        is_visible: r.get::<_, i64>(13)? != 0,
        created_at: r.get(14)?,
        updated_at: r.get(15)?,
    })
}

fn map_user_activity(r: &rusqlite::Row<'_>) -> rusqlite::Result<UserActivity> {
    Ok(UserActivity {
        token: r.get(0)?,
        media_id: r.get(1)?,
        episode_id: r.get(2)?,
        media_type: r.get(3)?,
        position_sec: r.get(4)?,
        duration_sec: r.get(5)?,
        progress_pct: r.get(6)?,
        last_play_at: r.get(7)?,
        client_ip: r.get(8)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::crypto_box::{
        derive_key, open_aead, seal_aead, DOMAIN_BACKUP_AEAD, DOMAIN_SESSION_AEAD, DOMAIN_URL_HMAC,
    };
    use crate::schema::{FTS_VIRTUAL_TABLE, RELATIONAL_TABLES};
    use crate::wal_shipper::{
        nightly_scrub_sql, open_and_verify_wal_batch, seal_wal_batch, DEFAULT_ZSTD_LEVEL,
    };

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_db_path(label: &str) -> PathBuf {
        let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "tgstream_storage_test_{}_{}_{}.db",
            std::process::id(),
            n,
            label
        ))
    }

    fn sample_media(tmdb_id: i64, title: &str, overview: &str) -> MediaItem {
        MediaItem {
            id: 0,
            tmdb_id,
            imdb_id: format!("tt{tmdb_id:07}"),
            media_type: "movie".to_string(),
            title: title.to_string(),
            original_title: title.to_string(),
            overview: overview.to_string(),
            release_year: Some(2025),
            genres_json: "[\"Sci-Fi\"]".to_string(),
            languages_json: "[\"en\"]".to_string(),
            poster_url: String::new(),
            backdrop_url: String::new(),
            rating: 8.4,
            is_visible: true,
            created_at: 1_700_000_000,
            updated_at: 1_700_000_000,
        }
    }

    #[test]
    fn schema_creates_all_27_tables_and_fts5() {
        let path = temp_db_path("schema");
        let engine = StorageEngine::open(StorageConfig::new(&path)).expect("open engine");
        let reader = engine.open_reader().expect("open reader");

        let mut stmt = reader
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
            .expect("prepare");
        let tables: HashSet<String> = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .expect("query")
            .collect::<Result<_, _>>()
            .expect("collect");

        assert_eq!(RELATIONAL_TABLES.len(), 27);
        for table in RELATIONAL_TABLES {
            assert!(tables.contains(*table), "missing relational table: {table}");
        }
        assert!(
            tables.contains(FTS_VIRTUAL_TABLE),
            "missing FTS5 virtual table: {FTS_VIRTUAL_TABLE}"
        );

        drop(stmt);
        drop(reader);
        drop(engine);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn mmap_size_is_zero_on_writer_and_reader() {
        let path = temp_db_path("pragmas");
        let engine = StorageEngine::open(StorageConfig::new(&path)).expect("open engine");

        let (mmap_tx, mmap_rx) = bounded(1);
        engine
            .write_immediate(move |conn| {
                let mmap: i64 =
                    conn.pragma_query_value(None, "mmap_size", |r| r.get::<_, i64>(0))?;
                let _ = mmap_tx.send(mmap);
                Ok(())
            })
            .expect("writer pragma query");
        assert_eq!(mmap_rx.recv().unwrap(), 0, "writer mmap_size must be 0");

        let reader = engine.open_reader().expect("open reader");
        let reader_mmap: i64 = reader
            .pragma_query_value(None, "mmap_size", |r| r.get::<_, i64>(0))
            .expect("reader pragma");
        assert_eq!(reader_mmap, 0, "reader mmap_size must be 0");

        let query_only: i64 = reader
            .pragma_query_value(None, "query_only", |r| r.get::<_, i64>(0))
            .expect("query_only pragma");
        assert_eq!(query_only, 1, "reader query_only must be ON");

        drop(reader);
        drop(engine);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn fts5_search_insert_update_delete_round_trip() {
        let path = temp_db_path("fts5");
        let engine = StorageEngine::open(StorageConfig::new(&path)).expect("open engine");

        let id = engine
            .upsert_media_item(sample_media(
                101,
                "Interstellar Horizon",
                "Astronauts traverse a luminous wormhole near Saturn.",
            ))
            .expect("insert");

        let hits = engine.search_media_fts("wormhole", 10).expect("fts search");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, id);

        // Update triggers re-index
        engine
            .upsert_media_item(sample_media(
                101,
                "Interstellar Horizon",
                "A quiet voyage across the Andromeda nebula.",
            ))
            .expect("update");
        assert!(engine.search_media_fts("wormhole", 10).unwrap().is_empty());
        assert_eq!(engine.search_media_fts("Andromeda", 10).unwrap().len(), 1);

        // Delete removes from FTS index
        engine.delete_media_item(id).expect("delete");
        assert!(engine.search_media_fts("Andromeda", 10).unwrap().is_empty());

        drop(engine);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn continue_watching_and_up_next_boundaries() {
        let path = temp_db_path("activity");
        let engine = StorageEngine::open(StorageConfig::new(&path)).expect("open engine");

        let token = "tok_viewer_1";
        let cases = [
            (1, 1.9, 100),  // ignored (< 2%)
            (2, 2.0, 200),  // CW lower bound
            (3, 50.0, 300), // CW middle
            (4, 89.9, 400), // CW upper bound
            (5, 90.0, 500), // Up Next lower bound
            (6, 98.5, 600), // Up Next
        ];

        for (media_id, pct, ts) in cases {
            engine
                .upsert_user_activity(UserActivity {
                    token: token.to_string(),
                    media_id,
                    episode_id: None,
                    media_type: "movie".to_string(),
                    position_sec: pct,
                    duration_sec: 100.0,
                    progress_pct: pct,
                    last_play_at: ts,
                    client_ip: "127.0.0.1".to_string(),
                })
                .expect("upsert activity");
        }

        let cw = engine.get_continue_watching(token, 10).expect("cw");
        let cw_ids: Vec<i64> = cw.iter().map(|a| a.media_id).collect();
        assert_eq!(cw_ids, vec![4, 3, 2]);

        let up_next = engine.get_up_next(token, 10).expect("up_next");
        let un_ids: Vec<i64> = up_next.iter().map(|a| a.media_id).collect();
        assert_eq!(un_ids, vec![6, 5]);

        drop(engine);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn crypto_box_hkdf_domain_separation_and_tamper_rejection() {
        let master = [0x42u8; 32];
        let k_session = derive_key(&master, DOMAIN_SESSION_AEAD).expect("session key");
        let k_backup = derive_key(&master, DOMAIN_BACKUP_AEAD).expect("backup key");
        let k_url = derive_key(&master, DOMAIN_URL_HMAC).expect("url key");

        assert_ne!(k_session.as_bytes(), k_backup.as_bytes());
        assert_ne!(k_session.as_bytes(), k_url.as_bytes());
        assert_ne!(k_backup.as_bytes(), k_url.as_bytes());

        let plaintext = b"mtproto-auth-key-material";
        let aad = b"bot:primary:dc4";
        let sealed = seal_aead(&k_session, plaintext, aad).expect("seal");
        assert_eq!(sealed.len(), 12 + plaintext.len() + 16);

        let opened = open_aead(&k_session, &sealed, aad).expect("open");
        assert_eq!(opened.as_slice(), plaintext);

        // Wrong domain key rejected
        assert!(open_aead(&k_backup, &sealed, aad).is_err());

        // Wrong AAD rejected
        assert!(open_aead(&k_session, &sealed, b"bot:other:dc4").is_err());

        // Flipped ciphertext byte rejected
        let mut tampered = sealed.clone();
        tampered[15] ^= 0x01;
        assert!(open_aead(&k_session, &tampered, aad).is_err());
    }

    #[test]
    fn wal_batch_encrypt_verify_round_trip_and_scrub_sql() {
        let master = [0x99u8; 32];
        let payload = b"SQLite format 3 WAL frame data repeated repeated repeated";

        let envelope =
            seal_wal_batch(&master, 7, 1_700_000_123, payload, DEFAULT_ZSTD_LEVEL).expect("seal");
        let restored = open_and_verify_wal_batch(&master, &envelope).expect("open & verify");
        assert_eq!(restored.as_slice(), payload);

        // Tampering with metadata (AAD) fails verification
        let mut bad_seq = envelope.clone();
        bad_seq.sequence += 1;
        assert!(open_and_verify_wal_batch(&master, &bad_seq).is_err());

        // Tampering with ciphertext fails verification
        let mut bad_ct = envelope;
        bad_ct.ciphertext[0] ^= 0xFF;
        assert!(open_and_verify_wal_batch(&master, &bad_ct).is_err());

        assert_eq!(
            nightly_scrub_sql(),
            "DELETE FROM bot_auth_keys; DELETE FROM settings WHERE is_encrypted = 1; VACUUM;"
        );
    }

    #[test]
    fn parity_digest_is_canonical_and_deterministic() {
        let path = temp_db_path("parity");
        let engine = StorageEngine::open(StorageConfig::new(&path)).expect("open engine");

        let m1 = engine
            .upsert_media_item(sample_media(200, "Second", ""))
            .expect("m1");
        let m2 = engine
            .upsert_media_item(sample_media(100, "First", ""))
            .expect("m2");

        engine
            .write_immediate(move |conn| {
                conn.execute(
                    "INSERT INTO quality_details (media_id, file_size, created_at) VALUES (?1, 1024, 1)",
                    params![m2],
                )?;
                conn.execute(
                    "INSERT INTO quality_details (media_id, file_size, created_at) VALUES (?1, 2048, 1)",
                    params![m1],
                )?;
                Ok(())
            })
            .expect("insert qualities");

        let digest_db = engine.verify_parity_digest().expect("digest");
        let expected = compute_parity_digest(&[
            ParityRow {
                tmdb_id: 200,
                imdb_id: "tt0000200".to_string(),
                quality_count: 1,
                sum_file_size: 2048,
            },
            ParityRow {
                tmdb_id: 100,
                imdb_id: "tt0000100".to_string(),
                quality_count: 1,
                sum_file_size: 1024,
            },
        ]);
        assert_eq!(digest_db, expected);
        assert_eq!(digest_db.len(), 64);

        drop(engine);
        let _ = std::fs::remove_file(&path);
    }
}

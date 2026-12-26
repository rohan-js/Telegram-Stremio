//! Relational schema (27 tables) + FTS5 virtual table (`media_fts`) with
//! insert/update/delete synchronization triggers (RFC Module 8).

use rusqlite::Connection;

use crate::StorageError;

/// Exact list of the 27 relational tables created by [`SCHEMA_SQL`].
pub const RELATIONAL_TABLES: &[&str] = &[
    // Catalog (5)
    "media_items",
    "tv_seasons",
    "tv_episodes",
    "quality_details",
    "quality_parts",
    // Tracking (19: 18 legacy + file_refs)
    "state",
    "settings",
    "custom_catalogs",
    "subtitles",
    "stream_analytics",
    "sub_plans",
    "users",
    "api_tokens",
    "user_activity",
    "invite_codes",
    "wrapped_monthly",
    "watch_link_requests",
    "torrent_stats",
    "torrent_downloads",
    "payment_audit",
    "iptv_channels",
    "requests",
    "media_indexes",
    "file_refs",
    // Native v3.0 (3)
    "bot_auth_keys",
    "anime_episode_mappings",
    "llm_rerank_cache",
];

/// FTS5 virtual table name.
pub const FTS_VIRTUAL_TABLE: &str = "media_fts";

/// Complete idempotent DDL for all 27 relational tables, 1 FTS5 virtual table,
/// synchronization triggers, and supporting indexes.
pub const SCHEMA_SQL: &str = r#"
-- ============================================================================
-- Catalog tables (5)
-- ============================================================================

CREATE TABLE IF NOT EXISTS media_items (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    tmdb_id         INTEGER NOT NULL,
    imdb_id         TEXT    NOT NULL DEFAULT '',
    media_type      TEXT    NOT NULL CHECK (media_type IN ('movie', 'tv')),
    title           TEXT    NOT NULL,
    original_title  TEXT    NOT NULL DEFAULT '',
    overview        TEXT    NOT NULL DEFAULT '',
    release_year    INTEGER,
    genres_json     TEXT    NOT NULL DEFAULT '[]',
    languages_json  TEXT    NOT NULL DEFAULT '[]',
    poster_url      TEXT    NOT NULL DEFAULT '',
    backdrop_url    TEXT    NOT NULL DEFAULT '',
    rating          REAL    NOT NULL DEFAULT 0.0,
    is_visible      INTEGER NOT NULL DEFAULT 1,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    UNIQUE (tmdb_id, media_type)
);

CREATE INDEX IF NOT EXISTS idx_media_items_imdb ON media_items (imdb_id);
CREATE INDEX IF NOT EXISTS idx_media_items_updated ON media_items (updated_at DESC);

CREATE TABLE IF NOT EXISTS tv_seasons (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    media_id        INTEGER NOT NULL REFERENCES media_items(id) ON DELETE CASCADE,
    season_number   INTEGER NOT NULL,
    name            TEXT    NOT NULL DEFAULT '',
    air_date        TEXT,
    episode_count   INTEGER NOT NULL DEFAULT 0,
    UNIQUE (media_id, season_number)
);

CREATE TABLE IF NOT EXISTS tv_episodes (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    season_id       INTEGER NOT NULL REFERENCES tv_seasons(id) ON DELETE CASCADE,
    media_id        INTEGER NOT NULL REFERENCES media_items(id) ON DELETE CASCADE,
    season_number   INTEGER NOT NULL,
    episode_number  INTEGER NOT NULL,
    title           TEXT    NOT NULL DEFAULT '',
    overview        TEXT    NOT NULL DEFAULT '',
    air_date        TEXT,
    runtime_min     INTEGER,
    UNIQUE (media_id, season_number, episode_number)
);

CREATE TABLE IF NOT EXISTS quality_details (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    media_id        INTEGER NOT NULL REFERENCES media_items(id) ON DELETE CASCADE,
    episode_id      INTEGER REFERENCES tv_episodes(id) ON DELETE CASCADE,
    source_type     TEXT    NOT NULL DEFAULT 'telegram',
    quality         TEXT    NOT NULL DEFAULT '',
    codec           TEXT    NOT NULL DEFAULT '',
    audio           TEXT    NOT NULL DEFAULT '',
    language        TEXT    NOT NULL DEFAULT '',
    file_name       TEXT    NOT NULL DEFAULT '',
    file_size       INTEGER NOT NULL DEFAULT 0,
    info_hash       TEXT,
    file_idx        INTEGER,
    local_rel_path  TEXT,
    chat_id         INTEGER,
    message_id      INTEGER,
    dc_id           INTEGER,
    is_visible      INTEGER NOT NULL DEFAULT 1,
    created_at      INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_quality_details_media ON quality_details (media_id);
CREATE INDEX IF NOT EXISTS idx_quality_details_episode ON quality_details (episode_id);
CREATE INDEX IF NOT EXISTS idx_quality_details_hash ON quality_details (info_hash);

CREATE TABLE IF NOT EXISTS quality_parts (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    quality_id      INTEGER NOT NULL REFERENCES quality_details(id) ON DELETE CASCADE,
    part_index      INTEGER NOT NULL,
    chat_id         INTEGER NOT NULL,
    message_id      INTEGER NOT NULL,
    file_size       INTEGER NOT NULL DEFAULT 0,
    file_name       TEXT    NOT NULL DEFAULT '',
    UNIQUE (quality_id, part_index)
);

-- FTS5 virtual table mirroring media_items text fields
CREATE VIRTUAL TABLE IF NOT EXISTS media_fts USING fts5(
    title,
    original_title,
    overview,
    imdb_id,
    content='media_items',
    content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);

CREATE TRIGGER IF NOT EXISTS media_fts_ai AFTER INSERT ON media_items BEGIN
    INSERT INTO media_fts(rowid, title, original_title, overview, imdb_id)
    VALUES (new.id, new.title, new.original_title, new.overview, new.imdb_id);
END;

CREATE TRIGGER IF NOT EXISTS media_fts_ad AFTER DELETE ON media_items BEGIN
    INSERT INTO media_fts(media_fts, rowid, title, original_title, overview, imdb_id)
    VALUES ('delete', old.id, old.title, old.original_title, old.overview, old.imdb_id);
END;

CREATE TRIGGER IF NOT EXISTS media_fts_au AFTER UPDATE ON media_items BEGIN
    INSERT INTO media_fts(media_fts, rowid, title, original_title, overview, imdb_id)
    VALUES ('delete', old.id, old.title, old.original_title, old.overview, old.imdb_id);
    INSERT INTO media_fts(rowid, title, original_title, overview, imdb_id)
    VALUES (new.id, new.title, new.original_title, new.overview, new.imdb_id);
END;

-- ============================================================================
-- Tracking tables (19: 18 legacy + file_refs)
-- ============================================================================

CREATE TABLE IF NOT EXISTS state (
    key             TEXT    PRIMARY KEY,
    value_json      TEXT    NOT NULL,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS settings (
    key             TEXT    PRIMARY KEY,
    value_json      TEXT    NOT NULL,
    is_encrypted    INTEGER NOT NULL DEFAULT 0,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS custom_catalogs (
    id              TEXT    PRIMARY KEY,
    name            TEXT    NOT NULL,
    media_type      TEXT    NOT NULL DEFAULT 'movie',
    auto_key        TEXT,
    sort_order      INTEGER NOT NULL DEFAULT 0,
    is_hidden       INTEGER NOT NULL DEFAULT 0,
    config_json     TEXT    NOT NULL DEFAULT '{}',
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS subtitles (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    media_id        INTEGER REFERENCES media_items(id) ON DELETE CASCADE,
    episode_id      INTEGER REFERENCES tv_episodes(id) ON DELETE CASCADE,
    lang            TEXT    NOT NULL,
    source          TEXT    NOT NULL DEFAULT 'telegram',
    encoded_ref     TEXT    NOT NULL,
    file_name       TEXT    NOT NULL DEFAULT '',
    created_at      INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_subtitles_media ON subtitles (media_id, episode_id);

CREATE TABLE IF NOT EXISTS stream_analytics (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    bucket_date     TEXT    NOT NULL,
    media_id        INTEGER,
    streams         INTEGER NOT NULL DEFAULT 0,
    bytes_served    INTEGER NOT NULL DEFAULT 0,
    cache_hits      INTEGER NOT NULL DEFAULT 0,
    errors          INTEGER NOT NULL DEFAULT 0,
    UNIQUE (bucket_date, media_id)
);

CREATE TABLE IF NOT EXISTS sub_plans (
    id              TEXT    PRIMARY KEY,
    name            TEXT    NOT NULL,
    price_cents     INTEGER NOT NULL DEFAULT 0,
    duration_days   INTEGER NOT NULL DEFAULT 30,
    max_streams     INTEGER NOT NULL DEFAULT 2,
    features_json   TEXT    NOT NULL DEFAULT '{}',
    is_active       INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS users (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    telegram_id     INTEGER UNIQUE,
    username        TEXT    NOT NULL DEFAULT '',
    role            TEXT    NOT NULL DEFAULT 'viewer',
    plan_id         TEXT    REFERENCES sub_plans(id) ON DELETE SET NULL,
    expires_at      INTEGER,
    is_active       INTEGER NOT NULL DEFAULT 1,
    created_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS api_tokens (
    token           TEXT    PRIMARY KEY,
    user_id         INTEGER REFERENCES users(id) ON DELETE CASCADE,
    label           TEXT    NOT NULL DEFAULT '',
    is_revoked      INTEGER NOT NULL DEFAULT 0,
    scopes_json     TEXT    NOT NULL DEFAULT '[]',
    expires_at      INTEGER,
    last_used_at    INTEGER,
    created_at      INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_api_tokens_user ON api_tokens (user_id);

CREATE TABLE IF NOT EXISTS user_activity (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    token           TEXT    NOT NULL,
    media_id        INTEGER NOT NULL,
    episode_id      INTEGER,
    media_type      TEXT    NOT NULL DEFAULT 'movie',
    position_sec    REAL    NOT NULL DEFAULT 0.0,
    duration_sec    REAL    NOT NULL DEFAULT 0.0,
    progress_pct    REAL    NOT NULL DEFAULT 0.0,
    last_play_at    INTEGER NOT NULL,
    client_ip       TEXT    NOT NULL DEFAULT '',
    UNIQUE (token, media_id, episode_id)
);

CREATE INDEX IF NOT EXISTS idx_user_activity_token_time
    ON user_activity (token, last_play_at DESC);

CREATE TABLE IF NOT EXISTS invite_codes (
    code            TEXT    PRIMARY KEY,
    plan_id         TEXT    REFERENCES sub_plans(id) ON DELETE SET NULL,
    created_by      INTEGER REFERENCES users(id) ON DELETE SET NULL,
    max_uses        INTEGER NOT NULL DEFAULT 1,
    used_count      INTEGER NOT NULL DEFAULT 0,
    expires_at      INTEGER,
    created_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS wrapped_monthly (
    token           TEXT    NOT NULL,
    month_key       TEXT    NOT NULL,
    stats_json      TEXT    NOT NULL,
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (token, month_key)
);

CREATE TABLE IF NOT EXISTS watch_link_requests (
    id              TEXT    PRIMARY KEY,
    token           TEXT    NOT NULL,
    media_id        INTEGER NOT NULL,
    episode_id      INTEGER,
    status          TEXT    NOT NULL DEFAULT 'pending',
    payload_json    TEXT    NOT NULL DEFAULT '{}',
    created_at      INTEGER NOT NULL,
    expires_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS torrent_stats (
    info_hash       TEXT    PRIMARY KEY,
    name            TEXT    NOT NULL DEFAULT '',
    total_bytes     INTEGER NOT NULL DEFAULT 0,
    downloaded      INTEGER NOT NULL DEFAULT 0,
    uploaded        INTEGER NOT NULL DEFAULT 0,
    seeders         INTEGER NOT NULL DEFAULT 0,
    leechers        INTEGER NOT NULL DEFAULT 0,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS torrent_downloads (
    info_hash       TEXT    PRIMARY KEY,
    media_id        INTEGER REFERENCES media_items(id) ON DELETE SET NULL,
    episode_id      INTEGER REFERENCES tv_episodes(id) ON DELETE SET NULL,
    status          TEXT    NOT NULL DEFAULT 'queued',
    save_path       TEXT    NOT NULL DEFAULT '',
    progress        REAL    NOT NULL DEFAULT 0.0,
    error_message   TEXT,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS payment_audit (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id         INTEGER REFERENCES users(id) ON DELETE SET NULL,
    provider        TEXT    NOT NULL,
    external_ref    TEXT    NOT NULL DEFAULT '',
    amount_cents    INTEGER NOT NULL,
    currency        TEXT    NOT NULL DEFAULT 'USD',
    status          TEXT    NOT NULL,
    meta_json       TEXT    NOT NULL DEFAULT '{}',
    created_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS iptv_channels (
    id              TEXT    PRIMARY KEY,
    name            TEXT    NOT NULL,
    category        TEXT    NOT NULL DEFAULT '',
    country         TEXT    NOT NULL DEFAULT '',
    logo_url        TEXT    NOT NULL DEFAULT '',
    stream_url      TEXT    NOT NULL,
    headers_json    TEXT    NOT NULL DEFAULT '{}',
    is_active       INTEGER NOT NULL DEFAULT 1,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS requests (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id         INTEGER REFERENCES users(id) ON DELETE SET NULL,
    tmdb_id         INTEGER,
    media_type      TEXT    NOT NULL DEFAULT 'movie',
    title           TEXT    NOT NULL,
    status          TEXT    NOT NULL DEFAULT 'open',
    notes           TEXT    NOT NULL DEFAULT '',
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS media_indexes (
    quality_id      INTEGER PRIMARY KEY REFERENCES quality_details(id) ON DELETE CASCADE,
    container       TEXT    NOT NULL,
    duration_ms     INTEGER NOT NULL DEFAULT 0,
    index_blob      BLOB    NOT NULL,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS file_refs (
    chat_id         INTEGER NOT NULL,
    message_id      INTEGER NOT NULL,
    dc_id           INTEGER NOT NULL,
    file_id         INTEGER NOT NULL,
    access_hash     INTEGER NOT NULL,
    file_ref_blob   BLOB    NOT NULL,
    refreshed_at    INTEGER NOT NULL,
    expires_at      INTEGER,
    is_stale        INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (chat_id, message_id)
);

-- ============================================================================
-- Native v3.0 tables (3)
-- ============================================================================

CREATE TABLE IF NOT EXISTS bot_auth_keys (
    bot_id          TEXT    PRIMARY KEY,
    dc_id           INTEGER NOT NULL,
    key_ciphertext  BLOB    NOT NULL,
    key_version     INTEGER NOT NULL DEFAULT 1,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS anime_episode_mappings (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    provider        TEXT    NOT NULL,
    provider_id     TEXT    NOT NULL,
    tmdb_id         INTEGER NOT NULL,
    imdb_id         TEXT    NOT NULL DEFAULT '',
    season_number   INTEGER NOT NULL,
    episode_offset  INTEGER NOT NULL DEFAULT 0,
    episode_map_json TEXT   NOT NULL DEFAULT '{}',
    updated_at      INTEGER NOT NULL,
    UNIQUE (provider, provider_id, season_number)
);

CREATE INDEX IF NOT EXISTS idx_anime_ep_map_tmdb ON anime_episode_mappings (tmdb_id);

CREATE TABLE IF NOT EXISTS llm_rerank_cache (
    cache_key       TEXT    PRIMARY KEY,
    model           TEXT    NOT NULL,
    query_hash      TEXT    NOT NULL,
    result_json     TEXT    NOT NULL,
    created_at      INTEGER NOT NULL,
    expires_at      INTEGER NOT NULL
);
"#;

/// Executes [`SCHEMA_SQL`] idempotently on `conn`.
pub fn initialize_schema(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch(SCHEMA_SQL)?;
    Ok(())
}

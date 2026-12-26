#!/usr/bin/env python3
"""Strictly read-only MongoDB -> Pure-Rust tgstream SQLite migrator.

Initializes the exact 27-table + FTS5 schema from
``tgstream/crates/storage/src/schema.rs``, migrates catalog and tracking
documents from MongoDB into SQLite inside a single transaction, and verifies
the canonical SHA-256 parity digest matching
``tgstream/crates/storage/src/db.rs::compute_parity_digest()``.

Safety invariants:
- Strictly READ-ONLY against MongoDB (only list_collection_names / find).
- Never prints, logs, or serializes MongoDB URIs, credentials, or secrets.
- Works with synchronous ``pymongo.MongoClient`` inside the ``tg_stremio``
  container or on a host Python with ``pymongo`` installed.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import struct
import sys
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

try:
    from pymongo import MongoClient
except ImportError as exc:  # pragma: no cover - runtime dependency check
    print(
        json.dumps(
            {
                "error": "pymongo is required to run this migration script",
                "detail": str(exc),
            }
        ),
        file=sys.stderr,
    )
    sys.exit(2)


DEFAULT_ENV_FILE = "/home/ubuntu/telegram-stremio/config.env"
DEFAULT_SQLITE_PATH = "/mnt/stremio-downloads/cache-rs/tgstream.sqlite"
DEFAULT_DB_NAME = "dbFyvio"

WRITER_PRAGMAS_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA page_size=4096;
PRAGMA synchronous=NORMAL;
PRAGMA mmap_size=0;
PRAGMA cache_size=-4096;
PRAGMA temp_store=FILE;
PRAGMA wal_autocheckpoint=0;
PRAGMA busy_timeout=5000;
PRAGMA foreign_keys=ON;
"""

# Exact DDL copied from tgstream/crates/storage/src/schema.rs
SCHEMA_SQL = r"""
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
"""


def load_env_file(path: str) -> Dict[str, str]:
    """Parse simple KEY=VALUE lines from an env file without logging values."""
    env: Dict[str, str] = {}
    env_path = Path(path)
    if not env_path.is_file():
        return env
    with env_path.open("r", encoding="utf-8", errors="replace") as fh:
        for raw_line in fh:
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("export "):
                line = line[7:].strip()
            if "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip()
            if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
                val = val[1:-1]
            env[key] = val
    return env


def get_config_value(keys: Sequence[str], file_env: Dict[str, str]) -> str:
    for key in keys:
        val = os.environ.get(key)
        if val and val.strip():
            return val.strip()
    for key in keys:
        val = file_env.get(key)
        if val and val.strip():
            return val.strip()
    return ""


def resolve_mongo_config(env_file: str) -> Tuple[List[str], str]:
    """Return (uris, db_name) without ever exposing credentials in errors."""
    file_env = load_env_file(env_file)
    raw_uris = get_config_value(
        ("DATABASE", "DATABASE_URI", "MONGO_URI"),
        file_env,
    )
    uris = [u.strip() for u in raw_uris.split(",") if u.strip()]
    if not uris:
        raise RuntimeError(
            "Missing MongoDB connection URI in env or env-file "
            "(checked DATABASE, DATABASE_URI, MONGO_URI)"
        )
    db_name = (
        get_config_value(("DATABASE_NAME", "MONGO_DB"), file_env)
        or DEFAULT_DB_NAME
    )
    return uris, db_name


def to_int(val: Any, default: Optional[int] = None) -> Optional[int]:
    if val is None or isinstance(val, bool):
        return default
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def to_float(val: Any, default: float = 0.0) -> float:
    if val is None or isinstance(val, bool):
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def to_str(val: Any, default: str = "") -> str:
    if val is None:
        return default
    return str(val)


def to_unix_ts(val: Any, default: Optional[int] = None) -> Optional[int]:
    if val is None:
        return default
    if isinstance(val, dt.datetime):
        if val.tzinfo is None:
            val = val.replace(tzinfo=dt.timezone.utc)
        return int(val.timestamp())
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return int(val)
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return default
        try:
            parsed = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=dt.timezone.utc)
            return int(parsed.timestamp())
        except ValueError:
            parsed_int = to_int(s, None)
            return parsed_int if parsed_int is not None else default
    return default


def json_default(obj: Any) -> Any:
    if isinstance(obj, dt.datetime):
        if obj.tzinfo is None:
            obj = obj.replace(tzinfo=dt.timezone.utc)
        return obj.isoformat()
    if isinstance(obj, (bytes, bytearray)):
        return obj.hex()
    return str(obj)


def to_json(val: Any, default: str = "{}") -> str:
    if val is None:
        return default
    try:
        return json.dumps(val, ensure_ascii=False, sort_keys=True, default=json_default)
    except (TypeError, ValueError):
        return default


def to_blob(val: Any) -> bytes:
    if val is None:
        return b""
    if isinstance(val, (bytes, bytearray, memoryview)):
        return bytes(val)
    if isinstance(val, str):
        try:
            return bytes.fromhex(val)
        except ValueError:
            return val.encode("utf-8")
    return b""


def compute_parity_digest(rows: Iterable[Tuple[int, str, int, int]]) -> str:
    """Canonical lowercase hex SHA-256 matching Rust db.rs::compute_parity_digest."""
    sorted_rows = sorted(rows, key=lambda r: (r[0], r[1], r[2], r[3]))
    hasher = hashlib.sha256()
    for tmdb_id, imdb_id, quality_count, sum_file_size in sorted_rows:
        imdb_bytes = imdb_id.encode("utf-8")
        hasher.update(struct.pack(">q", int(tmdb_id)))
        hasher.update(struct.pack(">Q", len(imdb_bytes)))
        hasher.update(imdb_bytes)
        hasher.update(struct.pack(">q", int(quality_count)))
        hasher.update(struct.pack(">q", int(sum_file_size)))
    return hasher.hexdigest()


def compute_sqlite_parity_digest(conn: sqlite3.Connection) -> str:
    cur = conn.execute(
        """
        SELECT m.tmdb_id,
               m.imdb_id,
               COUNT(q.id) AS quality_count,
               COALESCE(SUM(q.file_size), 0) AS sum_file_size
        FROM media_items m
        LEFT JOIN quality_details q ON q.media_id = m.id
        GROUP BY m.id, m.tmdb_id, m.imdb_id
        ORDER BY m.tmdb_id ASC, m.imdb_id ASC, quality_count ASC, sum_file_size ASC
        """
    )
    rows = [(int(r[0]), str(r[1]), int(r[2]), int(r[3])) for r in cur.fetchall()]
    return compute_parity_digest(rows)


def extract_quality_fields(
    q: Dict[str, Any],
    default_ts: int,
) -> Dict[str, Any]:
    file_size = to_int(q.get("file_size"), None)
    if file_size is None:
        file_size = to_int(q.get("video_size"), None)
    if file_size is None:
        file_size = to_int(q.get("local_size"), None)
    if file_size is None:
        file_size = 0

    chat_id = to_int(q.get("origin_chat_id"), None)
    if chat_id is None:
        chat_id = to_int(q.get("torrent_file_chat_id"), None)
    if chat_id is None:
        chat_id = to_int(q.get("chat_id"), None)

    message_id = to_int(q.get("origin_msg_id"), None)
    if message_id is None:
        message_id = to_int(q.get("torrent_file_msg_id"), None)
    if message_id is None:
        message_id = to_int(q.get("message_id"), None)

    media_info = q.get("media_info") if isinstance(q.get("media_info"), dict) else {}
    return {
        "source_type": to_str(q.get("source_type"), "telegram") or "telegram",
        "quality": to_str(q.get("quality"), ""),
        "codec": to_str(q.get("codec") or media_info.get("codec") or "", ""),
        "audio": to_str(q.get("audio") or media_info.get("audio") or "", ""),
        "language": to_str(q.get("language") or media_info.get("language") or "", ""),
        "file_name": to_str(q.get("filename") or q.get("file_name") or q.get("name") or "", ""),
        "file_size": max(0, file_size),
        "info_hash": to_str(q.get("info_hash")) if q.get("info_hash") else None,
        "file_idx": to_int(q.get("file_idx"), None),
        "local_rel_path": to_str(q.get("local_rel_path")) if q.get("local_rel_path") else None,
        "chat_id": chat_id,
        "message_id": message_id,
        "dc_id": to_int(q.get("dc_id"), None),
        "is_visible": 0 if q.get("hidden_from_stremio") else 1,
        "created_at": to_unix_ts(q.get("created_at"), default_ts) or default_ts,
        "parts": q.get("parts") if isinstance(q.get("parts"), list) else [],
    }


def open_sqlite(sqlite_path: str, dry_run: bool) -> sqlite3.Connection:
    if dry_run:
        conn = sqlite3.connect(":memory:")
    else:
        target = Path(sqlite_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(target))
    conn.executescript(WRITER_PRAGMAS_SQL)
    conn.executescript(SCHEMA_SQL)
    return conn


def migrate(
    uris: List[str],
    db_name: str,
    sqlite_path: str,
    dry_run: bool,
    limit: Optional[int],
) -> Dict[str, Any]:
    t0 = time.monotonic()
    now_ts = int(time.time())

    clients: List[MongoClient] = []
    try:
        for uri in uris:
            clients.append(
                MongoClient(
                    uri,
                    serverSelectionTimeoutMS=10000,
                    connectTimeoutMS=10000,
                    socketTimeoutMS=30000,
                    readPreference="secondaryPreferred",
                )
            )

        tracking_db = clients[0][db_name]
        if len(clients) == 1:
            storage_dbs = [("storage_1", clients[0][db_name])]
        else:
            storage_dbs = [
                (f"storage_{idx}", client[db_name])
                for idx, client in enumerate(clients[1:], start=1)
            ]

        conn = open_sqlite(sqlite_path, dry_run=dry_run)
        counts: Dict[str, int] = {
            "media_items": 0,
            "tv_seasons": 0,
            "tv_episodes": 0,
            "quality_details": 0,
            "quality_parts": 0,
            "users": 0,
            "api_tokens": 0,
            "user_activity": 0,
            "anime_episode_mappings": 0,
            "file_refs": 0,
        }
        skipped_missing_tmdb = 0

        # Track Mongo-side parity aggregation keyed by (tmdb_id, media_type)
        # so multi-shard merges match SQLite's UNIQUE(tmdb_id, media_type).
        mongo_parity: Dict[Tuple[int, str], Tuple[str, int, int]] = {}
        media_id_cache: Dict[Tuple[int, str], int] = {}
        cleared_media_ids: set[int] = set()

        conn.execute("BEGIN IMMEDIATE")
        try:
            # 1. Storage collections: movie, tv
            for _storage_key, storage_db in storage_dbs:
                existing_colls = set(storage_db.list_collection_names())
                for media_type in ("movie", "tv"):
                    if media_type not in existing_colls:
                        continue
                    cursor = storage_db[media_type].find({})
                    if limit is not None and limit > 0:
                        cursor = cursor.limit(limit)

                    for doc in cursor:
                        tmdb_id = to_int(doc.get("tmdb_id"), None)
                        if tmdb_id is None:
                            skipped_missing_tmdb += 1
                            continue

                        imdb_id = to_str(doc.get("imdb_id"), "")
                        title = to_str(doc.get("title"), f"{media_type}:{tmdb_id}")
                        original_title = to_str(doc.get("original_title"), title)
                        overview = to_str(doc.get("description") or doc.get("overview"), "")
                        release_year = to_int(doc.get("release_year"), None)
                        genres_json = to_json(doc.get("genres") or [], "[]")
                        languages_raw = doc.get("languages")
                        if languages_raw is None:
                            orig_lang = doc.get("original_language")
                            languages_raw = [orig_lang] if orig_lang else []
                        languages_json = to_json(languages_raw, "[]")
                        poster_url = to_str(doc.get("poster") or doc.get("poster_url"), "")
                        backdrop_url = to_str(doc.get("backdrop") or doc.get("backdrop_url"), "")
                        rating = to_float(doc.get("rating"), 0.0)
                        is_visible = 0 if doc.get("visibility") == "hidden" else 1
                        updated_at = to_unix_ts(doc.get("updated_on") or doc.get("updated_at"), now_ts) or now_ts
                        created_at = to_unix_ts(doc.get("created_at"), updated_at) or updated_at

                        conn.execute(
                            """
                            INSERT INTO media_items (
                                tmdb_id, imdb_id, media_type, title, original_title, overview,
                                release_year, genres_json, languages_json, poster_url, backdrop_url,
                                rating, is_visible, created_at, updated_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                            """,
                            (
                                tmdb_id,
                                imdb_id,
                                media_type,
                                title,
                                original_title,
                                overview,
                                release_year,
                                genres_json,
                                languages_json,
                                poster_url,
                                backdrop_url,
                                rating,
                                is_visible,
                                created_at,
                                updated_at,
                            ),
                        )
                        key = (tmdb_id, media_type)
                        if key not in media_id_cache:
                            row = conn.execute(
                                "SELECT id FROM media_items WHERE tmdb_id = ? AND media_type = ?",
                                (tmdb_id, media_type),
                            ).fetchone()
                            media_id_cache[key] = int(row[0])
                        media_id = media_id_cache[key]
                        if media_id not in cleared_media_ids:
                            conn.execute("DELETE FROM quality_details WHERE media_id = ?", (media_id,))
                            cleared_media_ids.add(media_id)

                        prev_imdb, prev_qcount, prev_qsum = mongo_parity.get(key, (imdb_id, 0, 0))
                        doc_qcount = 0
                        doc_qsum = 0

                        if media_type == "movie":
                            qualities = doc.get("telegram") or []
                            if isinstance(qualities, list):
                                for q in qualities:
                                    if not isinstance(q, dict):
                                        continue
                                    qf = extract_quality_fields(q, updated_at)
                                    cur = conn.execute(
                                        """
                                        INSERT INTO quality_details (
                                            media_id, episode_id, source_type, quality, codec, audio,
                                            language, file_name, file_size, info_hash, file_idx,
                                            local_rel_path, chat_id, message_id, dc_id, is_visible, created_at
                                        ) VALUES (?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                        """,
                                        (
                                            media_id,
                                            qf["source_type"],
                                            qf["quality"],
                                            qf["codec"],
                                            qf["audio"],
                                            qf["language"],
                                            qf["file_name"],
                                            qf["file_size"],
                                            qf["info_hash"],
                                            qf["file_idx"],
                                            qf["local_rel_path"],
                                            qf["chat_id"],
                                            qf["message_id"],
                                            qf["dc_id"],
                                            qf["is_visible"],
                                            qf["created_at"],
                                        ),
                                    )
                                    quality_id = int(cur.lastrowid)
                                    counts["quality_details"] += 1
                                    doc_qcount += 1
                                    doc_qsum += qf["file_size"]

                                    for idx, part in enumerate(qf["parts"]):
                                        if not isinstance(part, dict):
                                            continue
                                        part_idx = to_int(part.get("part_number"), idx)
                                        if part_idx is None:
                                            part_idx = idx
                                        conn.execute(
                                            """
                                            INSERT INTO quality_parts (
                                                quality_id, part_index, chat_id, message_id, file_size, file_name
                                            ) VALUES (?, ?, ?, ?, ?, ?)
                                            ON CONFLICT(quality_id, part_index) DO UPDATE SET
                                                chat_id = excluded.chat_id,
                                                message_id = excluded.message_id,
                                                file_size = excluded.file_size,
                                                file_name = excluded.file_name
                                            """,
                                            (
                                                quality_id,
                                                part_idx,
                                                to_int(part.get("chat_id"), 0) or 0,
                                                to_int(part.get("msg_id") or part.get("message_id"), 0) or 0,
                                                max(0, to_int(part.get("size_bytes") or part.get("file_size"), 0) or 0),
                                                to_str(part.get("file_name") or part.get("filename"), ""),
                                            ),
                                        )
                                        counts["quality_parts"] += 1
                        else:
                            seasons = doc.get("seasons") or []
                            if isinstance(seasons, list):
                                for s in seasons:
                                    if not isinstance(s, dict):
                                        continue
                                    season_num = to_int(s.get("season_number"), None)
                                    if season_num is None:
                                        continue
                                    episodes = s.get("episodes") if isinstance(s.get("episodes"), list) else []
                                    conn.execute(
                                        """
                                        INSERT INTO tv_seasons (
                                            media_id, season_number, name, air_date, episode_count
                                        ) VALUES (?, ?, ?, ?, ?)
                                        ON CONFLICT(media_id, season_number) DO UPDATE SET
                                            name = excluded.name,
                                            air_date = excluded.air_date,
                                            episode_count = excluded.episode_count
                                        """,
                                        (
                                            media_id,
                                            season_num,
                                            to_str(s.get("name"), f"Season {season_num}"),
                                            to_str(s.get("air_date")) if s.get("air_date") else None,
                                            len(episodes),
                                        ),
                                    )
                                    season_row = conn.execute(
                                        "SELECT id FROM tv_seasons WHERE media_id = ? AND season_number = ?",
                                        (media_id, season_num),
                                    ).fetchone()
                                    season_id = int(season_row[0])

                                    for ep in episodes:
                                        if not isinstance(ep, dict):
                                            continue
                                        ep_num = to_int(ep.get("episode_number"), None)
                                        if ep_num is None:
                                            continue
                                        conn.execute(
                                            """
                                            INSERT INTO tv_episodes (
                                                season_id, media_id, season_number, episode_number,
                                                title, overview, air_date, runtime_min
                                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                                            ON CONFLICT(media_id, season_number, episode_number) DO UPDATE SET
                                                season_id = excluded.season_id,
                                                title = excluded.title,
                                                overview = excluded.overview,
                                                air_date = excluded.air_date,
                                                runtime_min = excluded.runtime_min
                                            """,
                                            (
                                                season_id,
                                                media_id,
                                                season_num,
                                                ep_num,
                                                to_str(ep.get("title"), f"Episode {ep_num}"),
                                                to_str(ep.get("overview"), ""),
                                                to_str(ep.get("released") or ep.get("air_date"))
                                                if (ep.get("released") or ep.get("air_date"))
                                                else None,
                                                to_int(ep.get("runtime_min"), None),
                                            ),
                                        )
                                        ep_row = conn.execute(
                                            """
                                            SELECT id FROM tv_episodes
                                            WHERE media_id = ? AND season_number = ? AND episode_number = ?
                                            """,
                                            (media_id, season_num, ep_num),
                                        ).fetchone()
                                        ep_id = int(ep_row[0])

                                        qualities = ep.get("telegram") or []
                                        if isinstance(qualities, list):
                                            for q in qualities:
                                                if not isinstance(q, dict):
                                                    continue
                                                qf = extract_quality_fields(q, updated_at)
                                                cur = conn.execute(
                                                    """
                                                    INSERT INTO quality_details (
                                                        media_id, episode_id, source_type, quality, codec, audio,
                                                        language, file_name, file_size, info_hash, file_idx,
                                                        local_rel_path, chat_id, message_id, dc_id, is_visible, created_at
                                                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                                    """,
                                                    (
                                                        media_id,
                                                        ep_id,
                                                        qf["source_type"],
                                                        qf["quality"],
                                                        qf["codec"],
                                                        qf["audio"],
                                                        qf["language"],
                                                        qf["file_name"],
                                                        qf["file_size"],
                                                        qf["info_hash"],
                                                        qf["file_idx"],
                                                        qf["local_rel_path"],
                                                        qf["chat_id"],
                                                        qf["message_id"],
                                                        qf["dc_id"],
                                                        qf["is_visible"],
                                                        qf["created_at"],
                                                    ),
                                                )
                                                quality_id = int(cur.lastrowid)
                                                counts["quality_details"] += 1
                                                doc_qcount += 1
                                                doc_qsum += qf["file_size"]

                                                for idx, part in enumerate(qf["parts"]):
                                                    if not isinstance(part, dict):
                                                        continue
                                                    part_idx = to_int(part.get("part_number"), idx)
                                                    if part_idx is None:
                                                        part_idx = idx
                                                    conn.execute(
                                                        """
                                                        INSERT INTO quality_parts (
                                                            quality_id, part_index, chat_id, message_id, file_size, file_name
                                                        ) VALUES (?, ?, ?, ?, ?, ?)
                                                        ON CONFLICT(quality_id, part_index) DO UPDATE SET
                                                            chat_id = excluded.chat_id,
                                                            message_id = excluded.message_id,
                                                            file_size = excluded.file_size,
                                                            file_name = excluded.file_name
                                                        """,
                                                        (
                                                            quality_id,
                                                            part_idx,
                                                            to_int(part.get("chat_id"), 0) or 0,
                                                            to_int(part.get("msg_id") or part.get("message_id"), 0) or 0,
                                                            max(0, to_int(part.get("size_bytes") or part.get("file_size"), 0) or 0),
                                                            to_str(part.get("file_name") or part.get("filename"), ""),
                                                        ),
                                                    )
                                                    counts["quality_parts"] += 1

                        mongo_parity[key] = (imdb_id or prev_imdb, prev_qcount + doc_qcount, prev_qsum + doc_qsum)

            # 2. Tracking collections
            tracking_colls = set(tracking_db.list_collection_names())

            if "api_tokens" in tracking_colls:
                cursor = tracking_db["api_tokens"].find({})
                if limit is not None and limit > 0:
                    cursor = cursor.limit(limit)
                for doc in cursor:
                    token = to_str(doc.get("token"), "")
                    if not token:
                        continue
                    created_at = to_unix_ts(doc.get("created_at"), now_ts) or now_ts
                    tg_user_id = to_int(doc.get("user_id"), None)
                    sqlite_user_id: Optional[int] = None
                    if tg_user_id is not None:
                        conn.execute(
                            """
                            INSERT INTO users (telegram_id, username, role, is_active, created_at)
                            VALUES (?, ?, ?, 1, ?)
                            ON CONFLICT(telegram_id) DO UPDATE SET
                                username = excluded.username
                            """,
                            (
                                tg_user_id,
                                to_str(doc.get("name"), ""),
                                "admin" if doc.get("is_admin") else "viewer",
                                created_at,
                            ),
                        )
                        u_row = conn.execute(
                            "SELECT id FROM users WHERE telegram_id = ?",
                            (tg_user_id,),
                        ).fetchone()
                        if u_row:
                            sqlite_user_id = int(u_row[0])

                    scopes_val = doc.get("scopes")
                    if scopes_val is None:
                        scopes_val = {
                            "limits": doc.get("limits") or {},
                            "subscription_exempt": bool(doc.get("subscription_exempt")),
                        }
                    conn.execute(
                        """
                        INSERT INTO api_tokens (
                            token, user_id, label, is_revoked, scopes_json,
                            expires_at, last_used_at, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(token) DO UPDATE SET
                            user_id = excluded.user_id,
                            label = excluded.label,
                            is_revoked = excluded.is_revoked,
                            scopes_json = excluded.scopes_json,
                            expires_at = excluded.expires_at,
                            last_used_at = excluded.last_used_at
                        """,
                        (
                            token,
                            sqlite_user_id,
                            to_str(doc.get("name") or doc.get("label"), ""),
                            1 if doc.get("is_revoked") else 0,
                            to_json(scopes_val, "[]"),
                            to_unix_ts(doc.get("expires_at"), None),
                            to_unix_ts(doc.get("last_used_at"), None),
                            created_at,
                        ),
                    )
                    counts["api_tokens"] += 1

            if "user_activity" in tracking_colls:
                cursor = tracking_db["user_activity"].find({})
                if limit is not None and limit > 0:
                    cursor = cursor.limit(limit)
                for doc in cursor:
                    token = to_str(doc.get("token") or doc.get("_id"), "")
                    if not token:
                        continue
                    media_id = to_int(doc.get("media_id"), 0) or 0
                    episode_id = to_int(doc.get("episode_id"), None)
                    media_type = to_str(doc.get("media_type"), "movie") or "movie"
                    position_sec = to_float(doc.get("position_sec"), 0.0)
                    duration_sec = to_float(doc.get("duration_sec"), 0.0)
                    progress_pct = to_float(doc.get("progress_pct"), 0.0)
                    last_play_at = (
                        to_unix_ts(
                            doc.get("last_play_at")
                            or doc.get("last_play_active")
                            or doc.get("last_active"),
                            now_ts,
                        )
                        or now_ts
                    )
                    client_ip = to_str(doc.get("client_ip") or doc.get("ip"), "")

                    updated = 0
                    if episode_id is None:
                        cur = conn.execute(
                            """
                            UPDATE user_activity
                            SET media_type = ?, position_sec = ?, duration_sec = ?,
                                progress_pct = ?, last_play_at = ?, client_ip = ?
                            WHERE token = ? AND media_id = ? AND episode_id IS NULL
                            """,
                            (
                                media_type,
                                position_sec,
                                duration_sec,
                                progress_pct,
                                last_play_at,
                                client_ip,
                                token,
                                media_id,
                            ),
                        )
                        updated = cur.rowcount

                    if updated == 0:
                        conn.execute(
                            """
                            INSERT INTO user_activity (
                                token, media_id, episode_id, media_type, position_sec,
                                duration_sec, progress_pct, last_play_at, client_ip
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(token, media_id, episode_id) DO UPDATE SET
                                media_type = excluded.media_type,
                                position_sec = excluded.position_sec,
                                duration_sec = excluded.duration_sec,
                                progress_pct = excluded.progress_pct,
                                last_play_at = excluded.last_play_at,
                                client_ip = excluded.client_ip
                            """,
                            (
                                token,
                                media_id,
                                episode_id,
                                media_type,
                                position_sec,
                                duration_sec,
                                progress_pct,
                                last_play_at,
                                client_ip,
                            ),
                        )
                    counts["user_activity"] += 1

            if "anime_episode_mappings" in tracking_colls:
                cursor = tracking_db["anime_episode_mappings"].find({})
                if limit is not None and limit > 0:
                    cursor = cursor.limit(limit)
                for doc in cursor:
                    provider = to_str(doc.get("provider"), "")
                    provider_id = to_str(doc.get("provider_id"), "")
                    tmdb_id = to_int(doc.get("tmdb_id"), None)
                    season_number = to_int(doc.get("season_number"), 1)
                    if not provider or not provider_id or tmdb_id is None or season_number is None:
                        continue
                    conn.execute(
                        """
                        INSERT INTO anime_episode_mappings (
                            provider, provider_id, tmdb_id, imdb_id, season_number,
                            episode_offset, episode_map_json, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(provider, provider_id, season_number) DO UPDATE SET
                            tmdb_id = excluded.tmdb_id,
                            imdb_id = excluded.imdb_id,
                            episode_offset = excluded.episode_offset,
                            episode_map_json = excluded.episode_map_json,
                            updated_at = excluded.updated_at
                        """,
                        (
                            provider,
                            provider_id,
                            tmdb_id,
                            to_str(doc.get("imdb_id"), ""),
                            season_number,
                            to_int(doc.get("episode_offset"), 0) or 0,
                            to_json(doc.get("episode_map") or doc.get("episode_map_json") or {}, "{}"),
                            to_unix_ts(doc.get("updated_at"), now_ts) or now_ts,
                        ),
                    )
                    counts["anime_episode_mappings"] += 1

            if "file_refs" in tracking_colls:
                cursor = tracking_db["file_refs"].find({})
                if limit is not None and limit > 0:
                    cursor = cursor.limit(limit)
                for doc in cursor:
                    chat_id = to_int(doc.get("chat_id"), None)
                    message_id = to_int(doc.get("message_id") or doc.get("msg_id"), None)
                    if chat_id is None or message_id is None:
                        continue
                    conn.execute(
                        """
                        INSERT INTO file_refs (
                            chat_id, message_id, dc_id, file_id, access_hash,
                            file_ref_blob, refreshed_at, expires_at, is_stale
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(chat_id, message_id) DO UPDATE SET
                            dc_id = excluded.dc_id,
                            file_id = excluded.file_id,
                            access_hash = excluded.access_hash,
                            file_ref_blob = excluded.file_ref_blob,
                            refreshed_at = excluded.refreshed_at,
                            expires_at = excluded.expires_at,
                            is_stale = excluded.is_stale
                        """,
                        (
                            chat_id,
                            message_id,
                            to_int(doc.get("dc_id"), 0) or 0,
                            to_int(doc.get("file_id"), 0) or 0,
                            to_int(doc.get("access_hash"), 0) or 0,
                            to_blob(doc.get("file_ref_blob") or doc.get("file_reference")),
                            to_unix_ts(doc.get("refreshed_at"), now_ts) or now_ts,
                            to_unix_ts(doc.get("expires_at"), None),
                            1 if doc.get("is_stale") else 0,
                        ),
                    )
                    counts["file_refs"] += 1

            conn.commit()
        except Exception:
            conn.rollback()
            raise

        # Final authoritative row counts from SQLite
        for table in (
            "media_items",
            "tv_seasons",
            "tv_episodes",
            "quality_details",
            "quality_parts",
            "users",
            "api_tokens",
            "user_activity",
            "anime_episode_mappings",
            "file_refs",
        ):
            row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
            counts[table] = int(row[0])

        mongo_parity_rows = [
            (tmdb_id, imdb_id, qcount, qsum)
            for (tmdb_id, _media_type), (imdb_id, qcount, qsum) in mongo_parity.items()
        ]
        mongo_digest = compute_parity_digest(mongo_parity_rows)
        sqlite_digest = compute_sqlite_parity_digest(conn)
        parity_match = mongo_digest == sqlite_digest

        conn.close()
        elapsed_ms = int((time.monotonic() - t0) * 1000)

        return {
            "dry_run": dry_run,
            "sqlite_path": ":memory:" if dry_run else sqlite_path,
            "db_name": db_name,
            "storage_dbs": [name for name, _ in storage_dbs],
            "counts": counts,
            "skipped_missing_tmdb": skipped_missing_tmdb,
            "mongo_parity_sha256": mongo_digest,
            "sqlite_parity_sha256": sqlite_digest,
            "parity_match": parity_match,
            "elapsed_ms": elapsed_ms,
        }
    finally:
        for client in clients:
            try:
                client.close()
            except Exception:
                pass


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Read-only MongoDB -> Pure-Rust tgstream SQLite migrator with SHA-256 parity check."
    )
    parser.add_argument(
        "--env-file",
        default=DEFAULT_ENV_FILE,
        help=f"Optional env file path (default: {DEFAULT_ENV_FILE})",
    )
    parser.add_argument(
        "--sqlite-path",
        default=DEFAULT_SQLITE_PATH,
        help=f"Target SQLite database path (default: {DEFAULT_SQLITE_PATH})",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run against an in-memory SQLite DB and verify parity without writing to disk.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional per-collection document limit for smoke testing.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    try:
        uris, db_name = resolve_mongo_config(args.env_file)
        summary = migrate(
            uris=uris,
            db_name=db_name,
            sqlite_path=args.sqlite_path,
            dry_run=args.dry_run,
            limit=args.limit,
        )
    except Exception as exc:
        safe_msg = re.sub(r"://[^/\s]*@", "://***:***@", str(exc))
        print(json.dumps({"error": safe_msg}), file=sys.stderr)
        return 1

    print(json.dumps(summary, indent=2))
    return 0 if summary.get("parity_match") else 1


if __name__ == "__main__":
    raise SystemExit(main())

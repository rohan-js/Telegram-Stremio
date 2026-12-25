"""Local SQLite WAL + FTS5 read-through projection for Telegram-Stremio.

Designed for low-RAM hosts (Oracle E2.1.Micro):
- ``mmap_size=0`` avoids page-cache double-accounting against cgroup limits.
- ``cache_size=-8000`` caps the per-connection SQLite page cache at ~8 MiB.
- ``journal_mode=WAL`` allows concurrent readers without blocking writers.
- ``synchronous=NORMAL`` balances durability and write latency in WAL mode.

This module is standalone in Phase 3C; existing ``Backend/helper/db/*.py``
modules are untouched until Phase 4 integration.
"""

from __future__ import annotations

import asyncio
from collections import deque
import json
import os
import re
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

DEFAULT_SQLITE_PROJECTION_PATH = "/mnt/stremio-downloads/cache/projection.db"
DEFAULT_ANALYTICS_FLUSH_INTERVAL_SEC = 15.0
MAX_ANALYTICS_QUEUE_SIZE = 5000

_TRUTHY_ENV = {"1", "true", "yes", "on"}
_analytics_lock = threading.Lock()
_analytics_queue: deque[Dict[str, Any]] = deque()
_default_proj_lock = threading.Lock()
_default_proj: Optional["SQLiteProjection"] = None

REQUIRED_PRAGMAS: Tuple[Tuple[str, str], ...] = (
    ("journal_mode", "WAL"),
    ("synchronous", "NORMAL"),
    ("busy_timeout", "5000"),
    ("temp_store", "MEMORY"),
    ("cache_size", "-8000"),
    ("mmap_size", "0"),
    ("wal_autocheckpoint", "1000"),
    ("foreign_keys", "ON"),
)

_FTS_TOKEN_RE = re.compile(r"[^\w]+", re.UNICODE)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS media_proj (
    media_id        TEXT PRIMARY KEY,
    media_type      TEXT NOT NULL DEFAULT '',
    tmdb_id         INTEGER,
    imdb_id         TEXT,
    title           TEXT NOT NULL DEFAULT '',
    original_title  TEXT NOT NULL DEFAULT '',
    title_english   TEXT NOT NULL DEFAULT '',
    auto_tags       TEXT NOT NULL DEFAULT '',
    release_year    INTEGER,
    source_db       TEXT NOT NULL DEFAULT '',
    payload_json    TEXT NOT NULL DEFAULT '{}',
    updated_at      REAL NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_media_proj_tmdb ON media_proj (tmdb_id);
CREATE INDEX IF NOT EXISTS idx_media_proj_imdb ON media_proj (imdb_id);
CREATE INDEX IF NOT EXISTS idx_media_proj_type_year ON media_proj (media_type, release_year DESC);
CREATE INDEX IF NOT EXISTS idx_media_proj_updated ON media_proj (updated_at DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS media_fts USING fts5(
    title,
    original_title,
    title_english,
    auto_tags,
    content='media_proj',
    content_rowid='rowid',
    tokenize='unicode61'
);

CREATE TRIGGER IF NOT EXISTS media_proj_ai AFTER INSERT ON media_proj BEGIN
    INSERT INTO media_fts(rowid, title, original_title, title_english, auto_tags)
    VALUES (new.rowid, new.title, new.original_title, new.title_english, new.auto_tags);
END;

CREATE TRIGGER IF NOT EXISTS media_proj_ad AFTER DELETE ON media_proj BEGIN
    INSERT INTO media_fts(media_fts, rowid, title, original_title, title_english, auto_tags)
    VALUES ('delete', old.rowid, old.title, old.original_title, old.title_english, old.auto_tags);
END;

CREATE TRIGGER IF NOT EXISTS media_proj_au AFTER UPDATE ON media_proj BEGIN
    INSERT INTO media_fts(media_fts, rowid, title, original_title, title_english, auto_tags)
    VALUES ('delete', old.rowid, old.title, old.original_title, old.title_english, old.auto_tags);
    INSERT INTO media_fts(rowid, title, original_title, title_english, auto_tags)
    VALUES (new.rowid, new.title, new.original_title, new.title_english, new.auto_tags);
END;

CREATE TABLE IF NOT EXISTS tokens_proj (
    token           TEXT PRIMARY KEY,
    owner           TEXT NOT NULL DEFAULT '',
    active          INTEGER NOT NULL DEFAULT 1,
    expires_at      REAL,
    payload_json    TEXT NOT NULL DEFAULT '{}',
    updated_at      REAL NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_tokens_proj_active ON tokens_proj (active, expires_at);

CREATE TABLE IF NOT EXISTS continue_watching_proj (
    token           TEXT NOT NULL,
    media_id        TEXT NOT NULL,
    media_type      TEXT NOT NULL DEFAULT '',
    season          INTEGER,
    episode         INTEGER,
    position_sec    REAL NOT NULL DEFAULT 0,
    duration_sec    REAL NOT NULL DEFAULT 0,
    progress_pct    REAL NOT NULL DEFAULT 0,
    payload_json    TEXT NOT NULL DEFAULT '{}',
    updated_at      REAL NOT NULL DEFAULT 0,
    dirty           INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (token, media_id)
);

CREATE INDEX IF NOT EXISTS idx_cw_proj_token_updated
    ON continue_watching_proj (token, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_cw_proj_dirty
    ON continue_watching_proj (dirty) WHERE dirty = 1;

CREATE TABLE IF NOT EXISTS file_refs_proj (
    ref_key         TEXT PRIMARY KEY,
    media_id        TEXT,
    chat_id         INTEGER,
    message_id      INTEGER,
    dc_id           INTEGER,
    file_reference  BLOB,
    expires_at      REAL,
    updated_at      REAL NOT NULL DEFAULT 0,
    FOREIGN KEY (media_id) REFERENCES media_proj(media_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_file_refs_media ON file_refs_proj (media_id);

CREATE TABLE IF NOT EXISTS meta_state (
    key             TEXT PRIMARY KEY,
    value           TEXT NOT NULL DEFAULT '',
    updated_at      REAL NOT NULL DEFAULT 0
);
"""


def is_sqlite_proj_enabled() -> bool:
    """Return True only when SQLITE_PROJ_ENABLED is explicitly enabled."""
    raw = os.getenv("SQLITE_PROJ_ENABLED", "")
    return raw.strip().lower() in _TRUTHY_ENV


def resolve_projection_path(path: Optional[str | os.PathLike[str]] = None) -> str:
    """Resolve the SQLite projection DB path from argument, env, or default."""
    if path:
        return str(path)
    return os.getenv("SQLITE_PROJECTION_PATH") or DEFAULT_SQLITE_PROJECTION_PATH


def get_default_projection(path: Optional[str | os.PathLike[str]] = None) -> Optional["SQLiteProjection"]:
    """Return the process-wide SQLiteProjection when enabled, else None."""
    if not is_sqlite_proj_enabled():
        return None
    global _default_proj
    resolved = resolve_projection_path(path)
    with _default_proj_lock:
        if _default_proj is None or _default_proj.path != resolved:
            if _default_proj is not None:
                _default_proj.close()
            _default_proj = SQLiteProjection(resolved)
        return _default_proj


def reset_default_projection() -> None:
    """Close and clear the cached default projection singleton (for tests)."""
    global _default_proj
    with _default_proj_lock:
        if _default_proj is not None:
            _default_proj.close()
            _default_proj = None


def enqueue_analytics_event(
    event: Dict[str, Any],
    *,
    max_size: int = MAX_ANALYTICS_QUEUE_SIZE,
) -> bool:
    """Enqueue an analytics event into the memory-bounded buffer.

    Returns True if accepted, False if invalid or the buffer is at capacity.
    """
    if not isinstance(event, dict):
        return False
    cap = max(1, int(max_size))
    item = dict(event)
    item.setdefault("queued_at", time.time())
    with _analytics_lock:
        if len(_analytics_queue) >= cap:
            return False
        _analytics_queue.append(item)
        return True


def get_pending_analytics_count() -> int:
    """Return the number of buffered analytics events awaiting flush."""
    with _analytics_lock:
        return len(_analytics_queue)


def clear_pending_analytics() -> None:
    """Discard all buffered analytics events (for tests/shutdown)."""
    with _analytics_lock:
        _analytics_queue.clear()


def flush_pending_analytics(
    flush_cb: Optional[Callable[[List[Dict[str, Any]]], Any]] = None,
    batch_size: int = 200,
    *,
    max_queue_size: int = MAX_ANALYTICS_QUEUE_SIZE,
) -> int:
    """Drain up to ``batch_size`` buffered events and pass them to ``flush_cb``.

    If ``flush_cb`` raises an exception, the batch is requeued at the front of
    the buffer (up to ``max_queue_size``) so transient DB errors do not lose
    events, and the exception is re-raised.
    """
    limit = max(1, int(batch_size))
    cap = max(1, int(max_queue_size))
    batch: List[Dict[str, Any]] = []
    with _analytics_lock:
        while _analytics_queue and len(batch) < limit:
            batch.append(_analytics_queue.popleft())
    if not batch:
        return 0
    if flush_cb is None:
        return len(batch)
    try:
        flush_cb(batch)
        return len(batch)
    except Exception:
        with _analytics_lock:
            available = max(0, cap - len(_analytics_queue))
            if available > 0:
                to_requeue = batch[-available:] if len(batch) > available else batch
                for item in reversed(to_requeue):
                    _analytics_queue.appendleft(item)
        raise


async def run_analytics_flush_loop(
    flush_cb: Callable[[List[Dict[str, Any]]], Any],
    *,
    interval_sec: float = DEFAULT_ANALYTICS_FLUSH_INTERVAL_SEC,
    batch_size: int = 200,
    stop_event: Optional[asyncio.Event] = None,
) -> None:
    """Periodically flush buffered analytics events every ``interval_sec`` seconds."""
    delay = max(0.1, float(interval_sec))
    while stop_event is None or not stop_event.is_set():
        try:
            if stop_event is not None:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=delay)
                    break
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(delay)
            flush_pending_analytics(flush_cb, batch_size=batch_size)
        except asyncio.CancelledError:
            break
        except Exception:
            continue


def _apply_pragmas(conn: sqlite3.Connection) -> None:
    """Apply all mandatory low-RAM / WAL PRAGMAs on every connection open."""
    for name, value in REQUIRED_PRAGMAS:
        conn.execute(f"PRAGMA {name}={value}")


def _normalize_tags(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple, set)):
        return " ".join(str(item).strip() for item in value if str(item).strip())
    return str(value)


def _json_dumps(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), default=str)


def _json_loads(raw: Optional[str]) -> Dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {"value": parsed}
    except (TypeError, ValueError):
        return {}


def _build_fts_query(query: str) -> str:
    """Convert raw user text into a safe FTS5 prefix MATCH expression."""
    tokens = [tok for tok in _FTS_TOKEN_RE.split(query.strip()) if tok]
    if not tokens:
        return ""
    return " AND ".join(f'"{tok}"*' for tok in tokens)


def _extract_media_id(doc: Dict[str, Any]) -> str:
    raw = doc.get("media_id") or doc.get("_id") or doc.get("imdb_id") or doc.get("tmdb_id")
    if raw is None or str(raw).strip() == "":
        raise ValueError("media document must include media_id, _id, imdb_id, or tmdb_id")
    return str(raw)


def _remove_sqlite_sidecars(db_path: Path) -> None:
    for suffix in ("-wal", "-shm"):
        sidecar = Path(f"{db_path}{suffix}")
        try:
            if sidecar.exists():
                sidecar.unlink()
        except OSError:
            pass


class SQLiteProjection:
    """Thread-safe local SQLite WAL + FTS5 projection store."""

    def __init__(self, path: Optional[str | os.PathLike[str]] = None) -> None:
        self.path = resolve_projection_path(path)
        self._lock = threading.RLock()
        self._conn: Optional[sqlite3.Connection] = None

    def open(self) -> sqlite3.Connection:
        """Open (if needed) and return a PRAGMA-configured connection."""
        with self._lock:
            if self._conn is not None:
                return self._conn
            conn = self._open_raw(self.path)
            conn.executescript(_SCHEMA_SQL)
            conn.commit()
            self._conn = conn
            return conn

    def _open_raw(self, db_path: str) -> sqlite3.Connection:
        target = Path(db_path)
        if db_path != ":memory:":
            target.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            db_path,
            timeout=5.0,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        _apply_pragmas(conn)
        return conn

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                finally:
                    self._conn = None

    def __enter__(self) -> "SQLiteProjection":
        self.open()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def get_pragmas(self) -> Dict[str, Any]:
        """Return effective values of all enforced PRAGMAs for diagnostics/tests."""
        conn = self.open()
        with self._lock:
            result: Dict[str, Any] = {}
            for name, _ in REQUIRED_PRAGMAS:
                row = conn.execute(f"PRAGMA {name}").fetchone()
                result[name] = row[0] if row is not None else None
            return result

    # ------------------------------------------------------------------
    # Watermark / meta_state
    # ------------------------------------------------------------------
    def set_watermark(self, value: str, key: str = "watermark") -> None:
        now = time.time()
        conn = self.open()
        with self._lock:
            conn.execute(
                """
                INSERT INTO meta_state (key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value,
                    updated_at = excluded.updated_at
                """,
                (key, str(value), now),
            )
            conn.commit()

    def get_watermark(self, key: str = "watermark") -> Optional[str]:
        conn = self.open()
        with self._lock:
            row = conn.execute("SELECT value FROM meta_state WHERE key = ?", (key,)).fetchone()
            return str(row["value"]) if row is not None else None

    # ------------------------------------------------------------------
    # Media projection + FTS5
    # ------------------------------------------------------------------
    def _upsert_media_conn(self, conn: sqlite3.Connection, doc: Dict[str, Any]) -> str:
        media_id = _extract_media_id(doc)
        now = time.time()
        tmdb_id = doc.get("tmdb_id")
        try:
            tmdb_id_val: Optional[int] = int(tmdb_id) if tmdb_id is not None and tmdb_id != "" else None
        except (TypeError, ValueError):
            tmdb_id_val = None
        release_year = doc.get("release_year") or doc.get("year")
        try:
            year_val: Optional[int] = int(release_year) if release_year is not None and release_year != "" else None
        except (TypeError, ValueError):
            year_val = None
        updated_at = float(doc.get("updated_at") or now)

        row_params = (
            media_id,
            str(doc.get("media_type") or doc.get("type") or ""),
            tmdb_id_val,
            str(doc.get("imdb_id") or "") or None,
            str(doc.get("title") or ""),
            str(doc.get("original_title") or ""),
            str(doc.get("title_english") or ""),
            _normalize_tags(doc.get("auto_tags")),
            year_val,
            str(doc.get("source_db") or ""),
            _json_dumps(doc),
            updated_at,
        )
        conn.execute(
            """
            INSERT INTO media_proj (
                media_id, media_type, tmdb_id, imdb_id,
                title, original_title, title_english, auto_tags,
                release_year, source_db, payload_json, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(media_id) DO UPDATE SET
                media_type     = excluded.media_type,
                tmdb_id        = excluded.tmdb_id,
                imdb_id        = excluded.imdb_id,
                title          = excluded.title,
                original_title = excluded.original_title,
                title_english  = excluded.title_english,
                auto_tags      = excluded.auto_tags,
                release_year   = excluded.release_year,
                source_db      = excluded.source_db,
                payload_json   = excluded.payload_json,
                updated_at     = excluded.updated_at
            """,
            row_params,
        )
        return media_id

    def upsert_media(self, doc: Dict[str, Any]) -> str:
        conn = self.open()
        with self._lock:
            media_id = self._upsert_media_conn(conn, doc)
            conn.commit()
            return media_id

    def delete_media(self, media_id: str) -> bool:
        conn = self.open()
        with self._lock:
            cur = conn.execute("DELETE FROM media_proj WHERE media_id = ?", (str(media_id),))
            conn.commit()
            return cur.rowcount > 0

    def get_media(self, media_id: str) -> Optional[Dict[str, Any]]:
        conn = self.open()
        with self._lock:
            row = conn.execute(
                "SELECT * FROM media_proj WHERE media_id = ?",
                (str(media_id),),
            ).fetchone()
            if row is None:
                return None
            return self._row_to_media(row)

    def search_media_fts(
        self,
        query: str,
        *,
        limit: int = 25,
        media_type: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        fts_query = _build_fts_query(query)
        if not fts_query:
            return []
        safe_limit = max(1, min(int(limit), 200))
        conn = self.open()
        with self._lock:
            if media_type:
                rows = conn.execute(
                    """
                    SELECT m.*, bm25(media_fts) AS rank
                    FROM media_fts
                    JOIN media_proj m ON m.rowid = media_fts.rowid
                    WHERE media_fts MATCH ? AND m.media_type = ?
                    ORDER BY rank ASC, m.updated_at DESC
                    LIMIT ?
                    """,
                    (fts_query, str(media_type), safe_limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT m.*, bm25(media_fts) AS rank
                    FROM media_fts
                    JOIN media_proj m ON m.rowid = media_fts.rowid
                    WHERE media_fts MATCH ?
                    ORDER BY rank ASC, m.updated_at DESC
                    LIMIT ?
                    """,
                    (fts_query, safe_limit),
                ).fetchall()
            return [self._row_to_media(row) for row in rows]

    @staticmethod
    def _row_to_media(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _json_loads(row["payload_json"])
        payload.setdefault("media_id", row["media_id"])
        payload.setdefault("media_type", row["media_type"])
        if row["tmdb_id"] is not None:
            payload.setdefault("tmdb_id", row["tmdb_id"])
        if row["imdb_id"]:
            payload.setdefault("imdb_id", row["imdb_id"])
        payload.setdefault("title", row["title"])
        payload.setdefault("original_title", row["original_title"])
        payload.setdefault("title_english", row["title_english"])
        payload.setdefault("auto_tags", row["auto_tags"])
        if row["release_year"] is not None:
            payload.setdefault("release_year", row["release_year"])
        payload.setdefault("source_db", row["source_db"])
        payload.setdefault("updated_at", row["updated_at"])
        return payload

    # ------------------------------------------------------------------
    # Token mirror
    # ------------------------------------------------------------------
    def _upsert_token_conn(self, conn: sqlite3.Connection, token: str, doc: Optional[Dict[str, Any]] = None) -> None:
        data = dict(doc or {})
        now = time.time()
        token_str = str(token)
        data.setdefault("token", token_str)
        active = 1 if data.get("active", True) else 0
        expires_at = data.get("expires_at")
        expires_val = float(expires_at) if expires_at is not None else None
        updated_at = float(data.get("updated_at") or now)

        conn.execute(
            """
            INSERT INTO tokens_proj (token, owner, active, expires_at, payload_json, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(token) DO UPDATE SET
                owner        = excluded.owner,
                active       = excluded.active,
                expires_at   = excluded.expires_at,
                payload_json = excluded.payload_json,
                updated_at   = excluded.updated_at
            """,
            (
                token_str,
                str(data.get("owner") or data.get("label") or ""),
                active,
                expires_val,
                _json_dumps(data),
                updated_at,
            ),
        )

    def upsert_token(self, token: str, doc: Optional[Dict[str, Any]] = None) -> None:
        conn = self.open()
        with self._lock:
            self._upsert_token_conn(conn, token, doc)
            conn.commit()

    def get_token(self, token: str) -> Optional[Dict[str, Any]]:
        conn = self.open()
        with self._lock:
            row = conn.execute(
                "SELECT * FROM tokens_proj WHERE token = ?",
                (str(token),),
            ).fetchone()
            if row is None:
                return None
            payload = _json_loads(row["payload_json"])
            payload.setdefault("token", row["token"])
            payload.setdefault("owner", row["owner"])
            payload["active"] = bool(row["active"])
            payload["expires_at"] = row["expires_at"]
            payload["updated_at"] = row["updated_at"]
            return payload

    def delete_token(self, token: str) -> bool:
        conn = self.open()
        with self._lock:
            cur = conn.execute("DELETE FROM tokens_proj WHERE token = ?", (str(token),))
            conn.commit()
            return cur.rowcount > 0

    # ------------------------------------------------------------------
    # Continue watching & pending analytics
    # ------------------------------------------------------------------
    def _record_watch_progress_conn(
        self,
        conn: sqlite3.Connection,
        token: str,
        media_id: str,
        *,
        media_type: str = "",
        season: Optional[int] = None,
        episode: Optional[int] = None,
        position_sec: float = 0.0,
        duration_sec: float = 0.0,
        extra: Optional[Dict[str, Any]] = None,
        updated_at: Optional[float] = None,
        dirty: bool = True,
    ) -> None:
        pos = max(0.0, float(position_sec))
        dur = max(0.0, float(duration_sec))
        pct = min(100.0, (pos / dur) * 100.0) if dur > 0 else 0.0
        ts = float(updated_at if updated_at is not None else time.time())
        payload = dict(extra or {})
        conn.execute(
            """
            INSERT INTO continue_watching_proj (
                token, media_id, media_type, season, episode,
                position_sec, duration_sec, progress_pct,
                payload_json, updated_at, dirty
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(token, media_id) DO UPDATE SET
                media_type   = excluded.media_type,
                season       = excluded.season,
                episode      = excluded.episode,
                position_sec = excluded.position_sec,
                duration_sec = excluded.duration_sec,
                progress_pct = excluded.progress_pct,
                payload_json = excluded.payload_json,
                updated_at   = excluded.updated_at,
                dirty        = excluded.dirty
            """,
            (
                str(token),
                str(media_id),
                str(media_type),
                int(season) if season is not None else None,
                int(episode) if episode is not None else None,
                pos,
                dur,
                round(pct, 2),
                _json_dumps(payload),
                ts,
                1 if dirty else 0,
            ),
        )

    def record_watch_progress(
        self,
        token: str,
        media_id: str,
        *,
        media_type: str = "",
        season: Optional[int] = None,
        episode: Optional[int] = None,
        position_sec: float = 0.0,
        duration_sec: float = 0.0,
        extra: Optional[Dict[str, Any]] = None,
        updated_at: Optional[float] = None,
        dirty: bool = True,
    ) -> None:
        conn = self.open()
        with self._lock:
            self._record_watch_progress_conn(
                conn,
                token,
                media_id,
                media_type=media_type,
                season=season,
                episode=episode,
                position_sec=position_sec,
                duration_sec=duration_sec,
                extra=extra,
                updated_at=updated_at,
                dirty=dirty,
            )
            conn.commit()

    def get_continue_watching(self, token: str, *, limit: int = 20) -> List[Dict[str, Any]]:
        safe_limit = max(1, min(int(limit), 200))
        conn = self.open()
        with self._lock:
            rows = conn.execute(
                """
                SELECT * FROM continue_watching_proj
                WHERE token = ?
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                (str(token), safe_limit),
            ).fetchall()
            return [self._row_to_cw(row) for row in rows]

    @staticmethod
    def _row_to_cw(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _json_loads(row["payload_json"])
        result = {
            "token": row["token"],
            "media_id": row["media_id"],
            "media_type": row["media_type"],
            "season": row["season"],
            "episode": row["episode"],
            "position_sec": row["position_sec"],
            "duration_sec": row["duration_sec"],
            "progress_pct": row["progress_pct"],
            "updated_at": row["updated_at"],
            "dirty": bool(row["dirty"]),
        }
        if payload:
            result["extra"] = payload
        return result

    def flush_pending_analytics(
        self,
        sink: Optional[Callable[[List[Dict[str, Any]]], Any]] = None,
        *,
        limit: int = 500,
    ) -> List[Dict[str, Any]]:
        """Collect dirty watch-progress rows and mark them flushed after ``sink`` succeeds.

        If ``sink`` raises an exception, rows remain ``dirty=1`` so the next
        flush retries without data loss.
        """
        safe_limit = max(1, min(int(limit), 5000))
        conn = self.open()
        with self._lock:
            rows = conn.execute(
                """
                SELECT * FROM continue_watching_proj
                WHERE dirty = 1
                ORDER BY updated_at ASC
                LIMIT ?
                """,
                (safe_limit,),
            ).fetchall()
            pending = [self._row_to_cw(row) for row in rows]
            if not pending:
                return []
            if sink is not None:
                sink(pending)
            keys: Sequence[Tuple[str, str]] = [(r["token"], r["media_id"]) for r in rows]
            conn.executemany(
                "UPDATE continue_watching_proj SET dirty = 0 WHERE token = ? AND media_id = ?",
                keys,
            )
            conn.commit()
            return pending

    # ------------------------------------------------------------------
    # Atomic full rebuild
    # ------------------------------------------------------------------
    def atomic_rebuild(
        self,
        *,
        media_items: Iterable[Dict[str, Any]] = (),
        tokens: Iterable[Dict[str, Any]] = (),
        continue_watching: Iterable[Dict[str, Any]] = (),
        file_refs: Iterable[Dict[str, Any]] = (),
        watermark: Optional[str] = None,
    ) -> Dict[str, int]:
        """Build a fresh projection DB in a temp file and atomically swap it in."""
        target = Path(self.path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = Path(f"{target}.tmp.{os.getpid()}.{time.time_ns()}")

        counts = {"media": 0, "tokens": 0, "continue_watching": 0, "file_refs": 0}
        tmp_conn: Optional[sqlite3.Connection] = None

        try:
            tmp_conn = self._open_raw(str(tmp_path))
            tmp_conn.executescript(_SCHEMA_SQL)

            for item in media_items:
                self._upsert_media_conn(tmp_conn, item)
                counts["media"] += 1

            for tok_doc in tokens:
                token_str = tok_doc.get("token") or tok_doc.get("_id")
                if not token_str:
                    continue
                self._upsert_token_conn(tmp_conn, str(token_str), tok_doc)
                counts["tokens"] += 1

            for cw in continue_watching:
                token_str = cw.get("token")
                media_id = cw.get("media_id")
                if not token_str or not media_id:
                    continue
                self._record_watch_progress_conn(
                    tmp_conn,
                    str(token_str),
                    str(media_id),
                    media_type=str(cw.get("media_type") or ""),
                    season=cw.get("season"),
                    episode=cw.get("episode"),
                    position_sec=float(cw.get("position_sec") or 0.0),
                    duration_sec=float(cw.get("duration_sec") or 0.0),
                    extra=cw.get("extra"),
                    updated_at=cw.get("updated_at"),
                    dirty=bool(cw.get("dirty", False)),
                )
                counts["continue_watching"] += 1

            for ref in file_refs:
                ref_key = ref.get("ref_key")
                if not ref_key:
                    continue
                tmp_conn.execute(
                    """
                    INSERT OR REPLACE INTO file_refs_proj (
                        ref_key, media_id, chat_id, message_id,
                        dc_id, file_reference, expires_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        str(ref_key),
                        str(ref["media_id"]) if ref.get("media_id") is not None else None,
                        ref.get("chat_id"),
                        ref.get("message_id"),
                        ref.get("dc_id"),
                        ref.get("file_reference"),
                        ref.get("expires_at"),
                        float(ref.get("updated_at") or time.time()),
                    ),
                )
                counts["file_refs"] += 1

            if watermark is not None:
                tmp_conn.execute(
                    """
                    INSERT INTO meta_state (key, value, updated_at)
                    VALUES ('watermark', ?, ?)
                    ON CONFLICT(key) DO UPDATE SET
                        value = excluded.value,
                        updated_at = excluded.updated_at
                    """,
                    (str(watermark), time.time()),
                )

            tmp_conn.commit()
            tmp_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            tmp_conn.close()
            tmp_conn = None
            _remove_sqlite_sidecars(tmp_path)

            with self._lock:
                if self._conn is not None:
                    self._conn.close()
                    self._conn = None
                _remove_sqlite_sidecars(target)
                os.replace(tmp_path, target)
                # Re-open immediately so PRAGMAs and WAL state are active.
                conn = self._open_raw(self.path)
                conn.executescript(_SCHEMA_SQL)
                conn.commit()
                self._conn = conn

            return counts
        except Exception:
            if tmp_conn is not None:
                try:
                    tmp_conn.close()
                except Exception:
                    pass
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass
            _remove_sqlite_sidecars(tmp_path)
            raise

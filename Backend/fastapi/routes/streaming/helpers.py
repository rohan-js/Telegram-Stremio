"""Shared helper utilities for streaming routes."""

import asyncio
import mimetypes
import sys
import time
from collections import deque
from pathlib import Path
from typing import Dict
from urllib.parse import quote

from fastapi import HTTPException

from Backend import db
from Backend.helper.custom_dl import ACTIVE_STREAMS, RECENT_STREAMS
from Backend.logger import LOGGER

_TITLE_CACHE: Dict[str, tuple] = {}
_title_cache = _TITLE_CACHE
_TITLE_CACHE_TTL = 300
_TITLE_CACHE_MAX = 512

VIDEO_MIME_BY_EXTENSION = {
    ".mkv": "video/x-matroska",
    ".mp4": "video/mp4",
    ".m4v": "video/mp4",
    ".webm": "video/webm",
    ".avi": "video/x-msvideo",
    ".mov": "video/quicktime",
    ".flv": "video/x-flv",
    ".wmv": "video/x-ms-wmv",
    ".ts": "video/mp2t",
}

SUBTITLE_MIME_BY_EXTENSION = {
    ".srt": "application/x-subrip; charset=utf-8",
    ".vtt": "text/vtt; charset=utf-8",
    ".ass": "text/x-ssa; charset=utf-8",
    ".ssa": "text/x-ssa; charset=utf-8",
    ".sub": "text/plain; charset=utf-8",
}


def _sr(name: str, default):
    """Resolve a symbol through stream_routes if loaded, preserving test monkeypatches."""
    mod = sys.modules.get("Backend.fastapi.routes.stream_routes")
    return getattr(mod, name, default) if mod is not None else default


def _prune_title_cache() -> None:
    """Bound the TTL cache: expired entries first, then oldest-by-expiry.

    The TTL was checked on read but entries were never removed, so the dict
    grew with every stream id ever seen for the process lifetime."""
    cache = _sr("_title_cache", _title_cache)
    max_entries = int(_sr("_TITLE_CACHE_MAX", _TITLE_CACHE_MAX))
    if len(cache) <= max_entries:
        return
    now = _sr("time", time).time()
    for key in [k for k, v in cache.items() if now >= v[1]]:
        cache.pop(key, None)
    overflow = len(cache) - max_entries
    if overflow > 0:
        oldest = sorted(cache.items(), key=lambda kv: kv[1][1])[:overflow]
        for key, _ in oldest:
            cache.pop(key, None)


async def _lookup_title(stream_id_hash: str, decoded_name: str) -> str:
    """Resolve a stream title from the TTL cache, DB, or the decoded URL name."""
    if not stream_id_hash:
        return decoded_name
    cache = _sr("_title_cache", _title_cache)
    ttl = int(_sr("_TITLE_CACHE_TTL", _TITLE_CACHE_TTL))
    db_obj = _sr("db", db)
    prune_fn = _sr("_prune_title_cache", _prune_title_cache)

    now = _sr("time", time).time()
    cached = cache.get(stream_id_hash)
    if cached and now < cached[1]:
        return cached[0] or decoded_name
    db_title = await db_obj.get_title_by_stream_id(stream_id_hash)
    cache[stream_id_hash] = (db_title, now + ttl)
    prune_fn()
    return db_title or decoded_name


def _content_disposition(file_name, disposition="inline"):
    ascii_fallback = str(file_name).encode("ascii", "ignore").decode("ascii").replace('"', "").strip() or "file"
    return f"{disposition}; filename=\"{ascii_fallback}\"; filename*=UTF-8''{quote(str(file_name), safe='')}"


def resolve_video_mime_type(file_name: str | None, telegram_mime: str | None = None) -> str:
    ext = Path(file_name or "").suffix.lower()
    if ext in VIDEO_MIME_BY_EXTENSION:
        return VIDEO_MIME_BY_EXTENSION[ext]

    telegram_mime = (telegram_mime or "").split(";", 1)[0].strip().lower()
    if telegram_mime.startswith("video/"):
        return telegram_mime

    guessed_mime = mimetypes.guess_type(file_name or "")[0]
    return guessed_mime or "application/octet-stream"


def make_json_safe(obj):
    if isinstance(obj, deque):
        return [make_json_safe(v) for v in obj]
    if isinstance(obj, (set, tuple)):
        return [make_json_safe(v) for v in obj]
    if isinstance(obj, bytes):
        return obj.decode("utf-8", errors="ignore")
    if isinstance(obj, dict):
        return {k: make_json_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [make_json_safe(v) for v in obj]
    return obj


def subtitle_mime_type(name: str | None) -> str:
    ext = Path(name or "").suffix.lower()
    return SUBTITLE_MIME_BY_EXTENSION.get(ext, "text/plain; charset=utf-8")


def parse_range_header(range_header: str, file_size: int):
    """
    Parse HTTP Range header.

    Supports:
    bytes=1000-2000
    bytes=1000-
    bytes=-2000
    """
    if not range_header:
        return 0, file_size - 1

    try:
        value = range_header.replace("bytes=", "").strip()
        start_str, end_str = value.split("-")

        if start_str == "":
            length = int(end_str)
            start = file_size - length
            end = file_size - 1
        elif end_str == "":
            start = int(start_str)
            end = file_size - 1
        else:
            start = int(start_str)
            end = int(end_str)

    except Exception:
        raise HTTPException(
            status_code=416,
            detail="Invalid Range header",
            headers={"Content-Range": f"bytes */{file_size}"},
        )

    if start < 0:
        start = 0

    if end >= file_size:
        end = file_size - 1

    if end < start:
        raise HTTPException(
            status_code=416,
            detail="Requested Range Not Satisfiable",
            headers={"Content-Range": f"bytes */{file_size}"},
        )

    return start, end


async def track_usage_from_stats(stream_id: str, token: str, token_data: dict):
    await asyncio.sleep(2)

    active_streams = _sr("ACTIVE_STREAMS", ACTIVE_STREAMS)
    recent_streams = _sr("RECENT_STREAMS", RECENT_STREAMS)
    db_obj = _sr("db", db)

    limits = token_data.get("limits", {}) if token_data else {}
    usage = token_data.get("usage", {}) if token_data else {}

    daily_limit_gb = limits.get("daily_limit_gb")
    monthly_limit_gb = limits.get("monthly_limit_gb")

    initial_daily_bytes = usage.get("daily", {}).get("bytes", 0)
    initial_monthly_bytes = usage.get("monthly", {}).get("bytes", 0)

    last_tracked_bytes = 0
    update_interval = 10

    try:
        while True:
            await asyncio.sleep(update_interval)
            stream_info = active_streams.get(stream_id)
            if not stream_info:
                for rec in recent_streams:
                    if rec.get("stream_id") == stream_id:
                        final_bytes = rec.get("total_bytes", 0)
                        delta = final_bytes - last_tracked_bytes
                        if delta > 0:
                            try:
                                await db_obj.update_token_usage(token, delta)
                                LOGGER.debug(f"Final usage update for {stream_id}: {delta} bytes")
                            except Exception as e:
                                LOGGER.error(f"Final usage update failed: {e}")
                        break
                return

            current_bytes = stream_info.get("total_bytes", 0)
            delta = current_bytes - last_tracked_bytes

            if delta > 0:
                try:
                    await db_obj.update_token_usage(token, delta)
                    last_tracked_bytes = current_bytes
                    LOGGER.debug(f"Updated usage for {stream_id}: +{delta} bytes (total: {current_bytes})")
                except Exception as e:
                    LOGGER.error(f"Periodic usage update failed: {e}")

            # Check limits (don't stop stream, just log - client manages connection)
            if daily_limit_gb and daily_limit_gb > 0:
                current_daily_gb = (initial_daily_bytes + current_bytes) / (1024 ** 3)
                if current_daily_gb >= daily_limit_gb:
                    LOGGER.debug(f"Daily limit reached for token, stream {stream_id} may be blocked by verify_token")

            if monthly_limit_gb and monthly_limit_gb > 0:
                current_monthly_gb = (initial_monthly_bytes + current_bytes) / (1024 ** 3)
                if current_monthly_gb >= monthly_limit_gb:
                    LOGGER.debug(f"Monthly limit reached for token, stream {stream_id} may be blocked by verify_token")

    except asyncio.CancelledError:
        stream_info = active_streams.get(stream_id)
        if stream_info:
            current_bytes = stream_info.get("total_bytes", 0)
            delta = current_bytes - last_tracked_bytes
            if delta > 0:
                try:
                    await db_obj.update_token_usage(token, delta)
                    LOGGER.info(f"Cancelled - final update for {stream_id}: {delta} bytes")
                except Exception as e:
                    LOGGER.error(f"Cancelled usage update failed: {e}")

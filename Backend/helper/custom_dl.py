import asyncio
import base64
import json
import os
import time
import secrets
from hashlib import sha256
from pathlib import Path
from collections import deque, OrderedDict
from typing import Any, Callable, Dict, List, Union, Optional, Tuple
import traceback
from fastapi import Request
from pyrogram import Client, raw, utils
from pyrogram.crypto import aes
from pyrogram.errors import AuthBytesInvalid, RPCError, FloodWait
from pyrogram.file_id import FileId, FileType, ThumbnailSource
from pyrogram.session import Session, Auth
from Backend.logger import LOGGER
from Backend.helper.bounded import BoundedDict
from Backend.helper.exceptions import FIleNotFound
from Backend.helper.pyro import get_file_ids
from Backend import db
from Backend.pyrofork.bot import (
    work_loads,
    multi_clients,
    client_dc_map,
    client_failures,
    client_avg_mbps,
    client_cooldowns,
    client_dc_cooldowns,
    client_last_errors,
)
from Backend.config import Telegram
from Backend.helper import spill_cache, disk_cache
from Backend.helper import pyrogram_patches
from Backend.pyrofork.clients import client_egress_lanes

ACTIVE_STREAMS: Dict[str, Dict] = {}
RECENT_STREAMS = deque(maxlen=20)
STALE_STREAM_IDLE = 180
_STALE_CLEANER_STARTED = False


_client_reconnect_locks: Dict[int, asyncio.Lock] = {}
_client_reconnect_last_ts: Dict[int, float] = {}
_RECONNECT_MIN_INTERVAL_SEC = 15.0


def _is_client_healthy(client: Any) -> bool:
    """Return True if a PyroFork client is connected, initialized, and has active workers."""
    if client is None:
        return False
    if not getattr(client, "is_connected", False):
        return False
    if not getattr(client, "is_initialized", True):
        return False
    if not getattr(client, "no_updates", False):
        dispatcher = getattr(client, "dispatcher", None)
        if dispatcher is not None and not getattr(dispatcher, "is_started", True):
            return False
    return True


def _get_mem_available_mb() -> Optional[int]:
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(int(line.split()[1]) / 1024)
    except Exception:
        return None
    return None


async def _reconnect_client(client_index: int, client: Any) -> bool:
    """Locked, backed-off reconnect for a disconnected or NoWorkersRunning client."""
    if client is None:
        return False
    idx = int(client_index)
    lock = _client_reconnect_locks.get(idx)
    if lock is None:
        lock = asyncio.Lock()
        _client_reconnect_locks[idx] = lock
    if lock.locked():
        return False

    now = time.monotonic()
    last_ts = _client_reconnect_last_ts.get(idx, 0.0)
    if (now - last_ts) < _RECONNECT_MIN_INTERVAL_SEC:
        return False

    async with lock:
        now = time.monotonic()
        last_ts = _client_reconnect_last_ts.get(idx, 0.0)
        if (now - last_ts) < _RECONNECT_MIN_INTERVAL_SEC:
            return False
        _client_reconnect_last_ts[idx] = now

        LOGGER.info("Self-healing reconnect starting for client=%s", idx)
        try:
            stop_fn = getattr(client, "stop", None)
            if callable(stop_fn):
                try:
                    await stop_fn()
                except Exception as stop_exc:
                    LOGGER.debug("Client %s stop during reconnect ignored: %s", idx, stop_exc)

            media_sessions = getattr(client, "media_sessions", None)
            if isinstance(media_sessions, dict):
                for dc_id, sess in list(media_sessions.items()):
                    media_sessions.pop(dc_id, None)
                    try:
                        await sess.stop()
                    except Exception:
                        pass

            start_fn = getattr(client, "start", None)
            if callable(start_fn):
                await start_fn()

            streamer = ByteStreamer._instances.get(idx)
            if streamer is not None:
                await streamer._prewarm_sessions()

            LOGGER.info("Self-healing reconnect succeeded for client=%s", idx)
            return True
        except Exception as exc:
            LOGGER.warning("Self-healing reconnect failed for client=%s: %s", idx, exc)
            return False


async def _cleanup_stale_streams():
    """Reap ghost stream entries (crashed producers, vanished viewers) that
    the poll-based prune can miss: idle too long, or zero bytes for 60s.
    Ported from upstream v5.0.2."""
    while True:
        try:
            await asyncio.sleep(30)
            now = time.time()
            stale = []
            for sid, entry in list(ACTIVE_STREAMS.items()):
                last = entry.get("last_ts") or entry.get("start_ts") or 0
                status = entry.get("status") or "active"
                total = entry.get("total_bytes") or 0
                idle = now - last
                if status != "active" or idle > STALE_STREAM_IDLE or (total == 0 and idle > 60):
                    stale.append(sid)
            for sid in stale:
                try:
                    entry = ACTIVE_STREAMS.pop(sid, None)
                    if entry:
                        entry["status"] = "stale"
                        entry["end_ts"] = now
                        RECENT_STREAMS.appendleft(entry)
                        # load_held marks that this entry still owns the
                        # work-load increment — release at most once, even if
                        # the consumer's finally also runs (double-decrement
                        # window while status is terminal; upstream 04d279c).
                        idx = entry.get("client_index")
                        if entry.pop("load_held", False) and idx is not None and idx in work_loads:
                            work_loads[idx] = max(0, work_loads[idx] - 1)
                except Exception:
                    pass
        except Exception:
            pass


def _ensure_stale_cleaner():
    global _STALE_CLEANER_STARTED
    if not _STALE_CLEANER_STARTED:
        _STALE_CLEANER_STARTED = True
        asyncio.create_task(_cleanup_stale_streams())
client_dc_avg_mbps: Dict[Tuple[int, int], float] = {}
client_dc_ttfb_sec: Dict[Tuple[int, int], float] = {}
# Last time a (client, DC) pair produced a successful fetch/probe. Lets the
# smart-routing trust window skip a live probe on repeat opens.
client_dc_last_seen: Dict[Tuple[int, int], float] = {}

# In-flight single-flight chunk coalescing: (chat_id, msg_id, aligned_offset) -> Future
_in_flight_chunks: Dict[Tuple[int, int, int], asyncio.Future] = {}

# Persisted file_reference + access_hash store (bounded LRU, atomic debounced write)
_FILE_REF_MAX_ENTRIES = 2000
_FILE_REF_FLUSH_INTERVAL_SEC = 5.0
_file_ref_store: OrderedDict[str, dict] = OrderedDict()
_file_ref_loaded_path: Optional[str] = None
_file_ref_dirty: bool = False
_file_ref_last_flush_ts: float = 0.0
_file_ref_flush_handle: Optional[asyncio.TimerHandle] = None


def _file_refs_path() -> Path:
    return disk_cache.cache_root_dir() / "file_refs.json"


def _ensure_file_refs_loaded() -> None:
    global _file_ref_loaded_path
    path = _file_refs_path()
    path_str = str(path)
    if _file_ref_loaded_path == path_str:
        return
    _file_ref_store.clear()
    _file_ref_loaded_path = path_str
    try:
        if path.exists():
            raw_data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(raw_data, dict):
                for k, v in raw_data.items():
                    if isinstance(v, dict):
                        _file_ref_store[str(k)] = v
                while len(_file_ref_store) > _FILE_REF_MAX_ENTRIES:
                    _file_ref_store.popitem(last=False)
    except Exception as exc:
        LOGGER.debug("Failed to load file_refs.json: %s", exc)


def _write_file_refs_atomic(path: Path, payload: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".json.tmp")
    tmp_path.write_text(payload, encoding="utf-8")
    os.replace(tmp_path, path)


def _flush_file_refs_now() -> None:
    global _file_ref_dirty, _file_ref_last_flush_ts, _file_ref_flush_handle
    _file_ref_flush_handle = None
    if not _file_ref_dirty:
        return
    path = _file_refs_path()
    try:
        payload = json.dumps(dict(_file_ref_store), separators=(",", ":"))
        _write_file_refs_atomic(path, payload)
        _file_ref_dirty = False
        _file_ref_last_flush_ts = time.monotonic()
    except Exception as exc:
        LOGGER.debug("Failed to flush file_refs.json: %s", exc)


async def _flush_file_refs_async() -> None:
    global _file_ref_dirty, _file_ref_last_flush_ts, _file_ref_flush_handle
    _file_ref_flush_handle = None
    if not _file_ref_dirty:
        return
    path = _file_refs_path()
    try:
        payload = json.dumps(dict(_file_ref_store), separators=(",", ":"))
        await asyncio.to_thread(_write_file_refs_atomic, path, payload)
        _file_ref_dirty = False
        _file_ref_last_flush_ts = time.monotonic()
    except Exception as exc:
        LOGGER.debug("Failed to flush file_refs.json: %s", exc)


def _schedule_file_refs_flush(force: bool = False) -> None:
    global _file_ref_dirty, _file_ref_flush_handle
    _file_ref_dirty = True
    now = time.monotonic()
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        _flush_file_refs_now()
        return
    if force or (now - _file_ref_last_flush_ts) >= _FILE_REF_FLUSH_INTERVAL_SEC:
        loop.create_task(_flush_file_refs_async())
        return
    if _file_ref_flush_handle is None:
        delay = max(0.1, _FILE_REF_FLUSH_INTERVAL_SEC - (now - _file_ref_last_flush_ts))
        _file_ref_flush_handle = loop.call_later(
            delay, lambda: loop.create_task(_flush_file_refs_async())
        )


def _file_ref_key(client_idx: int, chat_id: int, msg_id: int) -> str:
    return f"{int(client_idx)}:{int(chat_id)}:{int(msg_id)}"


def _load_persisted_file_ref(client_idx: int, chat_id: int, msg_id: int) -> Optional[FileId]:
    _ensure_file_refs_loaded()
    key = _file_ref_key(client_idx, chat_id, msg_id)
    entry = _file_ref_store.get(key)
    if not entry:
        return None
    try:
        media_id = entry.get("media_id")
        access_hash = entry.get("access_hash")
        dc_id = entry.get("dc_id")
        ref_b64 = entry.get("file_reference_b64")
        if media_id is None or access_hash is None or not dc_id or ref_b64 is None:
            return None
        file_type_val = int(entry.get("file_type", FileType.DOCUMENT.value))
        fid = FileId(
            file_type=FileType(file_type_val),
            dc_id=int(dc_id),
            media_id=int(media_id),
            access_hash=int(access_hash),
            file_reference=base64.b64decode(ref_b64),
            thumbnail_size=str(entry.get("thumbnail_size") or ""),
        )
        setattr(fid, "file_name", entry.get("file_name") or "")
        setattr(fid, "file_size", int(entry.get("file_size") or 0))
        setattr(fid, "mime_type", entry.get("mime_type") or "")
        setattr(fid, "unique_id", entry.get("unique_id") or "")
        _file_ref_store.move_to_end(key)
        return fid
    except Exception:
        _file_ref_store.pop(key, None)
        return None


def _save_persisted_file_ref(client_idx: int, chat_id: int, msg_id: int, file_id: FileId) -> None:
    try:
        media_id = getattr(file_id, "media_id", None)
        access_hash = getattr(file_id, "access_hash", None)
        dc_id = getattr(file_id, "dc_id", None)
        file_type = getattr(file_id, "file_type", None)
        if media_id is None or access_hash is None or not dc_id or file_type is None:
            return
        if file_type == FileType.CHAT_PHOTO:
            return
        _ensure_file_refs_loaded()
        key = _file_ref_key(client_idx, chat_id, msg_id)
        ft_val = int(file_type.value) if hasattr(file_type, "value") else int(file_type)
        ref_bytes = bytes(getattr(file_id, "file_reference", b"") or b"")
        _file_ref_store[key] = {
            "media_id": int(media_id),
            "access_hash": int(access_hash),
            "file_reference_b64": base64.b64encode(ref_bytes).decode("ascii"),
            "dc_id": int(dc_id),
            "file_size": int(getattr(file_id, "file_size", 0) or 0),
            "mime_type": str(getattr(file_id, "mime_type", "") or ""),
            "file_type": ft_val,
            "file_name": str(getattr(file_id, "file_name", "") or ""),
            "unique_id": str(getattr(file_id, "unique_id", "") or ""),
            "thumbnail_size": str(getattr(file_id, "thumbnail_size", "") or ""),
            "ts": time.time(),
        }
        _file_ref_store.move_to_end(key)
        while len(_file_ref_store) > _FILE_REF_MAX_ENTRIES:
            _file_ref_store.popitem(last=False)
        _schedule_file_refs_flush()
    except Exception as exc:
        LOGGER.debug("Failed to persist file_ref for (%s, %s, %s): %s", client_idx, chat_id, msg_id, exc)


def _invalidate_persisted_file_ref(client_idx: int, chat_id: int, msg_id: int) -> None:
    _ensure_file_refs_loaded()
    key = _file_ref_key(client_idx, chat_id, msg_id)
    if key in _file_ref_store:
        _file_ref_store.pop(key, None)
        _schedule_file_refs_flush()

_client_semaphores: Dict[int, asyncio.Semaphore] = {}
_global_chunk_semaphore: Optional[asyncio.Semaphore] = None


def get_client_semaphore(client_index: int) -> asyncio.Semaphore:
    """Return the per-client MTProto request concurrency semaphore."""
    idx = int(client_index)
    if idx not in _client_semaphores:
        max_concurrent = max(1, int(getattr(Telegram, "TELEGRAM_MAX_CONCURRENT_PER_CLIENT", 6) or 6))
        _client_semaphores[idx] = asyncio.Semaphore(max_concurrent)
    return _client_semaphores[idx]


def get_global_chunk_semaphore() -> asyncio.Semaphore:
    """Return the global concurrent chunk semaphore protecting total VPS socket load."""
    global _global_chunk_semaphore
    if _global_chunk_semaphore is None:
        max_global = max(1, int(getattr(Telegram, "TELEGRAM_MAX_GLOBAL_CONCURRENT_CHUNKS", 24) or 24))
        _global_chunk_semaphore = asyncio.Semaphore(max_global)
    return _global_chunk_semaphore


def record_client_floodwait(client_index: int, target_dc: int, wait_sec: int) -> None:
    """Put a client on cooldown when Telegram issues FloodWait(x)."""
    try:
        if not bool(getattr(Telegram, "TELEGRAM_FLOODWAIT_AUTO_COOLDOWN", True)):
            return
        client_index = int(client_index)
        target_dc = int(target_dc or 0)
        wait_sec = max(1, int(wait_sec or 1))
        until = time.time() + wait_sec + 2
        client_cooldowns[client_index] = until
        if target_dc:
            client_dc_cooldowns[(client_index, target_dc)] = until
        LOGGER.warning(
            "Telegram FloodWait protection: client=%s target_dc=%s wait=%ss cooldown_until=%s",
            client_index,
            target_dc,
            wait_sec,
            round(until, 1),
        )
    except Exception as e:
        LOGGER.debug("Error recording client floodwait: %s", e)


class TailCache:
    """Bounded in-memory LRU cache for the final N KB (MKV Cues / MP4 Moov atom) of media files.
    Satisfies ExoPlayer duration & seek index lookups in <5ms without a Telegram round-trip."""

    def __init__(self, max_entries: int = 64):
        self.max_entries = max_entries
        self._cache: OrderedDict[Tuple[int, int], Tuple[int, bytes]] = OrderedDict()
        self._lock = asyncio.Lock()

    async def get_tail(self, chat_id: int, message_id: int, start_offset: int, length: int) -> Optional[bytes]:
        key = (int(chat_id), int(message_id))
        async with self._lock:
            if key not in self._cache:
                return None
            tail_offset, tail_bytes = self._cache[key]
            self._cache.move_to_end(key)

        tail_end = tail_offset + len(tail_bytes)
        req_end = start_offset + length
        if start_offset >= tail_offset and req_end <= tail_end:
            rel_start = start_offset - tail_offset
            rel_end = rel_start + length
            return tail_bytes[rel_start:rel_end]
        return None

    async def put_tail(self, chat_id: int, message_id: int, tail_offset: int, tail_bytes: bytes) -> None:
        if not tail_bytes:
            return
        key = (int(chat_id), int(message_id))
        max_entries = self.max_entries or max(8, int(getattr(Telegram, "TELEGRAM_TAIL_CACHE_MAX_ENTRIES", 64) or 64))
        async with self._lock:
            self._cache[key] = (int(tail_offset), tail_bytes)
            self._cache.move_to_end(key)
            while len(self._cache) > max_entries:
                self._cache.popitem(last=False)

    def clear(self) -> None:
        self._cache.clear()


TAIL_CACHE = TailCache()


class HeadCache:
    """Bounded in-memory LRU cache for the first N KB (Chunk 0 / container headers) of top-ranked media streams.
    Pre-buffered during the stream picker screen to achieve sub-5ms click-to-play latency."""

    def __init__(self, max_entries: int = 32):
        self.max_entries = max_entries
        self._cache: OrderedDict[Tuple[int, int], bytes] = OrderedDict()
        self._lock = asyncio.Lock()

    async def get_head(self, chat_id: int, message_id: int, start_offset: int, length: int) -> Optional[bytes]:
        key = (int(chat_id), int(message_id))
        async with self._lock:
            if key not in self._cache:
                return None
            head_bytes = self._cache[key]
            self._cache.move_to_end(key)

        head_len = len(head_bytes)
        req_end = start_offset + length
        if start_offset < head_len:
            end = min(req_end, head_len)
            return head_bytes[start_offset:end]
        return None

    async def put_head(self, chat_id: int, message_id: int, head_bytes: bytes) -> None:
        if not head_bytes:
            return
        key = (int(chat_id), int(message_id))
        max_entries = self.max_entries or max(8, int(getattr(Telegram, "STREAM_PICKER_PREBUFFER_MAX_ENTRIES", 32) or 32))
        async with self._lock:
            self._cache[key] = head_bytes
            self._cache.move_to_end(key)
            while len(self._cache) > max_entries:
                self._cache.popitem(last=False)

    def clear(self) -> None:
        self._cache.clear()


HEAD_CACHE = HeadCache()


class SeekCache:
    """Bounded in-memory LRU seek window cache.
    Coalesces ExoPlayer / VLC micro-range seek probes (16KB, 32KB, 64KB) into a single 512KB aligned fetch,
    enabling instant (<150ms) seeking and scrubbing without firing repeated MTProto requests.
    Holds up to SEEK_CACHE_WINDOWS_PER_FILE windows per file so skip-target
    pre-warm (+10s/+30s/-10s) can coexist with the window being watched."""

    def __init__(self, max_entries: Optional[int] = None, ttl_sec: Optional[float] = None, windows_per_file: Optional[int] = None):
        self.max_entries = max_entries
        self.ttl_sec = ttl_sec
        self.windows_per_file = windows_per_file
        # (chat_id, message_id) -> OrderedDict[aligned_start -> (block_end, block_bytes, put_ts)]
        self._cache: OrderedDict[Tuple[int, int], OrderedDict[int, Tuple[int, bytes, float]]] = OrderedDict()
        self._lock = asyncio.Lock()

    def _windows_per_file_limit(self) -> int:
        if self.windows_per_file is not None:
            return max(1, int(self.windows_per_file))
        return max(1, int(getattr(Telegram, "SEEK_CACHE_WINDOWS_PER_FILE", 4) or 4))

    async def get_seek_range(self, chat_id: int, message_id: int, start_offset: int, length: int) -> Optional[bytes]:
        key = (int(chat_id), int(message_id))
        now = time.time()
        ttl = self.ttl_sec if self.ttl_sec is not None else float(getattr(Telegram, "SEEK_CACHE_TTL_SEC", 10.0) or 10.0)
        req_end = start_offset + length
        async with self._lock:
            windows = self._cache.get(key)
            if not windows:
                return None
            hit: Optional[bytes] = None
            expired: list = []
            for aligned, (block_end, block_bytes, ts) in windows.items():
                if now - ts > ttl:
                    expired.append(aligned)
                    continue
                if start_offset >= aligned and req_end <= block_end:
                    rel_start = start_offset - aligned
                    hit = block_bytes[rel_start : rel_start + length]
                    windows.move_to_end(aligned)
                    break
            for a in expired:
                windows.pop(a, None)
            if not windows:
                self._cache.pop(key, None)
                return None
            self._cache.move_to_end(key)
            return hit

    async def put_seek_block(self, chat_id: int, message_id: int, block_start: int, block_bytes: bytes) -> None:
        if not block_bytes:
            return
        key = (int(chat_id), int(message_id))
        block_end = block_start + len(block_bytes)
        now = time.time()
        max_entries = self.max_entries if self.max_entries is not None else max(4, int(getattr(Telegram, "SEEK_CACHE_MAX_ENTRIES", 16) or 16))
        async with self._lock:
            windows = self._cache.get(key)
            if windows is None:
                windows = OrderedDict()
                self._cache[key] = windows
            windows[int(block_start)] = (int(block_end), block_bytes, now)
            windows.move_to_end(int(block_start))
            per_file = self._windows_per_file_limit()
            while len(windows) > per_file:
                windows.popitem(last=False)
            self._cache.move_to_end(key)
            while len(self._cache) > max_entries:
                self._cache.popitem(last=False)

    def clear(self) -> None:
        self._cache.clear()


SEEK_CACHE = SeekCache()

# Per-file Telegram CDN blacklist (in-memory only): a file whose CDN path keeps
# failing is served from its master DC until the short TTL expires, instead of
# erroring every chunk. Keyed by (location.id, location.access_hash).
_cdn_file_failures: Dict[Tuple[int, int], int] = {}
_cdn_file_disabled_until: Dict[Tuple[int, int], float] = {}
_MAX_CDN_BLACKLIST_ENTRIES = 2048


class TelegramCdnFetchError(RuntimeError):
    """Raised when a Telegram CDN redirect cannot be fetched safely."""


def _cdn_location_key(location: Any) -> Optional[Tuple[int, int]]:
    """Stable in-memory key for a file; None when the location carries no id."""
    try:
        loc_id = int(getattr(location, "id", 0) or 0)
        loc_access = int(getattr(location, "access_hash", 0) or 0)
    except Exception:
        return None
    if loc_id <= 0:
        return None
    return (loc_id, loc_access)


def _ema(previous: float, current: float, weight: float = 0.3) -> float:
    if previous <= 0:
        return current
    return (1 - weight) * previous + weight * current


def update_client_dc_metrics(
    client_index: int,
    target_dc: int,
    mbps: float,
    ttfb_sec: Optional[float] = None,
) -> None:
    """Remember how a helper performs against the file's Telegram DC."""
    try:
        target_dc = int(target_dc or 0)
        mbps = float(mbps or 0.0)
        if target_dc <= 0 or mbps <= 0:
            return

        key = (int(client_index), target_dc)
        client_dc_avg_mbps[key] = _ema(float(client_dc_avg_mbps.get(key, 0.0) or 0.0), mbps)
        client_dc_last_seen[key] = time.time()

        if ttfb_sec is not None:
            ttfb_sec = float(ttfb_sec)
            if ttfb_sec > 0:
                client_dc_ttfb_sec[key] = _ema(float(client_dc_ttfb_sec.get(key, 0.0) or 0.0), ttfb_sec)
    except Exception:
        pass


_EGRESS_LANES = ("direct", "warp", "relay")
_egress_lane_stats: Dict[str, Dict[str, Any]] = {
    lane: {"chunks": 0, "bytes": 0, "avg_mibps": 0.0, "ttfb_sec": 0.0}
    for lane in _EGRESS_LANES
}
_last_recovery_probe_ts: Dict[Tuple[int, int], float] = {}
_RECOVERY_PROBE_MIN_INTERVAL_SEC = 30.0


def _get_client_egress_lane(client_index: int) -> str:
    lane = str(client_egress_lanes.get(int(client_index), "direct") or "direct").strip().lower()
    return lane if lane in _EGRESS_LANES else "direct"


def record_egress_lane_chunk(
    client_index: int,
    byte_count: int,
    mbps: float = 0.0,
    ttfb_sec: Optional[float] = None,
) -> None:
    """Record chunk transfer telemetry for the client's egress lane."""
    try:
        lane = _get_client_egress_lane(client_index)
        bucket = _egress_lane_stats[lane]
        bucket["chunks"] = int(bucket["chunks"]) + 1
        bucket["bytes"] = int(bucket["bytes"]) + max(0, int(byte_count or 0))
        if mbps and float(mbps) > 0:
            bucket["avg_mibps"] = _ema(float(bucket["avg_mibps"] or 0.0), float(mbps))
        if ttfb_sec is not None and float(ttfb_sec) > 0:
            bucket["ttfb_sec"] = _ema(float(bucket["ttfb_sec"] or 0.0), float(ttfb_sec))
    except Exception:
        pass


def get_egress_lane_summary(now: Optional[float] = None) -> Dict[str, Dict[str, Any]]:
    """Return per-egress-lane telemetry across direct, warp, and relay lanes."""
    now = time.time() if now is None else now
    client_counts = {lane: 0 for lane in _EGRESS_LANES}
    cooldown_counts = {lane: 0 for lane in _EGRESS_LANES}
    active_ids = set(multi_clients.keys()) if multi_clients else set(client_egress_lanes.keys())
    for idx in active_ids:
        lane = _get_client_egress_lane(idx)
        client_counts[lane] += 1
        cooled = _cooldown_until(client_cooldowns.get(int(idx))) > now or any(
            _cooldown_until(until) > now
            for (c_idx, _dc), until in client_dc_cooldowns.items()
            if c_idx == int(idx)
        )
        if cooled:
            cooldown_counts[lane] += 1

    return {
        lane: {
            "clients": client_counts[lane],
            "chunks": int(_egress_lane_stats[lane]["chunks"]),
            "bytes": int(_egress_lane_stats[lane]["bytes"]),
            "avg_mibps": round(float(_egress_lane_stats[lane]["avg_mibps"]), 3),
            "ttfb_sec": round(float(_egress_lane_stats[lane]["ttfb_sec"]), 3),
            "cooldowns": cooldown_counts[lane],
        }
        for lane in _EGRESS_LANES
    }


async def probe_cooled_client_if_expired(
    client_index: int,
    target_dc: int = 0,
    *,
    file_id: Optional[FileId] = None,
    chat_id: Optional[int] = None,
    message_id: Optional[int] = None,
) -> bool:
    """Throttled 32 KB soft recovery probe when a client's cooldown expires."""
    try:
        client_index = int(client_index)
        target_dc = int(target_dc or 0)
        now = time.time()

        global_until = _cooldown_until(client_cooldowns.get(client_index))
        dc_until = _cooldown_until(client_dc_cooldowns.get((client_index, target_dc))) if target_dc else 0.0
        if global_until > now or dc_until > now:
            return False
        if global_until <= 0.0 and dc_until <= 0.0:
            return False

        probe_key = (client_index, target_dc)
        last_probe = _last_recovery_probe_ts.get(probe_key, 0.0)
        if (now - last_probe) < _RECOVERY_PROBE_MIN_INTERVAL_SEC:
            return False

        streamer = ByteStreamer._instances.get(client_index)
        if streamer is None:
            client = multi_clients.get(client_index)
            if client is None:
                return False
            streamer = ByteStreamer(client, client_index)

        fid = file_id
        if fid is None and chat_id is not None and message_id is not None:
            fid = await streamer.get_file_properties(chat_id=int(chat_id), message_id=int(message_id))
        if fid is None:
            return False

        _last_recovery_probe_ts[probe_key] = now
        media_session = await streamer._get_media_session(fid)
        location = await streamer._get_location(fid)
        timeout = float(getattr(Telegram, "SMART_ROUTING_PROBE_TIMEOUT_SEC", 5.0) or 5.0)
        started = time.perf_counter()
        data = await asyncio.wait_for(
            streamer._fetch_file_bytes(
                media_session=media_session,
                location=location,
                offset=0,
                limit=32 * 1024,
            ),
            timeout=timeout,
        )
        elapsed = max(time.perf_counter() - started, 1e-6)
        if data:
            if 0.0 < global_until <= now:
                client_cooldowns.pop(client_index, None)
            if target_dc and 0.0 < dc_until <= now:
                client_dc_cooldowns.pop((client_index, target_dc), None)
            client_failures[client_index] = 0
            dc_for_metric = target_dc or int(getattr(fid, "dc_id", 0) or 0)
            if dc_for_metric > 0:
                key = (client_index, dc_for_metric)
                client_dc_last_seen[key] = time.time()
                if elapsed > 0:
                    client_dc_ttfb_sec[key] = _ema(float(client_dc_ttfb_sec.get(key, 0.0) or 0.0), elapsed)
            record_egress_lane_chunk(client_index, len(data), 0.0, elapsed)
            LOGGER.info(
                "Soft recovery probe succeeded: client=%s dc=%s bytes=%s ttfb=%.3fs",
                client_index,
                dc_for_metric,
                len(data),
                elapsed,
            )
            return True
        return False
    except Exception as exc:
        LOGGER.debug("Soft recovery probe failed client=%s dc=%s: %s", client_index, target_dc, exc)
        return False


def _cooldown_until(value) -> float:
    try:
        return float(value or 0.0)
    except Exception:
        return 0.0


def is_client_cooled_down(client_index: int, target_dc: int = 0, now: Optional[float] = None) -> bool:
    now = time.time() if now is None else now
    if _cooldown_until(client_cooldowns.get(int(client_index))) > now:
        return True
    if target_dc and _cooldown_until(client_dc_cooldowns.get((int(client_index), int(target_dc)))) > now:
        return True
    return False


#: Concurrent hedge races across the process. During a slow-DC storm every
#: chunk hedges, doubling Telegram load on the already-struggling route
#: (2026-10-18); beyond SMART_ROUTING_HEDGE_MAX_CONCURRENT, chunks wait out
#: the primary timeout instead of racing.
_hedge_inflight = 0


def _increment_hedge_inflight() -> None:
    global _hedge_inflight
    _hedge_inflight += 1


def _release_hedge_slot(_task: Any = None) -> None:
    global _hedge_inflight
    _hedge_inflight = max(0, _hedge_inflight - 1)


def get_client_cooldown_state(now: Optional[float] = None) -> dict:
    now = time.time() if now is None else now
    states = {}
    for idx in set(list(client_cooldowns.keys()) + [k[0] for k in client_dc_cooldowns.keys()]):
        global_until = _cooldown_until(client_cooldowns.get(idx))
        dc_states = {
            str(dc): max(0, round(_cooldown_until(until) - now, 1))
            for (client_idx, dc), until in client_dc_cooldowns.items()
            if client_idx == idx and _cooldown_until(until) > now
        }
        states[str(idx)] = {
            "global_sec": max(0, round(global_until - now, 1)),
            "dc": dc_states,
            "last_error": client_last_errors.get(idx),
        }
    return states


def record_route_failure(
    client_index: int,
    target_dc: int,
    reason: str,
    *,
    stream_id: Optional[str] = None,
    offset: Optional[int] = None,
    attempt: Optional[int] = None,
    client_disconnected: bool = False,
) -> None:
    client_index = int(client_index)
    target_dc = int(target_dc or 0)
    now_ts = time.time()
    try:
        decay_sec = max(0, int(getattr(Telegram, "SMART_ROUTING_FAILURE_DECAY_SEC", 1800)))
    except Exception:
        decay_sec = 1800
    try:
        prev_ts = float((client_last_errors.get(client_index) or {}).get("ts", 0) or 0)
    except Exception:
        prev_ts = 0.0
    if decay_sec > 0 and prev_ts > 0 and (now_ts - prev_ts) > decay_sec:
        # Stale incident: previous failure predates the decay window, so this
        # is a fresh incident, not a continuation of the old one.
        client_failures[client_index] = 1
    else:
        client_failures[client_index] = client_failures.get(client_index, 0) + 1
    client_last_errors[client_index] = {
        "reason": str(reason)[:240],
        "target_dc": target_dc,
        "stream_id": stream_id,
        "offset": offset,
        "attempt": attempt,
        "ts": time.time(),
    }

    threshold = max(1, int(getattr(Telegram, "SMART_ROUTING_COOLDOWN_FAILURES", 2) or 2))
    if client_failures.get(client_index, 0) >= threshold:
        # A failure arriving while this (client, DC) is ALREADY cooled is part
        # of the same incident: extend the cooldown quietly. Logging/alerting
        # every failure spammed ~2 warnings/sec during the 2026-10-18 storm
        # (failures reached 1533); one log+alert per incident is the signal.
        already_cooled = is_client_cooled_down(client_index, target_dc, now=now_ts)
        until = time.time() + max(30, int(getattr(Telegram, "SMART_ROUTING_COOLDOWN_SEC", 180) or 180))
        if client_disconnected or not target_dc:
            client_cooldowns[client_index] = until
        if target_dc:
            client_dc_cooldowns[(client_index, target_dc)] = until
        if already_cooled:
            # Keep the counter informative while the cooldown keeps extending.
            cap = max(threshold * 4, 8)
            if client_failures.get(client_index, 0) > cap:
                client_failures[client_index] = cap
        else:
            LOGGER.warning(
                "Client cooldown: client=%s target_dc=%s reason=%s failures=%s until=%s",
                client_index,
                target_dc,
                reason,
                client_failures.get(client_index),
                int(until),
            )
            try:
                from Backend.helper.owner_alerts import schedule_owner_alert

                schedule_owner_alert(
                    f"Telegram route cooldown: client={client_index} dc={target_dc} failures={client_failures.get(client_index)} reason={str(reason)[:120]}",
                    key=f"route-cooldown:{client_index}:{target_dc}:{reason}",
                    cooldown_sec=600,
                )
            except Exception:
                pass


def smart_client_score(client_index: int, target_dc: int):
    """Lower score wins. Uses exact DC, live failures, and per-file-DC speed."""
    target_dc = int(target_dc or 0)
    cooldown_penalty = 1 if is_client_cooled_down(client_index, target_dc) else 0
    same_dc_penalty = 0 if target_dc and client_dc_map.get(client_index) == target_dc else 1
    failure_load = work_loads.get(client_index, 0) + 3 * client_failures.get(client_index, 0)
    dc_speed = float(client_dc_avg_mbps.get((client_index, target_dc), 0.0) or 0.0)
    dc_ttfb = float(client_dc_ttfb_sec.get((client_index, target_dc), 0.0) or 0.0)
    global_speed = float(client_avg_mbps.get(client_index, 0.0) or 0.0)

    # Use a neutral prior (1.0s) for unprobed clients so healthy unprobed bots
    # are not starved behind slow tested clients (e.g. 2-4s TTFB).
    effective_ttfb = dc_ttfb if dc_ttfb > 0 else 1.0

    return (
        cooldown_penalty,
        same_dc_penalty,
        failure_load,
        effective_ttfb,
        -dc_speed,
        -global_speed,
        client_index,
    )


def maybe_send_stream_slo_alerts(entry: Dict[str, Any]) -> None:
    """Owner DM on stream SLO breaches (hedge-storm, buffering, slow TTFB).

    Pure visibility: the LOGGER warnings above already exist, but hedges that
    rescue chunks never trip buffering counters, so a jittering route (e.g.
    2026-09-20: 15 hedge rescues, zero buffering_events) would otherwise stay
    silent. Per-DC keys + STREAM_SLO_ALERT_COOLDOWN_SEC bound DM volume.
    """
    try:
        meta = entry.get("meta", {}) or {}
        dc_id = entry.get("dc_id")
        client_index = entry.get("client_index")
        title = entry.get("title") or meta.get("title") or "?"
        stream_id = entry.get("stream_id")
        cooldown_sec = max(60, int(getattr(Telegram, "STREAM_SLO_ALERT_COOLDOWN_SEC", 3600) or 3600))
        from Backend.helper.owner_alerts import schedule_owner_alert

        hedges = int(entry.get("hedge_rescues", 0) or 0)
        hedge_warn = max(0, int(getattr(Telegram, "STREAM_SLO_HEDGE_WARN_COUNT", 5) or 5))
        if hedge_warn > 0 and hedges >= hedge_warn:
            schedule_owner_alert(
                f"🟡 Hedge-storm: {hedges} rescues stream={stream_id} client={client_index} dc={dc_id} title={str(title)[:60]}",
                key=f"slo-hedge:dc{dc_id}",
                cooldown_sec=cooldown_sec,
            )

        buffering_rate = float(entry.get("buffering_rate", 0.0) or 0.0)
        buffering_warn_rate = float(getattr(Telegram, "STREAM_SLO_BUFFERING_WARN_RATE", 0.05) or 0.05)
        if buffering_warn_rate > 0 and buffering_rate >= buffering_warn_rate:
            schedule_owner_alert(
                f"🟡 Stream buffering: rate={buffering_rate:.3f} stream={stream_id} client={client_index} dc={dc_id} title={str(title)[:60]}",
                key=f"slo-buffering:dc{dc_id}",
                cooldown_sec=cooldown_sec,
            )

        ttfb = entry.get("ttfb_sec")
        ttfb_warn = float(getattr(Telegram, "STREAM_SLO_TTFB_WARN_SEC", 3.0) or 3.0)
        if isinstance(ttfb, (int, float)) and ttfb_warn > 0 and float(ttfb) > ttfb_warn:
            schedule_owner_alert(
                f"🟡 Slow stream open: TTFB={float(ttfb):.2f}s stream={stream_id} client={client_index} dc={dc_id} title={str(title)[:60]}",
                key=f"slo-ttfb:dc{dc_id}",
                cooldown_sec=cooldown_sec,
            )
    except Exception:
        pass


def get_adaptive_chunk_size(client_index: int) -> int:
    """Return the best chunk size (bytes) for this client based on recent speed.

    Speed tiers:
      < 5  MB/s  → 512 KB  (small chunks, faster first-byte on slow sessions)
      5-20 MB/s  →   1 MB  (default)
      20-60 MB/s →   2 MB  (fewer round-trips on fast sessions)
      > 60 MB/s  →   4 MB  (maximise throughput on very fast sessions)
    """
    speed = client_avg_mbps.get(client_index, 0.0)
    if speed >= 60:
        return 4 * 1024 * 1024
    if speed >= 20:
        return 2 * 1024 * 1024
    if speed >= 5:
        return 1 * 1024 * 1024
    # Unknown speed or < 5 MB/s → start conservative
    return 512 * 1024

class ByteStreamer:
    CHUNK_SIZE = 1024 * 1024  # 1 MB
    CLEAN_INTERVAL = 30 * 60  # 30 minutes
    _instances: Dict[int, "ByteStreamer"] = {}  # client_index → streamer (for fallback)

    def __init__(self, client: Client, client_index: int = -1):
        self.client = client
        self.client_index = client_index
        # Bounded FIFO (upstream 13db603): one entry per (chat, msg) touched;
        # unbounded growth between the 30-min clean sweeps showed up as RAM drift.
        self._file_id_cache = BoundedDict(2000)
        self._session_lock = asyncio.Lock()
        self._cdn_session_lock = asyncio.Lock()
        self._cdn_sessions: Dict[int, Session] = {}
        self._cdn_getfile_supported = True
        # Register this streamer so fallback logic can reuse it
        if client_index >= 0:
            ByteStreamer._instances[client_index] = self
        _ensure_stale_cleaner()
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self._clean_cache())
            loop.create_task(self._prewarm_sessions())
        except RuntimeError:
            pass

    async def get_or_create_media_session(self, dc: int) -> Session:
        dc = int(dc)
        media_session = self.client.media_sessions.get(dc)
        if media_session:
            return media_session

        async with self._session_lock:
            media_session = self.client.media_sessions.get(dc)
            if media_session:
                return media_session

            test_mode = await self.client.storage.test_mode()
            current_dc = await self.client.storage.dc_id()

            if hasattr(self.client, "get_dc_option"):
                ipv6 = bool(getattr(self.client, "ipv6", False))
                media_dc_opt = await asyncio.wait_for(
                    self.client.get_dc_option(dc, is_media=True, ipv6=ipv6, is_cdn=False),
                    timeout=15.0,
                )
                server_address = media_dc_opt.ip_address
                port = media_dc_opt.port
                if dc != current_dc:
                    prod_dc_opt = await asyncio.wait_for(
                        self.client.get_dc_option(dc, is_media=False, ipv6=ipv6, is_cdn=False),
                        timeout=15.0,
                    )
                    auth_key = await asyncio.wait_for(
                        Auth(
                            self.client,
                            dc,
                            prod_dc_opt.ip_address,
                            prod_dc_opt.port,
                            test_mode,
                        ).create(),
                        timeout=15.0,
                    )
                else:
                    auth_key = await self.client.storage.auth_key()
                session = Session(self.client, dc, server_address, port, auth_key, test_mode, is_media=True)
            else:
                if dc != current_dc:
                    auth_key = await Auth(self.client, dc, test_mode).create()
                else:
                    auth_key = await self.client.storage.auth_key()
                session = Session(self.client, dc, auth_key, test_mode, is_media=True)
            session.no_updates = True
            session.timeout = 30
            session.sleep_threshold = 60

            await asyncio.wait_for(session.start(), timeout=15.0)

            if dc != current_dc:
                for _ in range(3):
                    try:
                        exported = await asyncio.wait_for(
                            self.client.invoke(raw.functions.auth.ExportAuthorization(dc_id=dc)),
                            timeout=10.0,
                        )
                        await asyncio.wait_for(
                            session.send(raw.functions.auth.ImportAuthorization(id=exported.id, bytes=exported.bytes)),
                            timeout=10.0,
                        )
                        break
                    except AuthBytesInvalid:
                        LOGGER.warning("AuthBytesInvalid during media session import for client %s DC %s; retrying...", self.client_index, dc)
                        await asyncio.sleep(0.5)
                    except OSError as e:
                        LOGGER.warning("OSError during media session import for client %s DC %s: %s; retrying...", self.client_index, dc, e)
                        await asyncio.sleep(1)
                    except Exception as e:
                        LOGGER.warning("Error during media session import for client %s DC %s: %s", self.client_index, dc, e)
                        break

            self.client.media_sessions[dc] = session
            LOGGER.debug("Created media session for client %s DC %s", self.client_index, dc)
            return session

    async def _prewarm_sessions(self):
        if not bool(getattr(Telegram, "TELEGRAM_PREWARM_ENABLED", True)):
            return
        common_dcs = list(getattr(Telegram, "TELEGRAM_PREWARM_DCS", [1, 2, 4, 5]) or [1, 2, 4, 5])
        LOGGER.debug("Pre-warming media sessions for client %s on DCs %s...", self.client_index, common_dcs)

        for dc in common_dcs:
            try:
                await self.get_or_create_media_session(dc)
                LOGGER.debug("Pre-warmed media session for client %s DC %s", self.client_index, dc)
            except Exception as e:
                LOGGER.debug("Could not pre-warm client %s DC %s: %s", self.client_index, dc, e)

    async def get_file_properties(self, chat_id: int, message_id: int) -> FileId:
        c_id = int(chat_id)
        m_id = int(message_id)
        cache_key = (c_id, m_id)
        if cache_key not in self._file_id_cache:
            persisted = _load_persisted_file_ref(self.client_index, c_id, m_id)
            if persisted is not None:
                self._file_id_cache[cache_key] = persisted
                return persisted
            file_id = await get_file_ids(self.client, c_id, m_id)
            if not file_id:
                LOGGER.warning("Message %s not found", message_id)
                raise FIleNotFound
            self._file_id_cache[cache_key] = file_id
            _save_persisted_file_ref(self.client_index, c_id, m_id, file_id)
        return self._file_id_cache[cache_key]

    async def _send_upload_get_file(
        self,
        media_session: Session,
        location: Union[
            raw.types.InputPhotoFileLocation,
            raw.types.InputDocumentFileLocation,
            raw.types.InputPeerPhotoFileLocation,
        ],
        offset: int,
        limit: int,
        cdn_supported: Optional[bool] = None,
    ) -> Any:
        client_sem = get_client_semaphore(self.client_index)
        global_sem = get_global_chunk_semaphore()

        async with client_sem:
            async with global_sem:
                # cdn_supported=None → follow config + per-file blacklist; True/False
                # forces the flag (used by the master-DC fallback in _fetch_file_bytes).
                if bool(getattr(Telegram, "TELEGRAM_CDN_ENABLED", True)) and self._cdn_getfile_supported:
                    if cdn_supported is None:
                        cdn_supported = not self._cdn_file_disabled(location)
                    try:
                        request = raw.functions.upload.GetFile(
                            location=location,
                            offset=offset,
                            limit=limit,
                            cdn_supported=cdn_supported,
                        )
                    except TypeError:
                        self._cdn_getfile_supported = False
                        LOGGER.warning("Telegram CDN disabled for this streamer: PyroFork GetFile has no cdn_supported flag")
                    else:
                        return await media_session.send(request)

                return await media_session.send(
                    raw.functions.upload.GetFile(location=location, offset=offset, limit=limit)
                )

    async def _fetch_file_bytes(
        self,
        media_session: Session,
        location: Union[
            raw.types.InputPhotoFileLocation,
            raw.types.InputDocumentFileLocation,
            raw.types.InputPeerPhotoFileLocation,
        ],
        offset: int,
        limit: int,
        route_event: Optional[Callable[[dict], None]] = None,
        stream_stats: Optional[dict] = None,
        chat_id: Optional[int] = None,
        message_id: Optional[int] = None,
    ) -> Optional[bytes]:
        if chat_id is not None and message_id is not None:
            coal_key = (int(chat_id), int(message_id), int(offset))
            existing_fut = _in_flight_chunks.get(coal_key)
            if existing_fut is not None and not existing_fut.done():
                existing_limit = int(getattr(existing_fut, "_chunk_limit", limit) or limit)
                if existing_limit >= limit:
                    try:
                        res = await asyncio.shield(existing_fut)
                        return res[:limit] if res is not None and len(res) > limit else res
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        pass

            loop = asyncio.get_running_loop()
            fut = loop.create_future()
            setattr(fut, "_chunk_limit", int(limit))
            fut.add_done_callback(lambda f: f.exception() if f.done() and not f.cancelled() else None)
            _in_flight_chunks[coal_key] = fut
            try:
                data = await self._fetch_file_bytes_uncached(
                    media_session=media_session,
                    location=location,
                    offset=offset,
                    limit=limit,
                    route_event=route_event,
                    stream_stats=stream_stats,
                )
                if not fut.done():
                    fut.set_result(data)
                return data
            except BaseException as exc:
                if not fut.done():
                    fut.set_exception(exc)
                raise
            finally:
                if _in_flight_chunks.get(coal_key) is fut:
                    _in_flight_chunks.pop(coal_key, None)

        return await self._fetch_file_bytes_uncached(
            media_session=media_session,
            location=location,
            offset=offset,
            limit=limit,
            route_event=route_event,
            stream_stats=stream_stats,
        )

    async def _fetch_file_bytes_uncached(
        self,
        media_session: Session,
        location: Union[
            raw.types.InputPhotoFileLocation,
            raw.types.InputDocumentFileLocation,
            raw.types.InputPeerPhotoFileLocation,
        ],
        offset: int,
        limit: int,
        route_event: Optional[Callable[[dict], None]] = None,
        stream_stats: Optional[dict] = None,
    ) -> Optional[bytes]:
        response = await self._send_upload_get_file(media_session, location, offset, limit)
        if isinstance(response, raw.types.upload.FileCdnRedirect):
            try:
                return await self._fetch_cdn_redirect(
                    origin_session=media_session,
                    redirect=response,
                    offset=offset,
                    limit=limit,
                    route_event=route_event,
                    stream_stats=stream_stats,
                )
            except (TelegramCdnFetchError, RPCError) as exc:
                # A broken CDN path must never kill a stream. Remember the
                # failure, blacklist the file after a few misses, and serve this
                # chunk straight from the master DC.
                self._record_file_cdn_failure(location)
                LOGGER.warning(
                    "CDN fetch failed (dc=%s offset=%s): %s — falling back to master DC",
                    int(getattr(response, "dc_id", 0) or 0),
                    offset,
                    exc,
                )
                self._record_cdn_stat(stream_stats, "cdn_fallbacks", 1)
                fallback = await self._send_upload_get_file(
                    media_session,
                    location,
                    offset,
                    limit,
                    cdn_supported=False,
                )
                return getattr(fallback, "bytes", None) if fallback else None
        return getattr(response, "bytes", None) if response else None

    def _cdn_file_disabled(self, location: Any) -> bool:
        key = _cdn_location_key(location)
        if key is None:
            return False
        disabled_until = _cdn_file_disabled_until.get(key, 0.0)
        if disabled_until <= time.time():
            if key in _cdn_file_disabled_until:
                del _cdn_file_disabled_until[key]
                _cdn_file_failures.pop(key, None)
            return False
        return True

    def _record_file_cdn_failure(self, location: Any) -> None:
        key = _cdn_location_key(location)
        if key is None or not bool(getattr(Telegram, "TELEGRAM_CDN_ENABLED", True)):
            return
        max_failures = max(1, int(getattr(Telegram, "TELEGRAM_CDN_MAX_FILE_FAILURES", 2) or 2))
        ttl_sec = max(10, int(getattr(Telegram, "TELEGRAM_CDN_FILE_DISABLE_TTL_SEC", 300) or 300))

        _cdn_file_failures[key] = int(_cdn_file_failures.get(key, 0) or 0) + 1
        if int(_cdn_file_failures.get(key, 0)) >= max_failures:
            _cdn_file_disabled_until[key] = time.time() + ttl_sec
            LOGGER.warning(
                "File %s hit %s CDN failures — CDN disabled for %ss",
                key,
                max_failures,
                ttl_sec,
            )
            _cdn_file_failures.pop(key, None)

        # Keep the blacklist bounded: drop expired entries, then the oldest.
        if len(_cdn_file_disabled_until) > _MAX_CDN_BLACKLIST_ENTRIES:
            now = time.time()
            for k in [k for k, t in _cdn_file_disabled_until.items() if t <= now]:
                del _cdn_file_disabled_until[k]
                _cdn_file_failures.pop(k, None)
        if len(_cdn_file_disabled_until) > _MAX_CDN_BLACKLIST_ENTRIES:
            try:
                oldest = next(iter(_cdn_file_disabled_until))
                del _cdn_file_disabled_until[oldest]
            except (StopIteration, KeyError):
                pass

    async def _get_cdn_session(self, dc_id: int) -> Session:
        dc_id = int(dc_id)
        cdn_session = self._cdn_sessions.get(dc_id)
        if cdn_session:
            return cdn_session

        async with self._cdn_session_lock:
            cdn_session = self._cdn_sessions.get(dc_id)
            if cdn_session:
                return cdn_session

            test_mode = await self.client.storage.test_mode()
            if hasattr(self.client, "get_dc_option"):
                ipv6 = bool(getattr(self.client, "ipv6", False))
                cdn_dc_opt = await asyncio.wait_for(
                    self.client.get_dc_option(dc_id, is_media=True, ipv6=ipv6, is_cdn=True),
                    timeout=15.0,
                )
                prod_dc_opt = await asyncio.wait_for(
                    self.client.get_dc_option(dc_id, is_media=False, ipv6=ipv6, is_cdn=False),
                    timeout=15.0,
                )
                auth_key = await asyncio.wait_for(
                    Auth(self.client, dc_id, prod_dc_opt.ip_address, prod_dc_opt.port, test_mode).create(),
                    timeout=15.0,
                )
                cdn_session = Session(
                    self.client, dc_id, cdn_dc_opt.ip_address, cdn_dc_opt.port, auth_key, test_mode, is_media=True, is_cdn=True
                )
            else:
                auth_key = await Auth(self.client, dc_id, test_mode).create()
                cdn_session = Session(self.client, dc_id, auth_key, test_mode, is_media=True, is_cdn=True)
            cdn_session.no_updates = True
            cdn_session.timeout = 30
            cdn_session.sleep_threshold = 60
            await cdn_session.start()
            self._cdn_sessions[dc_id] = cdn_session
            LOGGER.debug("Created Telegram CDN session for DC %s", dc_id)
            return cdn_session

    async def _fetch_cdn_redirect(
        self,
        origin_session: Session,
        redirect: raw.types.upload.FileCdnRedirect,
        offset: int,
        limit: int,
        route_event: Optional[Callable[[dict], None]] = None,
        stream_stats: Optional[dict] = None,
    ) -> bytes:
        cdn_dc = int(getattr(redirect, "dc_id", 0) or 0)
        self._record_cdn_stat(stream_stats, "cdn_redirects", 1)
        self._record_cdn_stat(stream_stats, "cdn_dc", cdn_dc, replace=True)
        self._emit_cdn_event(
            route_event,
            {
                "event": "cdn_redirect",
                "offset": offset,
                "limit": limit,
                "cdn_dc": cdn_dc,
            },
        )

        cdn_session = await self._get_cdn_session(cdn_dc)
        max_reuploads = max(0, int(getattr(Telegram, "TELEGRAM_CDN_MAX_REUPLOAD_ATTEMPTS", 2) or 2))
        reuploads = 0
        session_recreated = False

        while True:
            try:
                response = await cdn_session.send(
                    raw.functions.upload.GetCdnFile(
                        file_token=redirect.file_token,
                        offset=offset,
                        limit=limit,
                    )
                )
            except RPCError as exc:
                # -404 means the CDN auth key was deleted — generate a fresh one
                # and retry once with a recreated CDN session (per CDN spec).
                code = int(getattr(exc, "CODE", 0) or 0)
                err_id = str(getattr(exc, "ID", "") or "")
                if code == -404 or "AUTH_KEY" in err_id.upper():
                    if session_recreated:
                        raise
                    session_recreated = True
                    self._cdn_sessions.pop(cdn_dc, None)
                    try:
                        await cdn_session.stop()
                    except Exception:
                        pass
                    cdn_session = await self._get_cdn_session(cdn_dc)
                    LOGGER.warning("CDN auth key deleted for DC %s — recreated session", cdn_dc)
                    continue
                raise

            if isinstance(response, raw.types.upload.CdnFileReuploadNeeded):
                self._emit_cdn_event(
                    route_event,
                    {
                        "event": "cdn_reupload_needed",
                        "offset": offset,
                        "limit": limit,
                        "cdn_dc": cdn_dc,
                        "attempt": reuploads + 1,
                    },
                )
                if reuploads >= max_reuploads:
                    self._record_cdn_stat(stream_stats, "cdn_errors", 1)
                    raise TelegramCdnFetchError(f"cdn_reupload_exhausted dc={cdn_dc} offset={offset}")
                await origin_session.send(
                    raw.functions.upload.ReuploadCdnFile(
                        file_token=redirect.file_token,
                        request_token=response.request_token,
                    )
                )
                reuploads += 1
                continue

            encrypted = getattr(response, "bytes", None) if response else None
            if encrypted is None:
                self._record_cdn_stat(stream_stats, "cdn_errors", 1)
                raise TelegramCdnFetchError(f"empty_cdn_response dc={cdn_dc} offset={offset}")

            decrypted = self._decrypt_cdn_bytes(
                encrypted=encrypted,
                key=redirect.encryption_key,
                iv=redirect.encryption_iv,
                offset=offset,
            )
            if bool(getattr(Telegram, "TELEGRAM_CDN_VERIFY_HASHES", True)):
                await self._verify_cdn_hashes(
                    origin_session=origin_session,
                    redirect=redirect,
                    offset=offset,
                    data=decrypted,
                    route_event=route_event,
                    stream_stats=stream_stats,
                )

            self._record_cdn_stat(stream_stats, "cdn_chunks", 1)
            self._record_cdn_stat(stream_stats, "cdn_bytes", len(decrypted))
            self._emit_cdn_event(
                route_event,
                {
                    "event": "cdn_fetch",
                    "offset": offset,
                    "limit": limit,
                    "bytes": len(decrypted),
                    "cdn_dc": cdn_dc,
                },
            )
            if bool(getattr(Telegram, "TELEGRAM_CDN_DEBUG_LOGS", False)):
                LOGGER.debug("Telegram CDN fetch dc=%s offset=%s limit=%s bytes=%s", cdn_dc, offset, limit, len(decrypted))
            return decrypted

    @staticmethod
    def _decrypt_cdn_bytes(encrypted: bytes, key: bytes, iv: bytes, offset: int) -> bytes:
        iv_bytes = bytes(iv)
        if len(iv_bytes) < 4:
            raise TelegramCdnFetchError("invalid_cdn_iv")
        ctr_iv = bytearray(iv_bytes[:-4] + (max(0, int(offset)) // 16).to_bytes(4, "big"))
        return aes.ctr256_decrypt(encrypted, key, ctr_iv)

    async def _verify_cdn_hashes(
        self,
        origin_session: Session,
        redirect: raw.types.upload.FileCdnRedirect,
        offset: int,
        data: bytes,
        route_event: Optional[Callable[[dict], None]] = None,
        stream_stats: Optional[dict] = None,
    ) -> None:
        hashes = list(getattr(redirect, "file_hashes", None) or [])
        if not self._has_applicable_cdn_hash(hashes, offset, len(data)):
            hashes = await origin_session.send(
                raw.functions.upload.GetCdnFileHashes(
                    file_token=redirect.file_token,
                    offset=offset,
                )
            )

        for file_hash in list(hashes or []):
            hash_offset = int(getattr(file_hash, "offset", -1))
            hash_limit = int(getattr(file_hash, "limit", 0) or 0)
            if hash_limit <= 0:
                continue
            start = hash_offset - offset
            end = start + hash_limit
            if start < 0 or end > len(data):
                continue
            if sha256(data[start:end]).digest() != getattr(file_hash, "hash", b""):
                self._record_cdn_stat(stream_stats, "cdn_errors", 1)
                self._emit_cdn_event(
                    route_event,
                    {
                        "event": "cdn_hash_failed",
                        "offset": offset,
                        "hash_offset": hash_offset,
                        "hash_limit": hash_limit,
                        "cdn_dc": int(getattr(redirect, "dc_id", 0) or 0),
                    },
                )
                raise TelegramCdnFetchError(f"cdn_hash_mismatch offset={offset} hash_offset={hash_offset}")

    @staticmethod
    def _has_applicable_cdn_hash(hashes: list, offset: int, data_len: int) -> bool:
        for file_hash in hashes:
            hash_offset = int(getattr(file_hash, "offset", -1))
            hash_limit = int(getattr(file_hash, "limit", 0) or 0)
            start = hash_offset - offset
            if hash_limit > 0 and start >= 0 and start + hash_limit <= data_len:
                return True
        return False

    @staticmethod
    def _record_cdn_stat(stream_stats: Optional[dict], key: str, value: int, replace: bool = False) -> None:
        if stream_stats is None:
            return
        try:
            if replace:
                stream_stats[key] = value
            else:
                stream_stats[key] = int(stream_stats.get(key, 0) or 0) + int(value or 0)
        except Exception:
            pass

    @staticmethod
    def _emit_cdn_event(route_event: Optional[Callable[[dict], None]], event: dict) -> None:
        if not route_event:
            return
        try:
            route_event(event)
        except Exception:
            pass

    async def prefetch_stream(
        self,
        file_id: FileId,
        client_index: int,
        offset: int,
        first_part_cut: int,
        last_part_cut: int,
        part_count: int,
        chunk_size: int,
        prefetch: int = 3,
        stream_id: Optional[str] = None,
        meta: Optional[dict] = None,
        parallelism: int = 2,
        request: Optional[Request] = None,
        chat_id: Optional[int] = None,
        message_id: Optional[int] = None,
        extra_clients: Optional[List] = None,
        configured_prefetch: Optional[int] = None,
        configured_parallelism: Optional[int] = None,
    ):
        if not stream_id:
            stream_id = secrets.token_hex(8)

        now = time.time()
        registry_entry = {
            "stream_id": stream_id,
            "msg_id": getattr(file_id, "local_id", None) or None,
            "chat_id": getattr(file_id, "chat_id", None),
            "dc_id": file_id.dc_id,
            "client_index": client_index,
            "start_ts": now,
            "last_ts": now,
            "ttfb_sec": None,
            "total_bytes": 0,
            "avg_mbps": 0.0,
            "instant_mbps": 0.0,
            "peak_mbps": 0.0,
            "recent_measurements": deque(maxlen=3),
            "status": "active",
            "load_held": True,
            "part_count": part_count,
            "prefetch": prefetch,
            "effective_prefetch": int(prefetch),
            "effective_parallelism": max(1, int(parallelism)),
            "runway_reason": "hold",
            "file_size": int(getattr(file_id, "file_size", 0) or 0),
            "file_offset": int(offset or 0),
            "meta": meta or {},
            "chunk_timeouts": 0,
            "chunk_errors": 0,
            "fallback_chunks": 0,
            "hedge_rescues": 0,
            "zero_pad_chunks": 0,
            "cdn_redirects": 0,
            "cdn_chunks": 0,
            "cdn_bytes": 0,
            "cdn_errors": 0,
            "cdn_fallbacks": 0,
            "cdn_dc": None,
            "error_reason": None,
            "route_attempts": [],
        }

        ACTIVE_STREAMS[stream_id] = registry_entry
        work_loads[client_index] = work_loads.get(client_index, 0) + 1

        # Queue is sized to the parallelism ceiling so runway-mode can boost the
        # prefetch distance at runtime; the producer enforces the *effective*
        # prefetch limit (registry_entry["effective_prefetch"]) itself.
        cfg_prefetch = int(
            configured_prefetch
            if configured_prefetch is not None
            else getattr(Telegram, "PRE_FETCH", prefetch) or prefetch
        )
        cfg_parallelism = int(
            configured_parallelism
            if configured_parallelism is not None
            else getattr(Telegram, "PARALLEL", parallelism) or parallelism
        )
        queue_maxsize = max(1, max(int(cfg_prefetch or prefetch), int(cfg_parallelism or parallelism)))
        q: asyncio.Queue = asyncio.Queue(maxsize=queue_maxsize)
        stop_event = asyncio.Event()

        try:
            media_session = await self._get_media_session(file_id)
            location = await self._get_location(file_id)
        except Exception:
            # Setup failed after the work-load was taken: release the stream's
            # accounting immediately instead of waiting for the stale reaper.
            if ACTIVE_STREAMS.get(stream_id) is registry_entry:
                registry_entry["status"] = "error"
                registry_entry["error_reason"] = "session_setup_failed"
                registry_entry.pop("load_held", None)
                ACTIVE_STREAMS.pop(stream_id, None)
                RECENT_STREAMS.appendleft(registry_entry)
            work_loads[client_index] = max(0, work_loads.get(client_index, 0) - 1)
            raise
        target_dc = int(getattr(file_id, "dc_id", 0) or 0)

        # Non-blocking soft recovery probes for any clients whose cooldown has expired.
        for cand_idx in list(multi_clients.keys()):
            if not is_client_cooled_down(cand_idx, target_dc):
                had_expired = (
                    0.0 < _cooldown_until(client_cooldowns.get(cand_idx)) <= now
                    or (target_dc and 0.0 < _cooldown_until(client_dc_cooldowns.get((cand_idx, target_dc))) <= now)
                )
                if had_expired:
                    asyncio.create_task(
                        probe_cooled_client_if_expired(
                            cand_idx,
                            target_dc,
                            file_id=file_id,
                            chat_id=chat_id,
                            message_id=message_id,
                        )
                    )

        session_pool = [(client_index, media_session, [location], self)]
        if extra_clients:
            async def _setup_extra(ec_idx, ec_streamer, ec_file_id):
                ec_session = await ec_streamer._get_media_session(ec_file_id)
                ec_location = await ec_streamer._get_location(ec_file_id)
                return ec_idx, ec_session, [ec_location], ec_streamer

            setup_results = await asyncio.gather(
                *[
                    _setup_extra(ec_idx, ec_streamer, ec_file_id)
                    for ec_idx, ec_streamer, ec_file_id in extra_clients
                ],
                return_exceptions=True,
            )
            for (ec_idx, _ec_streamer, _ec_file_id), res in zip(extra_clients, setup_results):
                if isinstance(res, Exception):
                    LOGGER.warning("Stream %s: extra client %s session setup failed: %s", stream_id, ec_idx, res)
                else:
                    session_pool.append(res)
                    LOGGER.debug("Stream %s pool: added extra client %s", stream_id, ec_idx)

        async def _attach_ranked_extra_client() -> bool:
            """Lazily attach one healthy, non-pooled extra client to session_pool."""
            existing_ids = {int(e[0]) for e in session_pool}
            candidates = []
            for cand_idx, cand_client in list(multi_clients.items()):
                c_idx = int(cand_idx)
                if c_idx in existing_ids:
                    continue
                if not _is_client_healthy(cand_client):
                    continue
                candidates.append(c_idx)
            if not candidates:
                return False
            candidates.sort(key=lambda idx: smart_client_score(idx, target_dc))
            ec_idx = candidates[0]
            ec_client = multi_clients.get(ec_idx)
            ec_streamer = ByteStreamer._instances.get(ec_idx)
            if ec_streamer is None and ec_client is not None:
                ec_streamer = ByteStreamer(ec_client, ec_idx)
            if ec_streamer is None:
                return False
            try:
                ec_file_id = file_id
                if chat_id is not None and message_id is not None:
                    ec_file_id = await ec_streamer.get_file_properties(
                        chat_id=int(chat_id),
                        message_id=int(message_id),
                    )
                ec_session = await ec_streamer._get_media_session(ec_file_id)
                ec_location = await ec_streamer._get_location(ec_file_id)
                if all(int(e[0]) != ec_idx for e in session_pool):
                    session_pool.append((ec_idx, ec_session, [ec_location], ec_streamer))
                    LOGGER.debug("Stream %s ramp: lazily attached extra client %s", stream_id, ec_idx)
                    return True
            except Exception as exc:
                LOGGER.debug("Stream %s ramp: extra client %s attach failed: %s", stream_id, ec_idx, exc)
            return False

        async def refresh_slot_location(slot_idx: int) -> bool:
            """Re-fetch the FileId for a pool member (handles FILE_REFERENCE_EXPIRED)."""
            if chat_id is None or message_id is None:
                return False
            try:
                ec_idx, ec_session, ec_loc_box, ec_streamer = session_pool[slot_idx]
                ec_streamer._file_id_cache.pop((int(chat_id), int(message_id)), None)
                _invalidate_persisted_file_ref(ec_idx, int(chat_id), int(message_id))
                fresh_id = await ec_streamer.get_file_properties(chat_id=int(chat_id), message_id=int(message_id))
                ec_loc_box[0] = await ec_streamer._get_location(fresh_id)
                LOGGER.debug("Stream %s: refreshed location for client %s", stream_id, ec_idx)
                return True
            except Exception as exc:
                LOGGER.warning("Stream %s: location refresh failed client=%s: %s", stream_id, ec_idx, exc)
                return False

        def remember_route_attempt(event: dict) -> None:
            try:
                attempts = registry_entry.setdefault("route_attempts", [])
                event["ts"] = round(time.time(), 3)
                attempts.append(event)
                if len(attempts) > 30:
                    del attempts[:-30]
            except Exception:
                pass

        async def fetch_chunk_with_retries(seq_idx: int, off: int) -> Tuple[int, Optional[bytes], Optional[str]]:
            if chat_id is None or message_id is None:
                return await _fetch_chunk_with_retries_inner(seq_idx, off)

            coal_key = (int(chat_id), int(message_id), int(off))
            existing_fut = _in_flight_chunks.get(coal_key)
            if existing_fut is not None and not existing_fut.done():
                existing_limit = int(getattr(existing_fut, "_chunk_limit", chunk_size) or chunk_size)
                if existing_limit >= chunk_size:
                    try:
                        res = await asyncio.shield(existing_fut)
                        if res is not None:
                            return seq_idx, (res[:chunk_size] if len(res) > chunk_size else res), None
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        pass

            loop = asyncio.get_running_loop()
            fut = loop.create_future()
            setattr(fut, "_chunk_limit", int(chunk_size))
            fut.add_done_callback(lambda f: f.exception() if f.done() and not f.cancelled() else None)
            _in_flight_chunks[coal_key] = fut
            try:
                out_seq, chunk_bytes, reason = await _fetch_chunk_with_retries_inner(seq_idx, off)
                if not fut.done():
                    fut.set_result(chunk_bytes)
                return out_seq, chunk_bytes, reason
            except BaseException as exc:
                if not fut.done():
                    fut.set_exception(exc)
                raise
            finally:
                if _in_flight_chunks.get(coal_key) is fut:
                    _in_flight_chunks.pop(coal_key, None)

        async def _fetch_chunk_with_retries_inner(seq_idx: int, off: int) -> Tuple[int, Optional[bytes], Optional[str]]:
            """Fetch one chunk with timeout, exponential back-off, and bot fallback.

            Retry schedule (max 3 tries):
              tries 0    → same bot / same session, 15 s timeout each
              tries 1-2  → try a healthier fallback bot (if available),
                           still with 15 s timeout
            On every TimeoutError the primary client's failure counter is incremented
            so select_best_client will avoid it for future requests.
            """
            tries = 0
            while tries < 3 and not stop_event.is_set():
                # --- choose which media session to use this attempt ---
                slot = seq_idx % len(session_pool)
                slot_entry = session_pool[slot]
                use_client_idx, use_session, use_loc_box, _slot_streamer = slot_entry
                use_location = use_loc_box[0]
                if tries == 0 and len(session_pool) > 1 and is_client_cooled_down(use_client_idx, target_dc):
                    # The slot's client is in a cooldown for this DC. Dispatching
                    # to it anyway burns a full timeout and re-extends the
                    # cooldown on every chunk — the self-sustaining storm from
                    # 2026-10-18 — so substitute the best non-cooled pool
                    # member for this chunk. (If every member is cooled the
                    # route is DC-wide sick and we fall through to the slot.)
                    substitute = None
                    for cand_entry in session_pool:
                        if cand_entry[0] == use_client_idx or is_client_cooled_down(cand_entry[0], target_dc):
                            continue
                        if substitute is None or smart_client_score(cand_entry[0], target_dc) < smart_client_score(substitute[0], target_dc):
                            substitute = cand_entry
                    if substitute is not None:
                        use_client_idx, use_session, use_loc_box, _slot_streamer = substitute
                        use_location = use_loc_box[0]
                        remember_route_attempt({
                            "event": "cooled_slot_substituted",
                            "seq": seq_idx,
                            "offset": off,
                            "slot_client": slot_entry[0],
                            "client": use_client_idx,
                            "target_dc": target_dc,
                        })
                if tries >= 1 and len(multi_clients) > 1:
                    # Pick the best other helper for this file's Telegram DC.
                    fallback_pool = [
                        i for i in multi_clients
                        if i != client_index and not is_client_cooled_down(i, target_dc)
                    ]
                    fallback_idx = min(
                        fallback_pool,
                        key=lambda idx: smart_client_score(idx, target_dc),
                        default=None,
                    )
                    if fallback_idx is not None:
                        fb_streamer = ByteStreamer._instances.get(fallback_idx)
                        if fb_streamer is None:
                            fb_streamer = ByteStreamer(multi_clients[fallback_idx], fallback_idx)
                        try:
                            fallback_file_id = file_id
                            if chat_id is not None and message_id is not None:
                                fallback_file_id = await fb_streamer.get_file_properties(
                                    chat_id=int(chat_id),
                                    message_id=int(message_id),
                                )
                            use_session = await fb_streamer._get_media_session(fallback_file_id)
                            use_location = await fb_streamer._get_location(fallback_file_id)
                            use_client_idx = fallback_idx
                            LOGGER.debug(
                                "Chunk fallback: seq=%s try=%s primary=%s → fallback=%s",
                                seq_idx, tries, client_index, fallback_idx,
                            )
                            registry_entry["fallback_chunks"] = registry_entry.get("fallback_chunks", 0) + 1
                            remember_route_attempt({
                                "event": "fallback_selected",
                                "seq": seq_idx,
                                "offset": off,
                                "attempt": tries + 1,
                                "primary_client": client_index,
                                "client": fallback_idx,
                                "target_dc": target_dc,
                            })
                        except Exception:
                            use_session = media_session  # revert if fallback session fails
                            use_location = location
                            use_client_idx = client_index

                # --- attempt the fetch with a hard timeout and anti-stall hedge racing ---
                is_flood = False  # reset per attempt: TimeoutError branch never sets it
                is_no_workers = False  # reset per attempt: TimeoutError branch never sets it
                try:
                    base_timeout = float(getattr(Telegram, "SMART_ROUTING_CHUNK_TIMEOUT_SEC", 15.0) or 15.0)
                    first_timeout = float(getattr(Telegram, "SMART_ROUTING_FIRST_CHUNK_TIMEOUT_SEC", 4.0) or 4.0)
                    timeout = base_timeout
                    if seq_idx == 0 and tries == 0 and len(multi_clients) > 1:
                        timeout = max(1.5, min(first_timeout, base_timeout))

                    fetch_started = time.perf_counter()
                    remember_route_attempt({
                        "event": "chunk_attempt",
                        "seq": seq_idx,
                        "offset": off,
                        "attempt": tries + 1,
                        "client": use_client_idx,
                        "target_dc": target_dc,
                    })

                    hedge_rescued_client_idx = None
                    all_hedge_candidates = set(int(i) for i in multi_clients.keys()) | {int(e[0]) for e in session_pool}
                    hedge_enabled = (
                        bool(getattr(Telegram, "SMART_ROUTING_HEDGE_ENABLED", True))
                        and len(all_hedge_candidates) > 1
                        and tries == 0
                    )
                    if hedge_enabled:
                        try:
                            hedge_max = int(getattr(Telegram, "SMART_ROUTING_HEDGE_MAX_CONCURRENT", 6) or 6)
                        except Exception:
                            hedge_max = 6
                        if hedge_max > 0 and _hedge_inflight >= hedge_max:
                            hedge_enabled = False
                    cfg_hedge_delay = float(getattr(Telegram, "SMART_ROUTING_HEDGE_DELAY_SEC", 0.8) or 0.8)
                    clean_ewma_ttfb = float(client_dc_ttfb_sec.get((use_client_idx, target_dc), 0.0) or 0.0)
                    if clean_ewma_ttfb > 0:
                        hedge_delay = min(4.0, max(0.8, 2.5 * clean_ewma_ttfb))
                    else:
                        hedge_delay = cfg_hedge_delay

                    primary_task = asyncio.create_task(
                        _slot_streamer._fetch_file_bytes(
                            media_session=use_session,
                            location=use_location,
                            offset=off,
                            limit=chunk_size,
                            route_event=remember_route_attempt,
                            stream_stats=registry_entry,
                        )
                    )

                    chunk_bytes = None
                    actual_client_idx = use_client_idx

                    if hedge_enabled and timeout > hedge_delay:
                        try:
                            chunk_bytes = await asyncio.wait_for(
                                asyncio.shield(primary_task),
                                timeout=hedge_delay,
                            )
                        except asyncio.TimeoutError:
                            # Dynamically pick best backup client across multi_clients/session_pool:
                            # prefer healthy, non-cooled, different egress lane, lowest work_loads, best score.
                            primary_lane = _get_client_egress_lane(use_client_idx)
                            pool_by_idx = {int(e[0]): e for e in session_pool}
                            ranked_backups = []
                            for cand_idx in all_hedge_candidates:
                                if cand_idx == int(use_client_idx):
                                    continue
                                cand_entry = pool_by_idx.get(cand_idx)
                                cand_client = multi_clients.get(cand_idx) or (
                                    cand_entry[3].client if cand_entry is not None else None
                                )
                                if cand_client is not None and not _is_client_healthy(cand_client):
                                    continue
                                is_cooled = is_client_cooled_down(cand_idx, target_dc)
                                same_lane = _get_client_egress_lane(cand_idx) == primary_lane
                                ranked_backups.append((
                                    1 if is_cooled else 0,
                                    1 if same_lane else 0,
                                    work_loads.get(cand_idx, 0),
                                    smart_client_score(cand_idx, target_dc),
                                    cand_idx,
                                ))
                            ranked_backups.sort()

                            hedge_choice = None
                            for _c_pen, _l_pen, _wl, _score, cand_idx in ranked_backups:
                                cand_entry = pool_by_idx.get(cand_idx)
                                if cand_entry is not None:
                                    hedge_choice = (cand_entry[0], cand_entry[1], cand_entry[2][0], cand_entry[3])
                                    break
                                cand_client = multi_clients.get(cand_idx)
                                if cand_client is None:
                                    continue
                                h_streamer = ByteStreamer._instances.get(cand_idx) or ByteStreamer(cand_client, cand_idx)
                                try:
                                    h_fid = file_id
                                    if chat_id is not None and message_id is not None:
                                        h_fid = await h_streamer.get_file_properties(
                                            chat_id=int(chat_id),
                                            message_id=int(message_id),
                                        )
                                    h_session = await h_streamer._get_media_session(h_fid)
                                    h_location = await h_streamer._get_location(h_fid)
                                    hedge_choice = (cand_idx, h_session, h_location, h_streamer)
                                    break
                                except Exception:
                                    continue

                            if hedge_choice is None:
                                chunk_bytes = await asyncio.wait_for(
                                    primary_task,
                                    timeout=max(0.5, timeout - hedge_delay),
                                )
                            else:
                                hedge_client_idx, hedge_session, hedge_location, hedge_streamer = hedge_choice
                                remember_route_attempt({
                                    "event": "hedge_race_started",
                                    "seq": seq_idx,
                                    "offset": off,
                                    "primary_client": use_client_idx,
                                    "hedge_client": hedge_client_idx,
                                    "delay_sec": hedge_delay,
                                    "target_dc": target_dc,
                                })

                                hedge_task = asyncio.create_task(
                                    hedge_streamer._fetch_file_bytes(
                                        media_session=hedge_session,
                                        location=hedge_location,
                                        offset=off,
                                        limit=chunk_size,
                                        route_event=remember_route_attempt,
                                        stream_stats=registry_entry,
                                    )
                                )
                                _increment_hedge_inflight()
                                hedge_task.add_done_callback(_release_hedge_slot)

                                remaining_timeout = max(0.5, timeout - hedge_delay)
                                deadline = time.monotonic() + remaining_timeout
                                pending = {primary_task, hedge_task}
                                winner_task = None
                                last_exc = None
                                while pending:
                                    wait_left = deadline - time.monotonic()
                                    if wait_left <= 0:
                                        break
                                    done, pending = await asyncio.wait(
                                        pending,
                                        timeout=wait_left,
                                        return_when=asyncio.FIRST_COMPLETED,
                                    )
                                    if not done:
                                        break
                                    for t in done:
                                        try:
                                            res = t.result()
                                        except Exception as exc:
                                            last_exc = exc
                                            continue
                                        if res is not None and res != b"":
                                            winner_task = t
                                            chunk_bytes = res
                                            break
                                    if winner_task is not None:
                                        break

                                for p in pending:
                                    p.cancel()

                                if winner_task is None:
                                    if last_exc is not None:
                                        raise last_exc
                                    if pending:
                                        raise asyncio.TimeoutError()
                                    chunk_bytes = b""

                                if winner_task is hedge_task:
                                    actual_client_idx = hedge_client_idx
                                    hedge_rescued_client_idx = use_client_idx
                                    registry_entry["hedge_rescues"] = int(registry_entry.get("hedge_rescues", 0) or 0) + 1
                                    remember_route_attempt({
                                        "event": "hedge_race_won",
                                        "seq": seq_idx,
                                        "offset": off,
                                        "primary_client": use_client_idx,
                                        "winner_client": hedge_client_idx,
                                        "target_dc": target_dc,
                                    })
                    else:
                        chunk_bytes = await asyncio.wait_for(primary_task, timeout=timeout)

                    elapsed = max(time.perf_counter() - fetch_started, 1e-6)

                    if chunk_bytes == b"":
                        reason = f"empty_chunk client={actual_client_idx} seq={seq_idx} offset={off}"
                        remember_route_attempt({
                            "event": "chunk_empty",
                            "seq": seq_idx,
                            "offset": off,
                            "attempt": tries + 1,
                            "client": actual_client_idx,
                            "target_dc": target_dc,
                            "reason": reason,
                        })
                        return seq_idx, None, reason

                    if chunk_bytes:
                        mbps = (len(chunk_bytes) / (1024 * 1024)) / elapsed
                        update_client_dc_metrics(actual_client_idx, target_dc, mbps, elapsed)
                        record_egress_lane_chunk(actual_client_idx, len(chunk_bytes), mbps, elapsed)

                    # A hedge win means the chunk's assigned client lagged, so
                    # degrade THAT client. Chunks served by non-primary pool
                    # slots through the normal round-robin are not failures —
                    # counting them inflated failure counters on every chunk
                    # and drove the 2026-10-18 cooldown storm.
                    if hedge_rescued_client_idx is not None:
                        record_route_failure(
                            hedge_rescued_client_idx,
                            target_dc,
                            "fallback_needed",
                            stream_id=stream_id,
                            offset=off,
                            attempt=tries + 1,
                        )
                    return seq_idx, chunk_bytes, None

                except asyncio.TimeoutError:
                    tries += 1
                    record_route_failure(
                        use_client_idx,
                        target_dc,
                        "chunk_timeout",
                        stream_id=stream_id,
                        offset=off,
                        attempt=tries,
                    )
                    registry_entry["chunk_timeouts"] = registry_entry.get("chunk_timeouts", 0) + 1
                    LOGGER.warning(
                        "Chunk timeout stream=%s seq=%s off=%s try=%s client=%s target_dc=%s",
                        stream_id, seq_idx, off, tries, use_client_idx, target_dc,
                    )
                    remember_route_attempt({
                        "event": "chunk_timeout",
                        "seq": seq_idx,
                        "offset": off,
                        "attempt": tries,
                        "client": use_client_idx,
                        "target_dc": target_dc,
                    })
                except Exception as e:
                    tries += 1
                    err_str = str(getattr(e, "args", e) or e)
                    is_no_workers = type(e).__name__ == "NoWorkersRunning" or "NoWorkersRunning" in err_str
                    is_flood = isinstance(e, FloodWait) or "FLOOD_WAIT" in err_str
                    if is_flood:
                        wait_sec = getattr(e, "value", getattr(e, "x", 30))
                        try:
                            if not isinstance(wait_sec, (int, float)):
                                import re
                                match = re.search(r'FLOOD_WAIT_(\d+)', err_str)
                                wait_sec = int(match.group(1)) if match else 30
                        except Exception:
                            wait_sec = 30
                        record_client_floodwait(use_client_idx, target_dc, int(wait_sec))
                    elif is_no_workers:
                        record_route_failure(
                            use_client_idx,
                            target_dc,
                            f"chunk_error:{type(e).__name__}",
                            stream_id=stream_id,
                            offset=off,
                            attempt=tries,
                            client_disconnected=True,
                        )
                        try:
                            asyncio.create_task(_reconnect_client(use_client_idx, _slot_streamer.client))
                        except Exception:
                            pass
                    else:
                        record_route_failure(
                            use_client_idx,
                            target_dc,
                            f"chunk_error:{type(e).__name__}",
                            stream_id=stream_id,
                            offset=off,
                            attempt=tries,
                        )
                    registry_entry["chunk_errors"] = registry_entry.get("chunk_errors", 0) + 1
                    LOGGER.debug(
                        "Fetch chunk error stream=%s seq=%s off=%s try=%s client=%s target_dc=%s err=%s",
                        stream_id, seq_idx, off, tries, use_client_idx, target_dc, getattr(e, "args", e),
                    )
                    remember_route_attempt({
                        "event": "chunk_floodwait" if is_flood else ("chunk_no_workers" if is_no_workers else "chunk_error"),
                        "seq": seq_idx,
                        "offset": off,
                        "attempt": tries,
                        "client": use_client_idx,
                        "target_dc": target_dc,
                        "error": str(e)[:240],
                    })
                    if "FILE_REFERENCE" in err_str or "file_reference" in err_str.lower():
                        await refresh_slot_location(slot)

                # Exponential back-off: 0.5 s, 1 s, 2 s, 4 s, 8 s, 10 s (cap)
                if not is_flood and not is_no_workers:
                    await asyncio.sleep(min(0.5 * (2 ** (tries - 1)), 10.0))
                else:
                    # On floodwait or dead worker, immediately try next healthy bot in pool
                    await asyncio.sleep(0.05)

            reason = f"failed_after_retries seq={seq_idx} offset={off} client={client_index} target_dc={target_dc}"
            registry_entry["status"] = "error"
            registry_entry["error_reason"] = reason
            LOGGER.error("Stream chunk failure: stream=%s %s", stream_id, reason)
            try:
                from Backend.helper.owner_alerts import schedule_owner_alert

                schedule_owner_alert(
                    f"🔴 Stream chunk failure after retries: {reason[:160]}",
                    key=f"chunk-fail:{stream_id}",
                    cooldown_sec=600,
                )
            except Exception:
                pass
            return seq_idx, None, reason

        async def producer():
            scheduled_tasks: Dict[int, asyncio.Task] = {}
            try:
                if part_count <= 0:
                    await q.put((None, None))
                    return

                if request and await request.is_disconnected():
                    stop_event.set()
                    await q.put((None, None))
                    return

                next_to_schedule = 0
                results_buffer = {}
                next_to_put = 0
                max_parallel = max(1, parallelism)

                initial = min(part_count, max_parallel)
                burst_enabled = bool(getattr(Telegram, "STREAM_BURST_PREFILL_ENABLED", True))
                if burst_enabled and offset == 0:
                    initial = min(part_count, max(max_parallel, len(session_pool)))
                for i in range(initial):
                    if stop_event.is_set() or (request and await request.is_disconnected()):
                        stop_event.set()
                        break
                    seq = next_to_schedule
                    off = offset + seq * chunk_size
                    task = asyncio.create_task(fetch_chunk_with_retries(seq, off))
                    scheduled_tasks[seq] = task
                    next_to_schedule += 1

                while next_to_put < part_count:
                    if stop_event.is_set():
                        break
                    if request and await request.is_disconnected():
                        stop_event.set()
                        break

                    if not scheduled_tasks:
                        eff_prefetch_0 = max(1, int(registry_entry.get("effective_prefetch") or prefetch))
                        eff_parallel_0 = max(1, int(registry_entry.get("effective_parallelism") or max_parallel))
                        if (next_to_schedule - next_to_put) >= (eff_prefetch_0 + eff_parallel_0):
                            # Runway-limited: wait for the consumer to drain
                            # before scheduling more (never blocks the stream).
                            await asyncio.sleep(0.05)
                            continue
                        if stop_event.is_set() or (request and await request.is_disconnected()):
                            stop_event.set()
                            break
                        seq = next_to_schedule
                        off = offset + seq * chunk_size
                        task = asyncio.create_task(fetch_chunk_with_retries(seq, off))
                        scheduled_tasks[seq] = task
                        next_to_schedule += 1

                    done, _ = await asyncio.wait(scheduled_tasks.values(), return_when=asyncio.FIRST_COMPLETED)

                    for completed in done:
                        try:
                            completed_seq = None
                            for k, t in list(scheduled_tasks.items()):
                                if t is completed:
                                    completed_seq = k
                                    break

                            if completed_seq is None:
                                continue

                            seq_idx, chunk_bytes, error_reason = completed.result()
                            scheduled_tasks.pop(completed_seq, None)

                            if chunk_bytes is None:
                                registry_entry["status"] = "error"
                                registry_entry["error_reason"] = error_reason or f"chunk_unavailable seq={seq_idx}"
                                LOGGER.error(
                                    "Chunk unavailable for stream=%s seq=%s reason=%s. Ending stream cleanly.",
                                    stream_id,
                                    seq_idx,
                                    registry_entry["error_reason"],
                                )
                                await q.put((None, None))
                                return

                            results_buffer[seq_idx] = chunk_bytes

                            # Runway gating: the ceiling is the *buffered* target
                            # (effective prefetch) PLUS the effective in-flight
                            # parallelism — parallel fetchers must never be starved
                            # or the multi-bot pool loses throughput. Use `while` so
                            # ramp-ups and completions fill freed slots immediately.
                            eff_prefetch = max(1, int(registry_entry.get("effective_prefetch") or prefetch))
                            eff_parallel = max(1, int(registry_entry.get("effective_parallelism") or max_parallel))
                            while (
                                next_to_schedule < part_count
                                and (next_to_schedule - next_to_put) < (eff_prefetch + eff_parallel)
                            ):
                                if stop_event.is_set() or (request and await request.is_disconnected()):
                                    stop_event.set()
                                    break
                                seq = next_to_schedule
                                off = offset + seq * chunk_size
                                task = asyncio.create_task(fetch_chunk_with_retries(seq, off))
                                scheduled_tasks[seq] = task
                                next_to_schedule += 1

                        except asyncio.CancelledError:
                            raise
                        except Exception as e:
                            LOGGER.exception("Error processing completed fetch task: %s%s", e, traceback.format_exc())
                            await q.put((None, None))
                            return

                    while next_to_put in results_buffer:
                        chunk_bytes = results_buffer.pop(next_to_put)
                        await q.put((offset + next_to_put * chunk_size, chunk_bytes))
                        next_to_put += 1

                await q.put((None, None))

            except asyncio.CancelledError:
                LOGGER.debug("Producer cancelled for stream %s", stream_id)
                try:
                    await q.put((None, None))
                except Exception:
                    pass
                raise
            except Exception as e:
                LOGGER.exception("Producer unexpected error for stream %s: %s", stream_id, e)
                registry_entry["status"] = "error"
                registry_entry["error_reason"] = f"producer_error:{type(e).__name__}"
                try:
                    await q.put((None, None))
                except Exception:
                    pass
            finally:
                # Ensure any in-flight chunk fetch tasks are stopped when the stream ends.
                for t in list(scheduled_tasks.values()):
                    try:
                        if not t.done():
                            t.cancel()
                    except Exception:
                        pass
                if scheduled_tasks:
                    try:
                        await asyncio.gather(*scheduled_tasks.values(), return_exceptions=True)
                    except Exception:
                        pass

        async def consumer_generator():
            producer_task = asyncio.create_task(producer())
            current_part_idx = 1
            first_yielded = False
            finalized = False

            try:
                while True:
                    try:
                        if request and await request.is_disconnected():
                            LOGGER.debug("Client disconnected for stream %s; cancelling stream", stream_id)
                            registry_entry["status"] = "cancelled"
                            stop_event.set()
                            break
                    except Exception:
                        pass

                    try:
                        off_chunk = await asyncio.wait_for(q.get(), timeout=90.0)
                    except asyncio.TimeoutError:
                        LOGGER.error("Producer stall (90 s) for stream %s — aborting", stream_id)
                        registry_entry["status"] = "error"
                        registry_entry["error_reason"] = "producer_stall_90s"
                        try:
                            from Backend.helper.owner_alerts import schedule_owner_alert

                            schedule_owner_alert(
                                f"🔴 Producer stall (90 s) — stream aborted: {stream_id}",
                                key=f"stall:{stream_id}",
                                cooldown_sec=600,
                            )
                        except Exception:
                            pass
                        stop_event.set()
                        break
                    if off_chunk is None:
                        break

                    off, chunk = off_chunk
                    if off is None and chunk is None:
                        break

                    try:
                        chunk_len = len(chunk)
                    except Exception:
                        chunk_len = 0

                    now_ts = time.time()
                    elapsed = now_ts - registry_entry["last_ts"]
                    if elapsed <= 0:
                        elapsed = 1e-6

                    recent = registry_entry["recent_measurements"]
                    recent.append((chunk_len, elapsed))

                    if len(recent) >= 2:
                        total_bytes = sum(b for b, _ in recent)
                        total_time = sum(t for _, t in recent)
                        instant_mbps = min((total_bytes / (1024 * 1024)) / max(total_time, 0.01), 1000.0)
                    else:
                        instant_mbps = 0.0

                    registry_entry["total_bytes"] += chunk_len
                    registry_entry["last_ts"] = now_ts
                    registry_entry["file_offset"] = int(off + chunk_len) if off is not None else registry_entry.get("file_offset", 0)

                    total_time = now_ts - registry_entry["start_ts"]
                    if total_time <= 0:
                        total_time = 1e-6

                    registry_entry["avg_mbps"] = (registry_entry["total_bytes"] / (1024 * 1024)) / total_time
                    registry_entry["instant_mbps"] = instant_mbps

                    if instant_mbps > registry_entry["peak_mbps"]:
                        registry_entry["peak_mbps"] = instant_mbps

                    # --- streaming-instant hooks (all best-effort) -----------
                    try:
                        # Spill the delivered chunk to the range disk cache so
                        # backward seeks / replays / 2nd viewers hit NVMe.
                        if chat_id is not None and message_id is not None and chunk_len > 0:
                            _uid = getattr(file_id, "unique_id", None)
                            if _uid:
                                spill_cache.enqueue_spill(chat_id, message_id, _uid, int(off), chunk)
                    except Exception:
                        pass

                    chunks_seen = registry_entry.get("_chunks_seen", 0) + 1
                    registry_entry["_chunks_seen"] = chunks_seen

                    # Post-seek parallelism ramp: step down on low memory, or step up
                    # +1 during healthy sequential playback and lazily attach one
                    # ranked healthy extra client into session_pool.
                    if chunks_seen >= 8 or registry_entry["total_bytes"] >= 8 * 1024 * 1024:
                        try:
                            max_allowed_parallel = max(1, int(cfg_parallelism or parallelism))
                            eff_par = max(1, int(registry_entry.get("effective_parallelism") or parallelism))
                            mem_mb = _get_mem_available_mb()
                            low_mem_limit = int(getattr(Telegram, "ADAPTIVE_PREFETCH_LOW_MEM_MB", 150) or 150)
                            multi_limit = int(getattr(Telegram, "ADAPTIVE_PREFETCH_MULTI_STREAM_THRESHOLD", 2) or 2)
                            active_count = sum(
                                1 for info in ACTIVE_STREAMS.values()
                                if info.get("status", "active") == "active"
                            )
                            if mem_mb is not None and mem_mb < low_mem_limit and eff_par > 1:
                                registry_entry["effective_parallelism"] = max(1, eff_par - 1)
                                LOGGER.debug(
                                    "Stream %s ramp down: eff_parallel=%s mem=%sMB",
                                    stream_id, registry_entry["effective_parallelism"], mem_mb,
                                )
                            elif (
                                eff_par < max_allowed_parallel
                                and (mem_mb is None or mem_mb >= low_mem_limit + 50)
                                and active_count < multi_limit
                                and (now_ts - float(registry_entry.get("_last_ramp_ts", 0.0) or 0.0)) >= 1.0
                            ):
                                registry_entry["_last_ramp_ts"] = now_ts
                                registry_entry["effective_parallelism"] = min(max_allowed_parallel, eff_par + 1)
                                LOGGER.debug(
                                    "Stream %s ramp up: eff_parallel=%s/%s",
                                    stream_id, registry_entry["effective_parallelism"], max_allowed_parallel,
                                )
                                asyncio.create_task(_attach_ranked_extra_client())
                        except Exception:
                            pass

                    # --- live SLO evaluation (at most once per ~20 s) --------
                    # Storms must alert DURING the stream: on 2026-10-18 the
                    # hedge/cooldown storm ran for ~an hour and the end-of-
                    # stream evaluation never fired because the box froze
                    # first. maybe_send_stream_slo_alerts applies its own
                    # per-key cooldowns, so repeat calls are safe.
                    if now_ts - float(registry_entry.get("_slo_live_checked_at", 0.0) or 0.0) >= 20.0:
                        registry_entry["_slo_live_checked_at"] = now_ts
                        try:
                            pc = int(registry_entry.get("part_count", 0) or 0)
                            events = int(registry_entry.get("chunk_timeouts", 0) or 0) + int(
                                registry_entry.get("zero_pad_chunks", 0) or 0
                            )
                            registry_entry["buffering_events"] = events
                            registry_entry["buffering_rate"] = round(events / pc, 4) if pc > 0 else 0.0
                            maybe_send_stream_slo_alerts(registry_entry)
                        except Exception:
                            pass

                    # Runway-aware prefetch: compare measured feed speed with
                    # the file bitrate (from the container index) and adjust
                    # the effective prefetch distance every 5 chunks.
                    if chunks_seen % 5 == 0 and bool(getattr(Telegram, "RUNWAY_PREFETCH_ENABLED", True)):
                        try:
                            bitrate_bps = (registry_entry.get("meta") or {}).get("bitrate_bps")
                            if bitrate_bps:
                                feed_bps = max(float(registry_entry.get("instant_mbps") or 0.0),
                                               0.0) * 1024 * 1024
                                new_eff, reason = compute_runway_prefetch(
                                    base=int(prefetch),
                                    current=int(registry_entry.get("effective_prefetch") or prefetch),
                                    cap=int(parallelism),
                                    bitrate_bps=float(bitrate_bps),
                                    feed_bps=float(feed_bps),
                                )
                                if new_eff != int(registry_entry.get("effective_prefetch") or prefetch):
                                    registry_entry["effective_prefetch"] = new_eff
                                    registry_entry["runway_reason"] = reason
                                    adaptive = (registry_entry.get("meta") or {}).get("adaptive_prefetch")
                                    if isinstance(adaptive, dict):
                                        adaptive["effective_prefetch"] = new_eff
                                        adaptive["runway"] = reason
                                    LOGGER.debug(
                                        "Runway %s for stream %s: eff_prefetch=%s bitrate=%.2fMB/s feed=%.2fMB/s",
                                        reason, stream_id, new_eff, bitrate_bps / 1048576.0, feed_bps / 1048576.0,
                                    )
                        except Exception:
                            pass

                    # Skip-target speculative pre-warm (throttled to 1 check / 2s)
                    try:
                        if (
                            bool(getattr(Telegram, "SKIP_PREWARM_ENABLED", True))
                            and chat_id is not None
                            and message_id is not None
                            and (now_ts - registry_entry.get("_skip_prewarm_ts", 0.0)) >= 2.0
                        ):
                            registry_entry["_skip_prewarm_ts"] = now_ts
                            asyncio.create_task(
                                _prewarm_skip_targets(
                                    file_id,
                                    self,
                                    chat_id=int(chat_id),
                                    message_id=int(message_id),
                                    file_offset=int(registry_entry.get("file_offset") or 0),
                                    file_size=int(registry_entry.get("file_size") or 0),
                                    inflight_holder=registry_entry,
                                    session_pool=session_pool,
                                )
                            )
                    except Exception:
                        pass

                    # Binge mode: once playback passes 90% of the file, prewarm
                    # the next episode of the same show so the follow-up tap is
                    # instant (YouTube-autoplay style).
                    try:
                        _fsize = int(registry_entry.get("file_size") or 0)
                        if (
                            bool(getattr(Telegram, "NEXT_EPISODE_PREWARM_ENABLED", True))
                            and not registry_entry.get("_next_ep_prep_done")
                            and chat_id is not None
                            and message_id is not None
                            and _fsize > 0
                            and int(registry_entry.get("file_offset") or 0) > 0.9 * _fsize
                        ):
                            registry_entry["_next_ep_prep_done"] = True
                            asyncio.create_task(
                                _prewarm_next_episode(int(chat_id), int(message_id))
                            )
                    except Exception:
                        pass
                    # --- end hooks -----------------------------------------

                    if part_count == 1:
                        if not first_yielded:
                            registry_entry["ttfb_sec"] = round(time.time() - registry_entry["start_ts"], 3)
                            first_yielded = True
                        yield chunk[first_part_cut:last_part_cut]
                    elif current_part_idx == 1:
                        if not first_yielded:
                            registry_entry["ttfb_sec"] = round(time.time() - registry_entry["start_ts"], 3)
                            first_yielded = True
                        yield chunk[first_part_cut:]
                    elif current_part_idx == part_count:
                        if not first_yielded:
                            registry_entry["ttfb_sec"] = round(time.time() - registry_entry["start_ts"], 3)
                            first_yielded = True
                        yield chunk[:last_part_cut]
                    else:
                        if not first_yielded:
                            registry_entry["ttfb_sec"] = round(time.time() - registry_entry["start_ts"], 3)
                            first_yielded = True
                        yield chunk

                    current_part_idx += 1

            except asyncio.CancelledError:
                LOGGER.debug("Consumer cancelled for stream %s", stream_id)
                if not producer_task.done():
                    producer_task.cancel()
                registry_entry["status"] = "cancelled"
                raise
            except Exception as e:
                LOGGER.exception("Consumer error for stream %s: %s", stream_id, e)
                registry_entry["status"] = "error"
                registry_entry["error_reason"] = f"consumer_error:{type(e).__name__}"
                if not producer_task.done():
                    producer_task.cancel()
                raise
            finally:
                if finalized:
                    return
                finalized = True

                if not producer_task.done():
                    try:
                        producer_task.cancel()
                        await asyncio.wait_for(producer_task, timeout=2.0)
                    except (Exception, asyncio.CancelledError):
                        pass

                try:
                    end_ts = time.time()
                    entry = ACTIVE_STREAMS.get(stream_id) or registry_entry
                    total_bytes = entry.get("total_bytes", 0)
                    start_ts = entry.get("start_ts", end_ts)
                    duration = end_ts - start_ts if end_ts > start_ts else 0.0
                    avg_mbps = (total_bytes / (1024 * 1024)) / (duration if duration > 0 else 1e-6)

                    part_count_value = int(entry.get("part_count", 0) or 0)
                    timeout_count = int(entry.get("chunk_timeouts", 0) or 0)
                    zero_pad_count = int(entry.get("zero_pad_chunks", 0) or 0)
                    buffering_events = timeout_count + zero_pad_count
                    buffering_rate = (buffering_events / part_count_value) if part_count_value > 0 else 0.0

                    entry.update({
                        "end_ts": end_ts,
                        "duration": duration,
                        "avg_mbps": avg_mbps,
                        "status": "finished" if entry.get("status") == "active" else entry.get("status", "finished"),
                        "parallelism": parallelism,
                        "buffering_events": buffering_events,
                        "buffering_rate": round(buffering_rate, 4),
                    })

                    # --- SLO warning logs (visibility only) ---
                    try:
                        ttfb = entry.get("ttfb_sec")
                        if isinstance(ttfb, (int, float)) and ttfb > float(getattr(Telegram, "STREAM_SLO_TTFB_WARN_SEC", 3.0) or 3.0):
                            LOGGER.warning(
                                "SLO warning: slow TTFB=%.3fs stream=%s client=%s dc=%s title=%s",
                                float(ttfb),
                                entry.get("stream_id"),
                                entry.get("client_index"),
                                entry.get("dc_id"),
                                (entry.get("meta", {}) or {}).get("title"),
                            )

                        timeout_warn = int(getattr(Telegram, "STREAM_SLO_TIMEOUT_WARN_COUNT", 2) or 2)
                        timeouts = int(entry.get("chunk_timeouts", 0) or 0)
                        if timeout_warn > 0 and timeouts >= timeout_warn:
                            LOGGER.warning(
                                "SLO warning: chunk_timeouts=%s stream=%s client=%s dc=%s",
                                timeouts,
                                entry.get("stream_id"),
                                entry.get("client_index"),
                                entry.get("dc_id"),
                            )

                        buffering_warn_rate = float(getattr(Telegram, "STREAM_SLO_BUFFERING_WARN_RATE", 0.05) or 0.05)
                        if buffering_warn_rate > 0 and buffering_rate >= buffering_warn_rate:
                            LOGGER.warning(
                                "SLO warning: buffering_rate=%.3f stream=%s client=%s dc=%s",
                                buffering_rate,
                                entry.get("stream_id"),
                                entry.get("client_index"),
                                entry.get("dc_id"),
                            )
                    except Exception:
                        pass

                    try:
                        maybe_send_stream_slo_alerts(entry)
                    except Exception:
                        pass

                    # --- Update rolling average speed for this client ---
                    prev = client_avg_mbps.get(client_index, 0.0)
                    if prev == 0.0:
                        client_avg_mbps[client_index] = avg_mbps
                    else:
                        # Exponential moving average: 30% new, 70% history
                        client_avg_mbps[client_index] = 0.7 * prev + 0.3 * avg_mbps
                    update_client_dc_metrics(client_index, int(getattr(file_id, "dc_id", 0) or 0), avg_mbps, entry.get("ttfb_sec"))
                    
                    # --- Log Analytics to DB ---
                    entry["chunk_size"] = chunk_size
                    asyncio.create_task(db.log_stream_stats(entry))

                    async def delayed_pop():
                        await asyncio.sleep(3)
                        try:
                            if stream_id in ACTIVE_STREAMS:
                                RECENT_STREAMS.appendleft(ACTIVE_STREAMS.pop(stream_id))
                        except Exception:
                            pass
                    
                    asyncio.create_task(delayed_pop())
                finally:
                    try:
                        # load_held guarantees one release even when the stale
                        # cleaner reaps the same stream (upstream 04d279c).
                        if registry_entry.pop("load_held", False):
                            work_loads[client_index] = max(0, work_loads.get(client_index, 0) - 1)
                    except Exception:
                        pass

                stop_event.set()

        return consumer_generator()

    async def probe_file(
        self,
        chat_id: int,
        message_id: int,
        offset: int = 0,
        limit: int = 256 * 1024,
        timeout: float = 4.0,
    ) -> dict:
        """Fetch a tiny range to measure this helper against the file DC."""
        result = {
            "client_index": self.client_index,
            "ok": False,
            "file_id": None,
            "target_dc": None,
            "bytes": 0,
            "ttfb_sec": None,
            "mbps": 0.0,
            "error": None,
        }

        try:
            file_id = await self.get_file_properties(chat_id=chat_id, message_id=message_id)
            media_session = await self._get_media_session(file_id)
            location = await self._get_location(file_id)

            target_dc = int(getattr(file_id, "dc_id", 0) or 0)
            result["file_id"] = file_id
            result["target_dc"] = target_dc

            offset = max(0, int(offset or 0))
            limit = max(4096, min(int(limit or 0), 1024 * 1024))
            timeout = max(1.0, float(timeout or 4.0))

            started = time.perf_counter()
            chunk = await asyncio.wait_for(
                self._fetch_file_bytes(
                    media_session=media_session,
                    location=location,
                    offset=offset,
                    limit=limit,
                ),
                timeout=timeout,
            )
            elapsed = max(time.perf_counter() - started, 1e-6)
            size = len(chunk or b"")
            if size <= 0:
                result["error"] = "empty probe"
                return result

            mbps = (size / (1024 * 1024)) / elapsed
            result.update(
                {
                    "ok": True,
                    "bytes": size,
                    "ttfb_sec": elapsed,
                    "mbps": mbps,
                }
            )
            if limit >= 128 * 1024:
                # Full-size probes are representative; keep the speed EMA.
                update_client_dc_metrics(self.client_index, target_dc, mbps, elapsed)
                record_egress_lane_chunk(self.client_index, size, mbps, elapsed)
            else:
                # Tiny TTFB probes: record latency only, don't pollute the
                # speed averages with slow-start noise.
                try:
                    key = (self.client_index, target_dc)
                    client_dc_ttfb_sec[key] = _ema(float(client_dc_ttfb_sec.get(key, 0.0) or 0.0), elapsed)
                    record_egress_lane_chunk(self.client_index, size, 0.0, elapsed)
                except Exception:
                    pass
            return result
        except Exception as e:
            result["error"] = str(getattr(e, "args", e))
            return result

    async def _get_media_session(self, file_id: FileId) -> Session:
        return await self.get_or_create_media_session(file_id.dc_id)

    @staticmethod
    async def _get_location(file_id: FileId) -> Union[
        raw.types.InputPhotoFileLocation,
        raw.types.InputDocumentFileLocation,
        raw.types.InputPeerPhotoFileLocation,
    ]:
        ftype = file_id.file_type

        if ftype == FileType.CHAT_PHOTO:
            if file_id.chat_id > 0:
                peer = raw.types.InputPeerUser(user_id=file_id.chat_id, access_hash=file_id.chat_access_hash)
            else:
                if file_id.chat_access_hash == 0:
                    peer = raw.types.InputPeerChat(chat_id=-file_id.chat_id)
                else:
                    peer = raw.types.InputPeerChannel(channel_id=utils.get_channel_id(file_id.chat_id),
                                                    access_hash=file_id.chat_access_hash)

            return raw.types.InputPeerPhotoFileLocation(
                peer=peer,
                volume_id=file_id.volume_id,
                local_id=file_id.local_id,
                big=file_id.thumbnail_source == ThumbnailSource.CHAT_PHOTO_BIG,
            )

        if ftype == FileType.PHOTO:
            return raw.types.InputPhotoFileLocation(
                id=file_id.media_id,
                access_hash=file_id.access_hash,
                file_reference=file_id.file_reference,
                thumb_size=file_id.thumbnail_size,
            )

        return raw.types.InputDocumentFileLocation(
            id=file_id.media_id,
            access_hash=file_id.access_hash,
            file_reference=file_id.file_reference,
            thumb_size=file_id.thumbnail_size,
        )

    async def _clean_cache(self) -> None:
        while True:
            await asyncio.sleep(self.CLEAN_INTERVAL)
            self._file_id_cache.clear()
            LOGGER.debug("ByteStreamer: cleared file_id cache")


# ---------------------------------------------------------------------------
# Speed Test helper – runs independently, on-demand per file
# ---------------------------------------------------------------------------

TEST_CHUNK_SIZE = 100 * 1024 * 1024  # 100 MB per test download


async def _speed_test_single_client(
    client: Client,
    client_index: int,
    chat_id: int,
    message_id: int,
    progress_callback=None,
) -> dict:
    """
    Benchmark one client: fetch a FRESH FileId (file reference is per-session),
    then measure ping (time-to-first-byte) and download throughput for
    TEST_CHUNK_SIZE bytes of the target file.
    """
    dc_id = client_dc_map.get(client_index, "?")
    result = {
        "client_index": client_index,
        "dc_id": dc_id,
        "ping_ms": None,
        "speed_mbps": None,
        "time_taken_sec": None,
        "bytes_downloaded": 0,
        "error": None,
    }
    try:
        # Each client MUST fetch its own FileId — file references are
        # per-session and will raise FILE_REFERENCE_EXPIRED if shared.
        streamer = ByteStreamer(client)
        file_id = await streamer.get_file_properties(chat_id, message_id)

        media_session = await streamer._get_media_session(file_id)
        location = await ByteStreamer._get_location(file_id)

        # --- Ping: time to first byte ---
        ping_start = time.perf_counter()
        tiny = await streamer._fetch_file_bytes(media_session, location, offset=0, limit=4096)
        ping_end = time.perf_counter()
        ping_ms = (ping_end - ping_start) * 1000
        result["ping_ms"] = round(ping_ms, 2)

        if not tiny:
            result["error"] = "No data on ping probe"
            return result

        # --- Download: TEST_CHUNK_SIZE bytes with concurrency ---
        dl_start = time.perf_counter()
        last_progress_time = dl_start
        total_bytes = 0
        
        chunk_size = 512 * 1024  # 512 KB per request
        max_concurrent_chunks = 8 # Telegram caps around 8-10 connections/requests
        
        queue = asyncio.Queue()
        # Seed the queue with offsets from 0 to TEST_CHUNK_SIZE
        target_offsets = list(range(0, TEST_CHUNK_SIZE, chunk_size))
        for off in target_offsets:
            queue.put_nowait(off)
            
        eof_reached = False
        
        async def fetch_chunk_worker():
            nonlocal total_bytes, last_progress_time, eof_reached
            while not queue.empty() and not eof_reached:
                offset = queue.get_nowait()
                fetch_size = min(chunk_size, TEST_CHUNK_SIZE - offset)
                
                try:
                    chunk = await asyncio.wait_for(
                        streamer._fetch_file_bytes(
                            media_session,
                            location,
                            offset=offset,
                            limit=fetch_size,
                        ),
                        timeout=15.0,
                    )
                    if not chunk:
                        eof_reached = True
                        queue.task_done()
                        continue
                        
                    bytes_got = len(chunk)
                    total_bytes += bytes_got
                    
                    if bytes_got < fetch_size:
                        eof_reached = True  # Natural EOF
                        
                    # Fire progress callback roughly every 1 second
                    now = time.perf_counter()
                    if progress_callback and (now - last_progress_time) >= 1.0:
                        elapsed_so_far = now - dl_start
                        if elapsed_so_far > 0:
                            current_speed = (total_bytes / (1024 * 1024)) / elapsed_so_far
                            prog_res = dict(result)
                            prog_res["bytes_downloaded"] = total_bytes
                            prog_res["time_taken_sec"] = round(elapsed_so_far, 3)
                            prog_res["speed_mbps"] = round(current_speed, 3)
                            
                            # Fire and forget callback (create_task) since we're in a worker
                            if asyncio.iscoroutinefunction(progress_callback):
                                asyncio.create_task(progress_callback(prog_res))
                            else:
                                progress_callback(prog_res)
                        last_progress_time = now

                except asyncio.TimeoutError:
                    # Expected during a speed probe — Telegram throttled or DC is slow.
                    # Log at DEBUG so it doesn't pollute the production error log.
                    LOGGER.debug(
                        "Speed-test chunk timeout client=%s offset=%s (skipping)",
                        client_index, offset,
                    )
                except Exception as e:
                    # Other transient errors (FloodWait, network blip, etc.)
                    LOGGER.debug(
                        "Speed-test fetch error client=%s offset=%s: %s",
                        client_index, offset, e,
                    )
                    
                finally:
                    queue.task_done()

        # Spawn workers
        workers = [
            asyncio.create_task(fetch_chunk_worker())
            for _ in range(max_concurrent_chunks)
        ]
        
        await queue.join()
        for w in workers:
            w.cancel()

        dl_end = time.perf_counter()
        elapsed = dl_end - dl_start
        if elapsed <= 0:
            elapsed = 1e-6

        speed_mbps = (total_bytes / (1024 * 1024)) / elapsed
        result["bytes_downloaded"] = total_bytes
        result["time_taken_sec"] = round(elapsed, 3)
        result["speed_mbps"] = round(speed_mbps, 3)

    except Exception as exc:
        result["error"] = str(exc)
        LOGGER.warning("Speed test failed for client %s (DC %s): %s", client_index, dc_id, exc)

    return result


async def run_speed_test(chat_id: int, message_id: int) -> List[dict]:
    """
    Run a parallel speed test against all active bot clients for the file
    identified by (chat_id, message_id).

    Each client fetches its own fresh FileId to avoid FILE_REFERENCE_EXPIRED.
    Returns a list of per-client result dicts sorted by speed descending.
    """
    if not multi_clients:
        return [{"error": "No bot clients connected"}]

    tasks = [
        _speed_test_single_client(client, idx, chat_id, message_id)
        for idx, client in multi_clients.items()
    ]

    results = await asyncio.gather(*tasks, return_exceptions=False)
    results.sort(
        key=lambda r: r.get("speed_mbps") or -1,
        reverse=True,
    )
    return list(results)


_keepalive_task: Optional[asyncio.Task] = None


async def _dc_keepalive_loop():
    """Periodically ping active media sessions across all multi_clients to keep
    MTProto connections hot with jitter and staggered pings to prevent Telegram connection pressure."""
    import random
    while True:
        try:
            base_interval = max(15, int(getattr(Telegram, "TELEGRAM_KEEPALIVE_INTERVAL_SEC", 45) or 45))
            jitter = float(getattr(Telegram, "TELEGRAM_KEEPALIVE_JITTER_SEC", 3.0) or 0.0)
            sleep_time = max(10.0, base_interval + random.uniform(-jitter, jitter))
            await asyncio.sleep(sleep_time)
            if not bool(getattr(Telegram, "TELEGRAM_PREWARM_ENABLED", True)):
                continue

            for idx, streamer in list(ByteStreamer._instances.items()):
                client = streamer.client
                if not getattr(client, "is_connected", False):
                    asyncio.create_task(_reconnect_client(idx, client))
                    continue

                # Janitor: cancelled fetches must never orphan Session.results
                # entries filled with chunk bytes (2026-10-18 leak class).
                sessions = [getattr(client, "session", None)]
                sessions.extend(list(getattr(client, "media_sessions", {}).values()))
                for sess in sessions:
                    if sess is None:
                        continue
                    purged = pyrogram_patches.sweep_session_results(sess)
                    if purged:
                        LOGGER.debug(
                            "pyrogram_patches: purged %s stale Session.results entry(ies) for client %s",
                            purged,
                            idx,
                        )

                for dc_id, session in list(client.media_sessions.items()):
                    try:
                        # MTProto ping keeps connection alive
                        await session.send(raw.functions.Ping(ping_id=secrets.randbits(63)))
                        # Stagger pings by 50ms to avoid simultaneous burst across bots
                        await asyncio.sleep(0.05)
                    except Exception as e:
                        LOGGER.debug("DC keepalive ping error for client %s DC %s: %s", idx, dc_id, e)
                        client.media_sessions.pop(dc_id, None)
                        try:
                            await session.stop()
                        except Exception:
                            pass
                        asyncio.create_task(streamer.get_or_create_media_session(dc_id))
        except asyncio.CancelledError:
            break
        except Exception as exc:
            LOGGER.debug("Exception in DC keepalive loop: %s", exc)


def start_dc_keepalive_service() -> Optional[asyncio.Task]:
    """Start the periodic MTProto DC session keep-alive service."""
    global _keepalive_task
    if _keepalive_task is None or _keepalive_task.done():
        _keepalive_task = asyncio.create_task(_dc_keepalive_loop())
        LOGGER.info(
            "MTProto DC Keep-Alive service started (interval=%ss)",
            getattr(Telegram, "TELEGRAM_KEEPALIVE_INTERVAL_SEC", 45),
        )
    return _keepalive_task


def initialize_all_streamers():
    """Eagerly instantiate ByteStreamer for all initialized multi_clients and pre-warm sessions."""
    for idx, client in list(multi_clients.items()):
        if idx not in ByteStreamer._instances and client is not None:
            ByteStreamer(client, idx)
    start_dc_keepalive_service()


_in_flight_tail_fetches: Dict[Tuple[int, int], asyncio.Task] = {}


async def _do_prefetch_file_tail(
    file_id: FileId,
    streamer: "ByteStreamer",
    session_pool: Optional[list] = None,
    chat_id: Optional[int] = None,
    message_id: Optional[int] = None,
) -> None:
    try:
        if not bool(getattr(Telegram, "TELEGRAM_TAIL_CACHE_ENABLED", True)):
            return
        c_id = chat_id if chat_id is not None else getattr(file_id, "chat_id", None)
        m_id = message_id if message_id is not None else getattr(file_id, "message_id", None)
        file_size = int(getattr(file_id, "file_size", 0) or 0)
        if not c_id or not m_id or file_size <= 524288:
            return

        tail_size_kb = max(64, int(getattr(Telegram, "TELEGRAM_TAIL_CACHE_SIZE_KB", 256) or 256))
        tail_bytes_count = tail_size_kb * 1024
        tail_offset = max(0, file_size - tail_bytes_count)

        existing = await TAIL_CACHE.get_tail(c_id, m_id, tail_offset, tail_bytes_count)
        if existing:
            return

        fetch_session = None
        fetch_location = None
        fetch_streamer = streamer

        if session_pool and len(session_pool) > 1:
            _, fetch_session, loc_box, fetch_streamer = session_pool[-1]
            fetch_location = loc_box[0]
        else:
            fetch_session = await streamer._get_media_session(file_id)
            fetch_location = await streamer._get_location(file_id)

        tail_data = await fetch_streamer._fetch_file_bytes(
            media_session=fetch_session,
            location=fetch_location,
            offset=tail_offset,
            limit=tail_bytes_count,
        )
        if tail_data:
            await TAIL_CACHE.put_tail(c_id, m_id, tail_offset, tail_data)
            LOGGER.debug(
                "TailCache: pre-fetched %d bytes for (%s, %s) offset=%d",
                len(tail_data), c_id, m_id, tail_offset,
            )
    except Exception as e:
        LOGGER.debug("TailCache prefetch error: %s", e)


async def prefetch_file_tail(
    file_id: FileId,
    streamer: "ByteStreamer",
    session_pool: Optional[list] = None,
    chat_id: Optional[int] = None,
    message_id: Optional[int] = None,
) -> None:
    """Asynchronously fetch the last 256 KB of a media file into TailCache with single-flight deduplication."""
    c_id = chat_id if chat_id is not None else getattr(file_id, "chat_id", None)
    m_id = message_id if message_id is not None else getattr(file_id, "message_id", None)
    if not c_id or not m_id:
        return
    key = (int(c_id), int(m_id))

    if key in _in_flight_tail_fetches and not _in_flight_tail_fetches[key].done():
        try:
            await _in_flight_tail_fetches[key]
        except Exception:
            pass
        return

    task = asyncio.create_task(_do_prefetch_file_tail(file_id, streamer, session_pool, chat_id=c_id, message_id=m_id))
    _in_flight_tail_fetches[key] = task
    try:
        await task
    finally:
        _in_flight_tail_fetches.pop(key, None)


_in_flight_head_fetches: Dict[Tuple[int, int], asyncio.Task] = {}
_in_flight_warm_spills: Dict[Tuple[int, int], asyncio.Task] = {}


async def _warm_spill_tail_chunks(
    c_id: int,
    m_id: int,
    unique_id: str,
    file_size: int,
    start_offset: int,
    target_bytes: int,
    fetch_streamer: "ByteStreamer",
    fetch_session: Any,
    fetch_location: Any,
) -> None:
    try:
        off = int(start_offset)
        end = min(int(file_size), int(target_bytes))
        while off < end:
            if not spill_cache.spill_enabled():
                break
            rem = end - off
            if off % (512 * 1024) != 0 or rem < 512 * 1024:
                limit = 256 * 1024
            else:
                limit = 512 * 1024
            if not await spill_cache.has_spilled_range(c_id, m_id, unique_id, off, min(limit, rem)):
                chunk = await fetch_streamer._fetch_file_bytes(
                    media_session=fetch_session,
                    location=fetch_location,
                    offset=off,
                    limit=limit,
                )
                if not chunk:
                    break
                spill_cache.enqueue_spill(c_id, m_id, unique_id, off, chunk)
                off += len(chunk)
            else:
                off += limit
            await asyncio.sleep(0)
    except Exception as exc:
        LOGGER.debug("Warm-head spill background error (%s, %s): %s", c_id, m_id, exc)
    finally:
        _in_flight_warm_spills.pop((int(c_id), int(m_id)), None)


async def _do_prefetch_stream_head(
    file_id: FileId,
    streamer: "ByteStreamer",
    session_pool: Optional[list] = None,
    size_kb: Optional[int] = None,
    chat_id: Optional[int] = None,
    message_id: Optional[int] = None,
    warm_spill: bool = False,
) -> None:
    try:
        if not bool(getattr(Telegram, "STREAM_PICKER_PREBUFFER_ENABLED", True)):
            return
        c_id = chat_id if chat_id is not None else getattr(file_id, "chat_id", None)
        m_id = message_id if message_id is not None else getattr(file_id, "message_id", None)
        file_size = int(getattr(file_id, "file_size", 0) or 0)
        if not c_id or not m_id or file_size <= 0:
            return

        head_size_kb = size_kb or max(64, int(getattr(Telegram, "STREAM_PICKER_PREBUFFER_SIZE_KB", 256) or 256))
        head_bytes_count = min(file_size, head_size_kb * 1024)

        fetch_session = None
        fetch_location = None
        fetch_streamer = streamer

        async def _ensure_fetch_handles():
            nonlocal fetch_session, fetch_location, fetch_streamer
            if fetch_session is not None and fetch_location is not None:
                return
            if session_pool and len(session_pool) > 0:
                _, fetch_session, loc_box, fetch_streamer = session_pool[0]
                fetch_location = loc_box[0]
            else:
                fetch_session = await streamer._get_media_session(file_id)
                fetch_location = await streamer._get_location(file_id)

        head_data = await HEAD_CACHE.get_head(c_id, m_id, 0, head_bytes_count)
        if not head_data or len(head_data) < head_bytes_count:
            await _ensure_fetch_handles()
            head_data = await fetch_streamer._fetch_file_bytes(
                media_session=fetch_session,
                location=fetch_location,
                offset=0,
                limit=head_bytes_count,
            )
            if head_data:
                await HEAD_CACHE.put_head(c_id, m_id, head_data)
                LOGGER.info(
                    "HeadCache: pre-buffered %d bytes for (%s, %s)",
                    len(head_data), c_id, m_id,
                )

        if warm_spill and head_data:
            warm_mb = float(getattr(Telegram, "WARM_HEAD_SPILL_MB", 2.0) or 0.0)
            unique_id = getattr(file_id, "unique_id", None)
            if warm_mb > 0 and spill_cache.spill_enabled() and isinstance(unique_id, str) and unique_id:
                spill_cache.enqueue_spill(int(c_id), int(m_id), unique_id, 0, head_data)
                target_bytes = min(file_size, max(0, int(warm_mb * 1024 * 1024)))
                spill_key = (int(c_id), int(m_id))
                if target_bytes > len(head_data) and (
                    spill_key not in _in_flight_warm_spills or _in_flight_warm_spills[spill_key].done()
                ):
                    await _ensure_fetch_handles()
                    _in_flight_warm_spills[spill_key] = asyncio.create_task(
                        _warm_spill_tail_chunks(
                            int(c_id),
                            int(m_id),
                            unique_id,
                            file_size,
                            len(head_data),
                            target_bytes,
                            fetch_streamer,
                            fetch_session,
                            fetch_location,
                        )
                    )
    except Exception as e:
        LOGGER.warning("HeadCache pre-buffering error: %s", e)


async def prefetch_stream_head(
    file_id: FileId,
    streamer: "ByteStreamer",
    session_pool: Optional[list] = None,
    size_kb: Optional[int] = None,
    chat_id: Optional[int] = None,
    message_id: Optional[int] = None,
    warm_spill: bool = False,
) -> None:
    """Asynchronously fetch the first 256 KB of a media file into HeadCache with single-flight deduplication."""
    c_id = chat_id if chat_id is not None else getattr(file_id, "chat_id", None)
    m_id = message_id if message_id is not None else getattr(file_id, "message_id", None)
    if not c_id or not m_id:
        return
    key = (int(c_id), int(m_id))

    if key in _in_flight_head_fetches and not _in_flight_head_fetches[key].done():
        try:
            await _in_flight_head_fetches[key]
        except Exception:
            pass
        return

    task = asyncio.create_task(
        _do_prefetch_stream_head(
            file_id,
            streamer,
            session_pool,
            size_kb,
            chat_id=c_id,
            message_id=m_id,
            warm_spill=warm_spill,
        )
    )
    _in_flight_head_fetches[key] = task
    try:
        await task
    finally:
        _in_flight_head_fetches.pop(key, None)


_in_flight_seek_fetches: Dict[Tuple[int, int, int], asyncio.Task] = {}


async def _do_prefetch_seek_window(
    file_id: FileId,
    streamer: "ByteStreamer",
    session_pool: Optional[list] = None,
    chat_id: Optional[int] = None,
    message_id: Optional[int] = None,
    start_offset: int = 0,
    window_bytes: int = 512 * 1024,
) -> Optional[bytes]:
    try:
        if not bool(getattr(Telegram, "SEEK_COALESCING_ENABLED", True)):
            return None
        c_id = chat_id if chat_id is not None else getattr(file_id, "chat_id", None)
        m_id = message_id if message_id is not None else getattr(file_id, "message_id", None)
        file_size = int(getattr(file_id, "file_size", 0) or 0)
        if not c_id or not m_id or file_size <= 0:
            return None

        aligned_start = max(0, start_offset - (start_offset % window_bytes))
        aligned_limit = min(window_bytes, file_size - aligned_start)
        if aligned_limit <= 0:
            return None

        fetch_session = None
        fetch_location = None
        fetch_streamer = streamer

        if session_pool and len(session_pool) > 0:
            _, fetch_session, loc_box, fetch_streamer = session_pool[0]
            fetch_location = loc_box[0]
        else:
            fetch_session = await streamer._get_media_session(file_id)
            fetch_location = await streamer._get_location(file_id)

        block_data = await fetch_streamer._fetch_file_bytes(
            media_session=fetch_session,
            location=fetch_location,
            offset=aligned_start,
            limit=aligned_limit,
        )
        if block_data:
            await SEEK_CACHE.put_seek_block(c_id, m_id, aligned_start, block_data)
            LOGGER.debug(
                "SeekCache: cached seek window %d bytes for (%s, %s) offset=%d",
                len(block_data), c_id, m_id, aligned_start,
            )
            return block_data
        return None
    except Exception as e:
        LOGGER.debug("SeekCache window fetch error: %s", e)
        return None


async def prefetch_seek_window(
    file_id: FileId,
    streamer: "ByteStreamer",
    session_pool: Optional[list] = None,
    chat_id: Optional[int] = None,
    message_id: Optional[int] = None,
    start_offset: int = 0,
    window_bytes: int = 512 * 1024,
) -> Optional[bytes]:
    """Fetch aligned 512 KB seek window into SeekCache with single-flight deduplication."""
    c_id = chat_id if chat_id is not None else getattr(file_id, "chat_id", None)
    m_id = message_id if message_id is not None else getattr(file_id, "message_id", None)
    if not c_id or not m_id:
        return None
    aligned_start = max(0, start_offset - (start_offset % window_bytes))
    key = (int(c_id), int(m_id), int(aligned_start))

    if key in _in_flight_seek_fetches and not _in_flight_seek_fetches[key].done():
        try:
            return await _in_flight_seek_fetches[key]
        except Exception:
            pass

    task = asyncio.create_task(
        _do_prefetch_seek_window(
            file_id,
            streamer,
            session_pool,
            chat_id=c_id,
            message_id=m_id,
            start_offset=aligned_start,
            window_bytes=window_bytes,
        )
    )
    _in_flight_seek_fetches[key] = task
    try:
        return await task
    finally:
        _in_flight_seek_fetches.pop(key, None)


# ---------------------------------------------------------------------------
# Runway-aware adaptive prefetch
# ---------------------------------------------------------------------------
def compute_runway_prefetch(
    base: int,
    current: int,
    cap: int,
    bitrate_bps: float,
    feed_bps: float,
    starve_ratio: Optional[float] = None,
    relax_ratio: Optional[float] = None,
) -> Tuple[int, str]:
    """Decide the effective prefetch distance from feed speed vs file bitrate.

    Pure function (unit-tested). Boosts toward the parallelism ceiling when the
    Telegram feed can't keep up with the file bitrate; relaxes back to the
    configured base when comfortably ahead. Returns (new_prefetch, reason).
    """
    try:
        base = max(1, int(base))
        current = max(1, int(current))
        cap = max(1, int(cap))
        if bitrate_bps <= 0 or feed_bps <= 0 or cap <= 1:
            return current, "hold"
        starve = starve_ratio if starve_ratio is not None else float(
            getattr(Telegram, "RUNWAY_STARVE_RATIO", 1.15) or 1.15
        )
        relax = relax_ratio if relax_ratio is not None else float(
            getattr(Telegram, "RUNWAY_RELAX_RATIO", 2.0) or 2.0
        )
        if feed_bps < bitrate_bps * starve:
            want = min(cap, base + 2)
            return (want if want > current else current), "boost"
        if feed_bps > bitrate_bps * relax and current > base:
            return base, "relax"
        return current, "hold"
    except Exception:
        return current, "hold"


# ---------------------------------------------------------------------------
# Skip-target speculative pre-warm
# ---------------------------------------------------------------------------
async def _prewarm_skip_targets(
    file_id: FileId,
    streamer: "ByteStreamer",
    *,
    chat_id: int,
    message_id: int,
    file_offset: int,
    file_size: int,
    inflight_holder: dict,
    session_pool: Optional[list] = None,
) -> None:
    """Pre-fetch 512 KB windows at +10s/+30s/-10s from the current position.

    Uses the parsed container index for exact byte mapping; without an index
    this is a no-op. Bounded by SKIP_PREWARM_MAX_INFLIGHT per stream; the
    global MTProto semaphore still caps total pressure.
    """
    try:
        if not bool(getattr(Telegram, "SKIP_PREWARM_ENABLED", True)):
            return
        if file_offset <= 0 or file_size <= 0:
            return
        from Backend.helper.media_index import get_media_index

        idx = await get_media_index(chat_id, message_id)
        if idx is None:
            return
        targets = getattr(Telegram, "SKIP_PREWARM_TARGETS_SEC", None) or [10.0, 30.0, -10.0]
        max_inflight = max(1, int(getattr(Telegram, "SKIP_PREWARM_MAX_INFLIGHT", 2) or 2))
        window = 512 * 1024
        unique_id = str(getattr(file_id, "unique_id", "") or "")

        inflight = int(inflight_holder.get("_skip_prewarm_inflight", 0))
        if inflight >= max_inflight:
            return

        for dt in targets:
            if inflight >= max_inflight:
                break
            target = idx.seek_delta_byte(file_offset, float(dt), file_size)
            if target is None or target < 0:
                continue
            aligned = target - (target % window)
            if aligned <= 0 or aligned >= file_size:
                continue
            # Already cached in RAM or on disk? Skip.
            try:
                if await SEEK_CACHE.get_seek_range(chat_id, message_id, aligned, 1) is not None:
                    continue
            except Exception:
                pass
            try:
                if unique_id and await spill_cache.has_spilled_range(chat_id, message_id, unique_id, aligned, 1):
                    continue
            except Exception:
                pass

            inflight += 1
            inflight_holder["_skip_prewarm_inflight"] = inflight

            async def _one(aligned_start: int = aligned):
                try:
                    await prefetch_seek_window(
                        file_id,
                        streamer,
                        session_pool,
                        chat_id=chat_id,
                        message_id=message_id,
                        start_offset=aligned_start,
                    )
                except Exception:
                    pass
                finally:
                    try:
                        inflight_holder["_skip_prewarm_inflight"] = max(
                            0, int(inflight_holder.get("_skip_prewarm_inflight", 1)) - 1
                        )
                    except Exception:
                        pass

            asyncio.create_task(_one())
    except Exception as exc:
        LOGGER.debug("skip pre-warm skipped: %s", exc)


async def _prewarm_next_episode(chat_id: int, message_id: int) -> None:
    """Binge mode: find the next episode of the show being watched and prewarm
    its head + tail + container index using the main bot's warm session, so
    the next tap starts instantly. Best-effort; never raises."""
    try:
        if not bool(getattr(Telegram, "NEXT_EPISODE_PREWARM_ENABLED", True)):
            return
        from Backend import db as _db

        found = await _db.find_next_episode_after(chat_id, message_id)
        if not found:
            return
        next_chat, next_msg = found
        if next_chat == int(chat_id) and next_msg == int(message_id):
            return

        try:
            from Backend.helper import tgstream_client
            asyncio.create_task(tgstream_client.warm_hint(next_chat, next_msg))
        except Exception:
            pass

        from Backend.fastapi.routes.stream_routes import get_streamer
        from Backend.helper import media_index

        streamer = get_streamer(0)
        file_id = await streamer.get_file_properties(chat_id=next_chat, message_id=next_msg)
        if not file_id:
            return
        LOGGER.info("Binge prewarm: next episode (%s, %s)", next_chat, next_msg)
        await prefetch_stream_head(file_id, streamer, chat_id=next_chat, message_id=next_msg)
        try:
            await prefetch_file_tail(file_id, streamer, chat_id=next_chat, message_id=next_msg)
        except Exception:
            pass
        try:
            _sess = await streamer._get_media_session(file_id)
            _loc = await streamer._get_location(file_id)
        except Exception:
            _sess = None
            _loc = None
        await media_index.build_media_index(
            file_id, streamer, chat_id=next_chat, message_id=next_msg,
            media_session=_sess, location=_loc,
        )
    except Exception as exc:
        LOGGER.debug("next-episode prewarm skipped: %s", exc)

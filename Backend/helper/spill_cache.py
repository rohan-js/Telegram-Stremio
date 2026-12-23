"""Streamed-chunk spill cache — persist delivered chunks to a sparse disk file.

Every chunk the live streamer delivers to a viewer is ALSO written (best
effort, never blocking) into a sparse per-file disk buffer. Backward seeks,
pause/resume replays, and a second viewer of the same file are then served
from NVMe with zero MTProto calls.

Design constraints (E2.1.Micro: 1 OCPU, bounded disk):
  - Writes go through a single background writer task with a bounded queue;
    when the queue is full chunks are DROPPED (streaming always wins).
  - Extents (which byte ranges are on disk) are in-RAM truth; the disk file is
    just byte storage. On process start all ``*.ranges.bin`` files are swept
    (they are stale by definition once the extent map is gone).
  - A dedicated ``SPILL_CACHE_MAX_GB`` budget (inside the shared disk cache
    root); eviction removes whole range files LRU. The existing first-MB /
    full-file LRU evictor skips ``.ranges.bin`` files, and this module never
    touches the other cache files.
"""

import asyncio
import json
import os
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from Backend.config import Telegram
from Backend.logger import LOGGER
from Backend import db
from Backend.helper.disk_cache import _hash_key, cache_root_dir, nginx_accel_location_prefix

_RANGE_SUFFIX = ".ranges.bin"
_EXTENTS_SUFFIX = ".extents.json"
_STATS_FILENAME = "spill_stats.json"
_EXTENTS_FLUSH_INTERVAL_SEC = 2.0
_EXTENTS_FLUSH_DIRTY_BYTES = 8 * 1024 * 1024
_STATS_FLUSH_INTERVAL_SEC = 5.0
_WRITE_QUEUE_MAX = 64
# Byte cap for the in-flight write queue. 64 x 1 MiB entries could pin 64 MiB
# of RAM (~7% of the box) while NVMe writes stall behind kswapd/qBittorrent
# I/O; the byte cap (and the low-memory shrink below) bounds that.
_QUEUE_BYTE_CAP_DEFAULT = 16 * 1024 * 1024
_QUEUE_BYTE_CAP_LOWMEM = 4 * 1024 * 1024
_QUEUE_MEM_WARN_BYTES = 150 * 1024 * 1024
_QUEUE_MEM_DISABLE_BYTES = 100 * 1024 * 1024

_queued_bytes = 0
_mem_cache: Dict[str, float] = {"ts": 0.0, "avail": -1.0}

# key: (chat_id, msg_id, unique_id) -> entry dict:
#   {"path": Path, "ranges": [(start, end_exclusive), ...] merged,
#    "bytes": int (sum of merged lengths), "last_touch": float}
_extents: Dict[Tuple[int, int, str], dict] = {}
_extents_lock = asyncio.Lock()

_write_queue: Optional[asyncio.Queue] = None
_writer_task: Optional[asyncio.Task] = None
_writer_lock = asyncio.Lock()

_dropped_chunks = 0
_swept_at_startup = False
_pinned_keys: set = set()
_pinned_lock = asyncio.Lock()
_stats_lock = asyncio.Lock()
_spill_hits: int = 0
_spill_misses: int = 0
_stats_last_save_mono: float = 0.0
_stats_dirty: bool = False


# ---------------------------------------------------------------------------
# Public helpers
# ---------------------------------------------------------------------------
def spill_enabled() -> bool:
    try:
        return bool(getattr(Telegram, "SPILL_CACHE_ENABLED", True)) and _budget_bytes() > 0
    except Exception:
        return False


def _budget_bytes() -> int:
    try:
        gb = float(getattr(Telegram, "SPILL_CACHE_MAX_GB", 2.0) or 2.0)
    except Exception:
        gb = 2.0
    return int(gb * 1024 * 1024 * 1024)


def _range_relpath(chat_id: int, msg_id: int, unique_id: str) -> str:
    h = _hash_key(chat_id, msg_id, unique_id)
    return f"{h[:2]}/{h}{_RANGE_SUFFIX}"


def _range_abspath(chat_id: int, msg_id: int, unique_id: str) -> Path:
    return cache_root_dir() / _range_relpath(chat_id, msg_id, unique_id)


def _extents_sidecar_path(range_path: Path) -> Path:
    name = range_path.name
    if name.endswith(_RANGE_SUFFIX):
        return range_path.with_name(name[: -len(_RANGE_SUFFIX)] + _EXTENTS_SUFFIX)
    return range_path.with_suffix(range_path.suffix + _EXTENTS_SUFFIX)


def range_redirect_uri(chat_id: int, msg_id: int, unique_id: str) -> str:
    rel = _range_relpath(chat_id, msg_id, unique_id).replace("\\", "/")
    return nginx_accel_location_prefix() + rel


def _ensure_startup_loaded() -> None:
    global _swept_at_startup
    if not _swept_at_startup:
        _swept_at_startup = True
        _load_stats_sync()
        _purge_all_range_files()


def _stats_path() -> Path:
    return cache_root_dir() / _STATS_FILENAME


def _load_stats_sync() -> None:
    global _spill_hits, _spill_misses, _dropped_chunks, _stats_dirty
    try:
        sp = _stats_path()
        if not sp.exists():
            return
        data = json.loads(sp.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            _spill_hits = max(0, int(data.get("hits", 0) or 0))
            _spill_misses = max(0, int(data.get("misses", 0) or 0))
            _dropped_chunks = max(0, int(data.get("dropped_chunks", 0) or 0))
            _stats_dirty = False
    except Exception as exc:
        LOGGER.debug("spill stats load failed: %s", exc)


def _save_stats_sync(hits: int, misses: int, dropped: int) -> None:
    try:
        sp = _stats_path()
        sp.parent.mkdir(parents=True, exist_ok=True)
        tmp = sp.with_name(sp.name + ".tmp")
        payload = {
            "hits": int(hits),
            "misses": int(misses),
            "dropped_chunks": int(dropped),
            "updated_at": time.time(),
        }
        tmp.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, sp)
    except Exception as exc:
        LOGGER.debug("spill stats save failed: %s", exc)


def _maybe_schedule_stats_flush(force: bool = False) -> None:
    global _stats_last_save_mono, _stats_dirty
    if not _stats_dirty and not force:
        return
    now_mono = time.monotonic()
    if not force and _stats_last_save_mono > 0.0 and (now_mono - _stats_last_save_mono) < _STATS_FLUSH_INTERVAL_SEC:
        return
    _stats_last_save_mono = now_mono
    _stats_dirty = False
    snapshot = (_spill_hits, _spill_misses, _dropped_chunks)
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(asyncio.to_thread(_save_stats_sync, *snapshot))
    except RuntimeError:
        _save_stats_sync(*snapshot)


async def flush_stats() -> None:
    """Persist spill cache hit/miss/drop counters immediately."""
    global _stats_last_save_mono, _stats_dirty
    _stats_last_save_mono = time.monotonic()
    _stats_dirty = False
    await asyncio.to_thread(_save_stats_sync, _spill_hits, _spill_misses, _dropped_chunks)


async def get_spill_stats() -> dict:
    _ensure_pinned_task()
    async with _extents_lock:
        files = len(_extents)
        total_bytes = sum(int(e.get("bytes", 0)) for e in _extents.values())
        pinned_files = sum(1 for k in _extents if k in _pinned_keys)
    hits = _spill_hits
    misses = _spill_misses
    hit_rate = (hits / (hits + misses)) if (hits + misses) > 0 else None
    return {
        "enabled": spill_enabled(),
        "files": files,
        "bytes": total_bytes,
        "bytes_mb": round(total_bytes / (1024 * 1024), 2),
        "budget_gb": round(_budget_bytes() / (1024 * 1024 * 1024), 2),
        "dropped_chunks": _dropped_chunks,
        "hits": hits,
        "misses": misses,
        "hit_rate": round(hit_rate, 4) if hit_rate is not None else None,
        "pinned_files": pinned_files,
        "pinned_keys": [f"{k[0]}:{k[1]}" for k in list(_pinned_keys)],
    }


def _mem_available_bytes() -> Optional[int]:
    """MemAvailable from /proc/meminfo, cached for 5 s. None when unreadable."""
    now = time.time()
    if now - float(_mem_cache.get("ts", 0.0)) < 5.0:
        avail = _mem_cache.get("avail", -1.0)
        return int(avail) if avail and avail > 0 else None
    avail: Optional[int] = None
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    avail = int(line.split()[1]) * 1024
                    break
    except Exception:
        avail = None
    _mem_cache["ts"] = now
    _mem_cache["avail"] = float(avail if avail is not None else -1)
    return avail


def _queue_byte_cap() -> int:
    """In-flight spill queue budget, shrinking (to 0) under memory pressure."""
    try:
        cap = int(getattr(Telegram, "SPILL_CACHE_QUEUE_MAX_MB", 16) or 16) * 1024 * 1024
    except Exception:
        cap = _QUEUE_BYTE_CAP_DEFAULT
    if cap <= 0:
        return 0
    avail = _mem_available_bytes()
    if avail is not None:
        if avail < _QUEUE_MEM_DISABLE_BYTES:
            return 0
        if avail < _QUEUE_MEM_WARN_BYTES:
            return min(cap, _QUEUE_BYTE_CAP_LOWMEM)
    return cap


# ---------------------------------------------------------------------------
# Write path (called from the live streaming consumer — must never block)
# ---------------------------------------------------------------------------
def enqueue_spill(chat_id: int, msg_id: int, unique_id: str, offset: int, chunk: bytes) -> None:
    """Queue one delivered chunk for background disk write. Sync + non-blocking."""
    global _dropped_chunks, _swept_at_startup, _queued_bytes, _stats_dirty
    if not spill_enabled() or not chunk or not unique_id:
        return
    try:
        cap = _queue_byte_cap()
        if cap <= 0 or _queued_bytes + len(chunk) > cap:
            # Streaming always wins: drop the spill copy instead of pinning RAM.
            _dropped_chunks += 1
            _stats_dirty = True
            _maybe_schedule_stats_flush()
            return
        _ensure_startup_loaded()
        q = _ensure_write_queue()
        _ensure_writer_task()
        _queued_bytes += len(chunk)
        try:
            q.put_nowait((int(chat_id), int(msg_id), unique_id, int(offset), chunk))
        except asyncio.QueueFull:
            # best-effort: avoid contending the event loop
            _queued_bytes = max(0, _queued_bytes - len(chunk))
            _dropped_chunks += 1  # type: ignore  # atomic on CPython GIL
            _stats_dirty = True
            _maybe_schedule_stats_flush()
    except Exception:
        pass


def _ensure_write_queue() -> asyncio.Queue:
    global _write_queue
    if _write_queue is None:
        _write_queue = asyncio.Queue(maxsize=_WRITE_QUEUE_MAX)
    return _write_queue


async def _spill_writer_loop() -> None:
    global _dropped_chunks, _queued_bytes
    q = _ensure_write_queue()
    while True:
        item = await q.get()
        try:
            _queued_bytes = max(0, _queued_bytes - len(item[4]))
        except Exception:
            _queued_bytes = 0
        try:
            await _handle_write(item)
        except Exception as exc:
            LOGGER.debug("spill write error: %s", exc)
        finally:
            q.task_done()


def _ensure_writer_task() -> None:
    global _writer_task
    if _writer_task is None or _writer_task.done():
        _writer_task = asyncio.create_task(_spill_writer_loop())


async def _handle_write(item) -> None:
    chat_id, msg_id, unique_id, offset, chunk = item
    key = (chat_id, msg_id, unique_id)
    async with _extents_lock:
        entry = _extents.get(key)
    if entry is None:
        entry = {
            "path": _range_abspath(chat_id, msg_id, unique_id),
            "ranges": [],
            "bytes": 0,
            "last_touch": time.time(),
        }

    wrote = await asyncio.to_thread(_pwrite_sync, entry["path"], offset, chunk)
    if wrote <= 0:
        return

    grew, total_bytes = _insert_merged_range_with_total(entry["ranges"], offset, offset + len(chunk))
    now_ts = time.time()
    now_mono = time.monotonic()
    entry["bytes"] = total_bytes
    entry["last_touch"] = now_ts
    dirty_bytes = int(entry.get("dirty_bytes", 0)) + len(chunk)
    entry["dirty_bytes"] = dirty_bytes
    last_save_mono = float(entry.get("last_save_mono", 0.0))
    should_flush = (
        last_save_mono == 0.0
        or (now_mono - last_save_mono) >= _EXTENTS_FLUSH_INTERVAL_SEC
        or dirty_bytes >= _EXTENTS_FLUSH_DIRTY_BYTES
    )
    async with _extents_lock:
        _extents[key] = entry
        if should_flush:
            entry["dirty_bytes"] = 0
            entry["last_save_mono"] = now_mono
            ranges_snapshot = list(entry["ranges"])
            last_touch = float(entry["last_touch"])
        else:
            ranges_snapshot = None
            last_touch = 0.0
    if should_flush and ranges_snapshot is not None:
        await asyncio.to_thread(
            _save_extents_sync,
            entry["path"],
            int(chat_id),
            int(msg_id),
            str(unique_id),
            ranges_snapshot,
            last_touch,
        )
    if grew:
        await _maybe_evict()


async def flush_extents(key: Optional[Tuple[int, int, str]] = None) -> int:
    """Flush dirty extent sidecar(s) and spill stats to disk immediately."""
    to_save: List[Tuple[Path, int, int, str, List[Tuple[int, int]], float]] = []
    now_mono = time.monotonic()
    async with _extents_lock:
        items = [(key, _extents[key])] if (key is not None and key in _extents) else list(_extents.items())
        for k, entry in items:
            if int(entry.get("dirty_bytes", 0)) > 0 or float(entry.get("last_save_mono", 0.0)) == 0.0:
                entry["dirty_bytes"] = 0
                entry["last_save_mono"] = now_mono
                to_save.append((
                    entry["path"],
                    int(k[0]),
                    int(k[1]),
                    str(k[2]),
                    list(entry["ranges"]),
                    float(entry.get("last_touch", time.time())),
                ))
    for path, chat_id, msg_id, unique_id, ranges_snapshot, last_touch in to_save:
        await asyncio.to_thread(_save_extents_sync, path, chat_id, msg_id, unique_id, ranges_snapshot, last_touch)
    if _stats_dirty:
        await flush_stats()
    return len(to_save)


def _insert_merged_range_with_total(ranges: List[Tuple[int, int]], start: int, end: int) -> Tuple[bool, int]:
    """Insert [start, end) into a sorted merged-interval list. Returns (grew, total_bytes)."""
    new: List[Tuple[int, int]] = []
    placed = False
    total_before = 0
    total_after = 0
    for s, e in ranges:
        total_before += e - s
        if e < start:
            new.append((s, e))
            total_after += e - s
        elif end < s:
            if not placed:
                new.append((start, end))
                total_after += end - start
                placed = True
            new.append((s, e))
            total_after += e - s
        else:
            # overlapping/adjacent — merge into the running interval
            if not placed:
                ns, ne = min(s, start), max(e, end)
                new.append((ns, ne))
                total_after += ne - ns
                placed = True
            else:
                ls, le = new[-1]
                ne = max(le, e)
                new[-1] = (ls, ne)
                total_after += ne - le
    if not placed:
        new.append((start, end))
        total_after += end - start
    ranges[:] = new
    return (total_after > total_before), total_after


def _insert_merged_range(ranges: List[Tuple[int, int]], start: int, end: int) -> bool:
    """Insert [start, end) into a sorted merged-interval list. Returns True if total grew."""
    grew, _total = _insert_merged_range_with_total(ranges, start, end)
    return grew


def _save_extents_sync(
    range_path: Path,
    chat_id: int,
    msg_id: int,
    unique_id: str,
    ranges: List[Tuple[int, int]],
    last_touch: float,
) -> None:
    try:
        sidecar = _extents_sidecar_path(range_path)
        sidecar.parent.mkdir(parents=True, exist_ok=True)
        tmp = sidecar.with_name(sidecar.name + ".tmp")
        payload = {
            "chat_id": int(chat_id),
            "msg_id": int(msg_id),
            "unique_id": str(unique_id),
            "ranges": [[int(s), int(e)] for s, e in ranges],
            "last_touch": float(last_touch),
        }
        tmp.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, sidecar)
    except Exception as exc:
        LOGGER.debug("spill sidecar save failed: %s", exc)


def _pwrite_sync(path: Path, offset: int, chunk: bytes) -> int:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(str(path), "r+b") as f:
            f.seek(offset)
            f.write(chunk)
            return len(chunk)
    except FileNotFoundError:
        try:
            with open(str(path), "wb") as f:
                f.seek(offset)
                f.write(chunk)
                return len(chunk)
        except Exception:
            return 0
    except Exception:
        return 0


# ---------------------------------------------------------------------------
# Read path (checked in media_streamer before MTProto)
# ---------------------------------------------------------------------------
async def read_spilled(chat_id: int, msg_id: int, unique_id: str, start: int, length: int) -> Optional[bytes]:
    """Return ``length`` bytes at ``start`` if the range is fully on disk."""
    global _spill_hits, _spill_misses, _stats_dirty
    if not spill_enabled() or length <= 0:
        return None
    _ensure_startup_loaded()
    key = (int(chat_id), int(msg_id), unique_id)
    async with _extents_lock:
        entry = _extents.get(key)
        if entry is None:
            _spill_misses += 1
            _stats_dirty = True
            _maybe_schedule_stats_flush()
            return None
        covered = _range_covered(entry["ranges"], start, start + length)
        if not covered:
            _spill_misses += 1
            _stats_dirty = True
            _maybe_schedule_stats_flush()
            return None
        entry["last_touch"] = time.time()
        path = entry["path"]
    data = await asyncio.to_thread(_pread_sync, path, start, length)
    if data is None or len(data) != length:
        _spill_misses += 1
        _stats_dirty = True
        _maybe_schedule_stats_flush()
        return None
    _spill_hits += 1
    _stats_dirty = True
    _maybe_schedule_stats_flush()
    return data


def _range_covered(ranges: List[Tuple[int, int]], start: int, end: int) -> bool:
    """True if [start, end) is fully inside the merged intervals."""
    cur = start
    for s, e in ranges:
        if s <= cur < e:
            cur = e
            if cur >= end:
                return True
        elif s > cur:
            return False
    return cur >= end


def _pread_sync(path: Path, start: int, length: int) -> Optional[bytes]:
    try:
        with open(str(path), "rb") as f:
            f.seek(start)
            return f.read(length)
    except Exception:
        return None


async def is_range_covered(
    chat_id: int,
    msg_id: int,
    unique_id: str,
    start: int,
    end: int,
    count_stat: bool = True,
) -> bool:
    """Return True if half-open [start, end) is fully covered on disk."""
    global _spill_hits, _spill_misses, _stats_dirty
    if not spill_enabled() or not unique_id or end <= start:
        return False
    _ensure_startup_loaded()
    key = (int(chat_id), int(msg_id), unique_id)
    async with _extents_lock:
        entry = _extents.get(key)
        if entry is None:
            if count_stat:
                _spill_misses += 1
                _stats_dirty = True
                _maybe_schedule_stats_flush()
            return False
        covered = _range_covered(entry["ranges"], int(start), int(end))
        if covered:
            # Keep epoch time domain consistent with _maybe_evict / _save_extents_sync / admin UI.
            entry["last_touch"] = time.time()
            if count_stat:
                _spill_hits += 1
                _stats_dirty = True
                _maybe_schedule_stats_flush()
        elif count_stat:
            _spill_misses += 1
            _stats_dirty = True
            _maybe_schedule_stats_flush()
        return covered


async def has_spilled_range(chat_id: int, msg_id: int, unique_id: str, start: int, length: int) -> bool:
    """Cheap coverage check without reading (used by skip pre-warm dedup)."""
    _ensure_startup_loaded()
    key = (int(chat_id), int(msg_id), unique_id)
    async with _extents_lock:
        entry = _extents.get(key)
        if entry is None:
            return False
        return _range_covered(entry["ranges"], start, start + length)


# ---------------------------------------------------------------------------
# Budget / eviction
# ---------------------------------------------------------------------------
async def _maybe_evict() -> None:
    _ensure_pinned_task()
    budget = _budget_bytes()
    async with _extents_lock:
        total = sum(int(e.get("bytes", 0)) for e in _extents.values())
        if total <= budget:
            return
        # Prefer non-pinned victims; pinned keys are protected unless the
        # pinned set itself exceeds the budget.
        pinned = set(_pinned_keys)
        victims_all = sorted(_extents.items(), key=lambda kv: kv[1].get("last_touch", 0))
        pinned_total = sum(int(v.get("bytes",0)) for k,v in _extents.items() if k in pinned)
        if pinned_total > budget:
            victims = victims_all
        else:
            victims = [kv for kv in victims_all if kv[0] not in pinned] + [kv for kv in victims_all if kv[0] in pinned]
        removed_paths = []
        for key, entry in victims:
            if total <= budget:
                break
            total -= int(entry.get("bytes", 0))
            removed_paths.append((key, entry["path"]))
            _extents.pop(key, None)
    for _key, path in removed_paths:
        await asyncio.to_thread(_unlink_safe, path)


def _unlink_safe(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except Exception:
        pass
    try:
        _extents_sidecar_path(path).unlink(missing_ok=True)
    except Exception:
        pass


def _pin_enabled() -> bool:
    try:
        return int(getattr(Telegram, "SPILL_CACHE_PIN_TOP_N", 5) or 5) > 0
    except Exception:
        return False

def _pin_top_n() -> int:
    try:
        return max(0, int(getattr(Telegram, "SPILL_CACHE_PIN_TOP_N", 5) or 5))
    except Exception:
        return 5

def _pin_ttl() -> int:
    try:
        return max(60, int(getattr(Telegram, "SPILL_CACHE_PIN_TTL_SEC", 3600) or 3600))
    except Exception:
        return 3600

async def _refresh_pinned_titles() -> None:
    while True:
        await asyncio.sleep(_pin_ttl())
        try:
            await _update_pinned_keys()
        except Exception as e:
            LOGGER.debug("spill pin refresh failed: %s", e)

def _ensure_pinned_task() -> None:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    if getattr(_ensure_pinned_task, "_started", False):
        return
    _ensure_pinned_task._started = True  # type: ignore
    asyncio.create_task(_refresh_pinned_titles())
    # kick an initial update without waiting a full TTL
    asyncio.create_task(_update_pinned_keys())

async def _update_pinned_keys() -> None:
    try:
        n = _pin_top_n()
        if n <= 0:
            async with _pinned_lock:
                _pinned_keys.clear()
            return
        data = await db.get_stream_analytics(limit=200)
        titles = [t.get("title") for t in (data.get("top_titles") or [])[:n] if t.get("title")]
        # Map titles -> (chat_id, msg_id, unique_id) via recent stream_analytics records.
        # We scan recent records for title matches; if not found, skip that title.
        recent = data.get("recent") or []
        by_title = {}
        for r in recent:
            t = r.get("title")
            if t and t not in by_title and r.get("chat_id") and r.get("msg_id"):
                # stream_analytics stores msg_id/chat_id but not unique_id;
                # pinned matching is by (chat_id, msg_id) prefix — file-level pin.
                by_title[t] = (int(r["chat_id"]), int(r["msg_id"]))
        new_keys = set()
        async with _extents_lock:
            for t in titles:
                pair = by_title.get(t)
                if not pair:
                    continue
                # pin every unique_id variant for that file
                for k in list(_extents.keys()):
                    if k[0] == pair[0] and k[1] == pair[1]:
                        new_keys.add(k)
        async with _pinned_lock:
            _pinned_keys.clear()
            _pinned_keys.update(new_keys)
        if new_keys:
            LOGGER.debug("spill pinned %d files: %s", len(new_keys), new_keys)
    except Exception as e:
        LOGGER.debug("spill _update_pinned_keys failed: %s", e)

async def get_spill_file_list() -> dict:
    """Admin view: per-file spill state (metadata only, no file bytes)."""
    async with _extents_lock:
        pinned = set(_pinned_keys)
        files = []
        for (chat_id, msg_id, uid), ent in _extents.items():
            files.append({"chat_id": chat_id, "msg_id": msg_id, "unique_id": uid, "ranges": len(ent.get("ranges") or []), "bytes": int(ent.get("bytes") or 0), "last_touch": float(ent.get("last_touch") or 0), "pinned": (chat_id, msg_id, uid) in pinned})
        files.sort(key=lambda f: f["last_touch"], reverse=True)
    stats = await get_spill_stats()
    return {"stats": stats, "files": files}


async def evict_spill_file(chat_id: int, msg_id: int) -> dict:
    """Remove every spill file for a (chat_id, msg_id) — all variants."""
    to_unlink=[]
    async with _extents_lock:
        victims=[k for k in list(_extents.keys()) if k[0]==int(chat_id) and k[1]==int(msg_id)]
        for k in victims:
            ent=_extents.pop(k)
            to_unlink.append(ent.get("path"))
    for pp in to_unlink:
        await __import__("asyncio").to_thread(_unlink_safe, pp)
    return {"deleted": len(victims), "chat_id": int(chat_id), "msg_id": int(msg_id)}


def _purge_all_range_files() -> None:
    """Restore range files with valid ``.extents.json`` sidecars; delete orphaned/corrupt ones."""
    try:
        root = cache_root_dir()
        if not root.exists():
            return
        restored = 0
        removed = 0
        for dirpath, _dirnames, filenames in os.walk(root):
            dp = Path(dirpath)
            for fn in filenames:
                if fn.endswith(_EXTENTS_SUFFIX + ".tmp"):
                    try:
                        (dp / fn).unlink(missing_ok=True)
                    except Exception:
                        pass
                    continue
                if fn.endswith(_EXTENTS_SUFFIX):
                    expected_bin = dp / (fn[: -len(_EXTENTS_SUFFIX)] + _RANGE_SUFFIX)
                    if not expected_bin.exists():
                        try:
                            (dp / fn).unlink(missing_ok=True)
                            removed += 1
                        except Exception:
                            pass
                    continue
                if not fn.endswith(_RANGE_SUFFIX):
                    continue
                range_path = dp / fn
                sidecar = _extents_sidecar_path(range_path)
                loaded = False
                if sidecar.exists():
                    try:
                        data = json.loads(sidecar.read_text(encoding="utf-8"))
                        chat_id = int(data["chat_id"])
                        msg_id = int(data["msg_id"])
                        unique_id = str(data["unique_id"])
                        raw_ranges = data.get("ranges") or []
                        parsed_ranges: List[Tuple[int, int]] = []
                        for item in raw_ranges:
                            if not isinstance(item, (list, tuple)) or len(item) != 2:
                                raise ValueError("invalid range tuple")
                            s, e = int(item[0]), int(item[1])
                            if s < 0 or e <= s:
                                raise ValueError("invalid range bounds")
                            parsed_ranges.append((s, e))
                        if unique_id and parsed_ranges and range_path.stat().st_size > 0:
                            parsed_ranges.sort()
                            merged: List[Tuple[int, int]] = []
                            for s, e in parsed_ranges:
                                _insert_merged_range(merged, s, e)
                            total_bytes = sum(e - s for s, e in merged)
                            last_touch = float(data.get("last_touch") or range_path.stat().st_mtime)
                            k = (chat_id, msg_id, unique_id)
                            if k not in _extents:
                                _extents[k] = {
                                    "path": range_path,
                                    "ranges": merged,
                                    "bytes": total_bytes,
                                    "last_touch": last_touch,
                                    "dirty_bytes": 0,
                                    "last_save_mono": time.monotonic(),
                                }
                            loaded = True
                            restored += 1
                    except Exception:
                        loaded = False
                if not loaded:
                    _unlink_safe(range_path)
                    removed += 1
        if restored or removed:
            LOGGER.info("Spill cache startup: restored=%d removed=%d", restored, removed)
    except Exception as exc:
        LOGGER.debug("Spill cache startup sweep failed: %s", exc)

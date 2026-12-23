"""Smart client routing, probe selection, and adaptive concurrency helpers."""

import asyncio
import time
from typing import Dict, Optional

from fastapi import HTTPException, Request
from pyrogram.file_id import FileId

from Backend.config import Telegram
from Backend.helper.custom_dl import (
    ACTIVE_STREAMS,
    ByteStreamer,
    _is_client_healthy,
    client_dc_avg_mbps,
    client_dc_last_seen,
    is_client_cooled_down,
    record_route_failure,
    smart_client_score,
)
from Backend.logger import LOGGER
from Backend.pyrofork.bot import (
    USERBOT_CLIENT_INDEX,
    Userbot,
    client_avg_mbps,
    client_cooldowns,
    client_dc_cooldowns,
    client_dc_map,
    client_failures,
    multi_clients,
    work_loads,
)

from .helpers import _sr

_streamer_by_client: Dict = {}


def should_probe_request(range_header: str, start: int) -> bool:
    """
    Decide whether a stream request should run the live smart-routing probe.

    Session-open and suffixed-range requests still probe (the fastest route
    matters for first-frame). Mid-file seeks (start > 0) and HEAD requests
    skip the probe: the historical best-known client is used directly and the
    per-chunk fallback machinery still rescues on failure.
    """
    if bool(range_header) and start > 0:
        return False
    return True


def _client_route_trusted(client_index: int, target_dc: int) -> bool:
    """True when (client, DC) recently produced a successful fetch — skip the live probe.

    The probe costs up to SMART_ROUTING_PROBE_TIMEOUT_SEC on a cold route; for
    repeat opens (same helper already streaming this DC) the historical route is
    trusted instead so the first frame arrives after a single round-trip.
    """
    tg = _sr("Telegram", Telegram)
    last_seen_map = _sr("client_dc_last_seen", client_dc_last_seen)
    try:
        trust_sec = float(getattr(tg, "SMART_ROUTING_PROBE_TRUST_SEC", 60.0))
    except Exception:
        trust_sec = 60.0
    if trust_sec <= 0:
        return False
    now = _sr("time", time).time()
    last_seen = last_seen_map.get((int(client_index), int(target_dc or 0)))
    if last_seen is not None and (now - float(last_seen)) <= trust_sec:
        return True
    # DC-level fallback: if ANY helper recently proved this file's DC is
    # reachable, skip re-probing. The base client itself may simply carry a
    # colder session — one session handshake is cheaper than 3 fresh probes,
    # and this closes the fresh-boot gap where the first open's background
    # probe hasn't finished stamping the base client yet.
    dc = int(target_dc or 0)
    if dc > 0:
        for (_, seen_dc), seen in last_seen_map.items():
            if int(seen_dc or 0) == dc and (now - float(seen)) <= trust_sec:
                return True
    return False


def select_best_client(target_dc: int) -> int:
    """Pick the best available helper using DC-aware live performance."""
    clients = _sr("multi_clients", multi_clients)
    cooled_fn = _sr("is_client_cooled_down", is_client_cooled_down)
    score_fn = _sr("smart_client_score", smart_client_score)
    healthy_fn = _sr("_is_client_healthy", _is_client_healthy)
    dc_map = _sr("client_dc_map", client_dc_map)

    if clients:
        healthy = [idx for idx in clients.keys() if healthy_fn(clients[idx])]
        available = [idx for idx in healthy if not cooled_fn(idx, target_dc)]
        pool = (
            available
            or healthy
            or [idx for idx in clients.keys() if not cooled_fn(idx, target_dc)]
            or list(clients.keys())
        )
        selected = min(pool, key=lambda idx: score_fn(idx, target_dc))
        LOGGER.debug(
            "Selected client %s (DC %s) score=%s",
            selected, dc_map.get(selected, "?"), score_fn(selected, target_dc),
        )
        return selected

    return 0


def rank_pool_extras(candidates, target_dc: int) -> list:
    """Order chunk-pool extras by live route score (DC TTFB/speed, failures).

    The pool previously sorted extras by raw work_loads only, so a client
    with a slow/jittering route to the file's DC could feed chunks ahead of a
    faster one (2026-09-20: worst-TTFB client in a DC4 pool). Scores already
    blend cooldown, same-DC, failure load, and measured DC speed.
    """
    score_fn = _sr("smart_client_score", smart_client_score)
    clients = _sr("multi_clients", multi_clients)
    healthy_fn = _sr("_is_client_healthy", _is_client_healthy)
    try:
        cand_list = list(candidates)
        healthy = [
            idx for idx in cand_list
            if idx not in clients or healthy_fn(clients[idx])
        ]
        pool = healthy if healthy else cand_list
        return sorted(pool, key=lambda idx: score_fn(idx, int(target_dc or 0)))
    except Exception:
        return list(candidates)


def get_streamer(index: int) -> ByteStreamer:
    userbot_idx = _sr("USERBOT_CLIENT_INDEX", USERBOT_CLIENT_INDEX)
    userbot = _sr("Userbot", Userbot)
    wl = _sr("work_loads", work_loads)
    failures = _sr("client_failures", client_failures)
    avg_mbps = _sr("client_avg_mbps", client_avg_mbps)
    cache = _sr("_streamer_by_client", _streamer_by_client)
    clients = _sr("multi_clients", multi_clients)

    if index == userbot_idx:
        if userbot is None:
            raise HTTPException(status_code=503, detail="Global Search userbot is not configured")
        wl.setdefault(index, 0)
        failures.setdefault(index, 0)
        avg_mbps.setdefault(index, 0.0)
        if userbot not in cache:
            cache[userbot] = ByteStreamer(userbot, index)
        return cache[userbot]
    tg_client = clients[index]
    if tg_client not in cache:
        cache[tg_client] = ByteStreamer._instances.get(index) or ByteStreamer(tg_client, index)
    return cache[tg_client]


def select_probe_candidates(target_dc: int, base_index: int) -> list[int]:
    tg = _sr("Telegram", Telegram)
    clients = _sr("multi_clients", multi_clients)
    cooled_fn = _sr("is_client_cooled_down", is_client_cooled_down)
    score_fn = _sr("smart_client_score", smart_client_score)

    limit = max(1, min(int(getattr(tg, "SMART_ROUTING_PROBE_CLIENTS", 3) or 3), len(clients)))
    ranked = sorted(
        [idx for idx in clients.keys() if not cooled_fn(idx, target_dc)],
        key=lambda idx: score_fn(idx, target_dc),
    )
    if not ranked:
        ranked = sorted(clients.keys(), key=lambda idx: score_fn(idx, target_dc))
    candidates = []
    if base_index in clients and not cooled_fn(base_index, target_dc):
        candidates.append(base_index)
    for idx in ranked:
        if idx not in candidates:
            candidates.append(idx)
        if len(candidates) >= limit:
            break
    return candidates


async def choose_smart_client(
    request: Request,
    chat_id: int,
    msg_id: int,
    target_dc: int,
    base_index: int,
    probe_offset: int,
) -> tuple[int, ByteStreamer, FileId, list[dict]]:
    get_streamer_fn = _sr("get_streamer", get_streamer)
    tg = _sr("Telegram", Telegram)
    clients = _sr("multi_clients", multi_clients)
    candidates_fn = _sr("select_probe_candidates", select_probe_candidates)
    record_fail_fn = _sr("record_route_failure", record_route_failure)
    last_seen_map = _sr("client_dc_last_seen", client_dc_last_seen)
    wl = _sr("work_loads", work_loads)

    streamer = get_streamer_fn(base_index)
    file_id = await streamer.get_file_properties(chat_id=chat_id, message_id=msg_id)

    if (
        request.method == "HEAD"
        or not getattr(tg, "SMART_ROUTING_ENABLED", True)
        or not getattr(tg, "SMART_ROUTING_PROBE_ENABLED", True)
        or len(clients) <= 1
    ):
        await streamer._get_media_session(file_id)
        return base_index, streamer, file_id, []

    probe_size = int(getattr(tg, "SMART_ROUTING_PROBE_BYTES", 32768) or 32768)
    probe_timeout = float(getattr(tg, "SMART_ROUTING_PROBE_TIMEOUT_SEC", 4.0) or 4.0)
    candidates = candidates_fn(target_dc or getattr(file_id, "dc_id", 0), base_index)

    async def _probe(idx: int) -> dict:
        candidate_streamer = get_streamer_fn(idx)
        result = await candidate_streamer.probe_file(
            chat_id=chat_id,
            message_id=msg_id,
            offset=probe_offset,
            limit=probe_size,
            timeout=probe_timeout,
        )
        if not result.get("ok"):
            record_fail_fn(
                idx,
                target_dc,
                result.get("error") or "probe_failed",
                stream_id=None,
                offset=probe_offset,
                attempt=1,
            )
        return result

    probe_results = await asyncio.gather(*[_probe(idx) for idx in candidates], return_exceptions=True)
    clean_results = []
    for idx, result in zip(candidates, probe_results):
        if isinstance(result, Exception):
            record_fail_fn(
                idx,
                target_dc,
                f"probe_exception:{type(result).__name__}",
                stream_id=None,
                offset=probe_offset,
                attempt=1,
            )
            clean_results.append({"client_index": idx, "ok": False, "error": str(result)})
        else:
            clean_results.append(result)

    ok_results = [r for r in clean_results if r.get("ok") and r.get("file_id") is not None]
    if not ok_results:
        LOGGER.warning("Smart routing probe found no usable helper for msg=%s dc=%s", msg_id, target_dc)
        await streamer._get_media_session(file_id)
        return base_index, streamer, file_id, clean_results

    # A successful probe is itself proof the (client, DC) route works, so stamp
    # every probed helper as recently-seen. Without this the trust window only
    # knows about the client that actually streamed chunks, which is rarely the
    # base client picked on the next open — so repeat opens kept re-probing.
    now = _sr("time", time).time()
    for r in ok_results:
        try:
            last_seen_map[(int(r["client_index"]), int(target_dc or 0))] = now
        except Exception:
            pass

    best = min(
        ok_results,
        key=lambda r: (
            float(r.get("ttfb_sec") or 999.0),
            -float(r.get("mbps") or 0.0),
            wl.get(int(r.get("client_index")), 0),
        ),
    )
    best_index = int(best["client_index"])
    best_streamer = get_streamer_fn(best_index)
    LOGGER.info(
        "Smart routing selected client=%s target_dc=%s ttfb=%.3fs probe_mibps=%.3f candidates=%s",
        best_index,
        best.get("target_dc") or target_dc,
        float(best.get("ttfb_sec") or 0.0),
        float(best.get("mbps") or 0.0),
        [
            {
                "client": r.get("client_index"),
                "ok": r.get("ok"),
                "ttfb": round(float(r.get("ttfb_sec") or 0.0), 3) if r.get("ttfb_sec") else None,
                "mibps": round(float(r.get("mbps") or 0.0), 3) if r.get("mbps") else None,
            }
            for r in clean_results
        ],
    )
    return best_index, best_streamer, best["file_id"], clean_results


async def decay_client_failures() -> None:
    """Every 5 minutes reduce each client's failure count by 1 (floor 0).

    This lets bots self-recover after a temporary DC issue without manual
    intervention.  The coroutine is started once as a background task on
    first import.
    """
    while True:
        await asyncio.sleep(300)  # 5 minutes
        failures = _sr("client_failures", client_failures)
        cooldowns = _sr("client_cooldowns", client_cooldowns)
        dc_cooldowns = _sr("client_dc_cooldowns", client_dc_cooldowns)
        for k in list(failures):
            if failures.get(k, 0) > 0:
                failures[k] = max(0, failures[k] - 1)
                LOGGER.debug("Failure decay: client %s failures → %s", k, failures[k])
        now = _sr("time", time).time()
        # Leave recently expired cooldown markers intact for one grace window
        # so soft recovery probes can still detect and probe them before cleanup.
        expiry_grace_sec = 600.0
        for k in list(cooldowns):
            until = float(cooldowns.get(k) or 0.0)
            if until <= now and (now - until) > expiry_grace_sec:
                cooldowns.pop(k, None)
        for k in list(dc_cooldowns):
            until = float(dc_cooldowns.get(k) or 0.0)
            if until <= now and (now - until) > expiry_grace_sec:
                dc_cooldowns.pop(k, None)


def get_mem_available_mb() -> int | None:
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(int(line.split()[1]) / 1024)
    except Exception:
        return None
    return None


def count_active_telegram_streams() -> int:
    active_streams = _sr("ACTIVE_STREAMS", ACTIVE_STREAMS)
    return sum(1 for info in active_streams.values() if info.get("status", "active") == "active")


def get_configured_stream_concurrency() -> tuple[int, int]:
    """Return (prefetch, parallelism) from env-backed Telegram config."""
    tg = _sr("Telegram", Telegram)
    prefetch = max(1, int(getattr(tg, "PRE_FETCH", 1) or 1))
    parallelism = max(1, int(getattr(tg, "PARALLEL", 1) or 1))
    return prefetch, parallelism


def select_telegram_chunk_size(range_header: str | None, start: int = 0, req_length: int | None = None) -> int:
    """Use smaller chunks for probe/seek requests and 1 MB for full streams."""
    tg = _sr("Telegram", Telegram)
    if range_header:
        ramp_up_kb = max(64, int(getattr(tg, "STREAM_RAMP_UP_CHUNK_KB", 256) or 256))
        if start == 0 and req_length is not None and req_length <= ramp_up_kb * 1024:
            return ramp_up_kb * 1024
        return 512 * 1024
    return ByteStreamer.CHUNK_SIZE


def choose_effective_prefetch(
    configured_prefetch: int,
    configured_parallelism: int,
    *,
    file_size: int,
    request_length: int,
    active_streams: int,
    mem_available_mb: int | None,
) -> tuple[int, int, str]:
    tg = _sr("Telegram", Telegram)
    prefetch = max(1, int(configured_prefetch or 1))
    parallelism = max(1, int(configured_parallelism or 1))

    if not getattr(tg, "ADAPTIVE_PREFETCH_ENABLED", True):
        return prefetch, parallelism, "disabled"

    low_mem_limit = int(getattr(tg, "ADAPTIVE_PREFETCH_LOW_MEM_MB", 150) or 150)
    multi_limit = int(getattr(tg, "ADAPTIVE_PREFETCH_MULTI_STREAM_THRESHOLD", 2) or 2)
    small_req = int(getattr(tg, "ADAPTIVE_PREFETCH_SMALL_REQUEST_BYTES", 16 * 1024 * 1024) or 16 * 1024 * 1024)
    small_file = int(getattr(tg, "ADAPTIVE_PREFETCH_SMALL_FILE_BYTES", 64 * 1024 * 1024) or 64 * 1024 * 1024)

    if mem_available_mb is not None and mem_available_mb < low_mem_limit:
        return min(prefetch, 1), min(parallelism, 1), f"low_mem:{mem_available_mb}mb"

    if request_length <= small_req or file_size <= small_file:
        return min(prefetch, 1), min(parallelism, 1), "small_request"

    if active_streams >= multi_limit:
        return min(prefetch, 2), min(parallelism, 2), f"multi_stream:{active_streams}"

    return prefetch, parallelism, "healthy"


def _dc_feed_capacity_bps(target_dc: int) -> Optional[float]:
    """Best measured sustained feed speed (bytes/sec) for a DC, else global best."""
    dc_mbps = _sr("client_dc_avg_mbps", client_dc_avg_mbps)
    g_mbps = _sr("client_avg_mbps", client_avg_mbps)
    try:
        best: Optional[float] = None
        for (_idx, dc), mbps in dc_mbps.items():
            if int(dc) == int(target_dc) and mbps and mbps > 0:
                best = max(best or 0.0, float(mbps))
        if best is None:
            vals = [float(v) for v in g_mbps.values() if v and v > 0]
            best = max(vals) if vals else None
        if best is None or best <= 0:
            return None
        return best * 1024 * 1024
    except Exception:
        return None

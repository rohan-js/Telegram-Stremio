from __future__ import annotations

import asyncio
import gzip
import json
import os
import shutil
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from Backend.config import Telegram
from Backend.helper.beta_access import beta_enabled, invited_user_ids
from Backend.helper.encrypt import decode_string
from Backend.helper.host_outbound import get_vps_outbound_summary
from Backend.helper.nginx_egress import get_nginx_egress_summary
from Backend.helper.warp_control import get_warp_status
from Backend.logger import LOGGER

BACKGROUND_JOB_LOCK = asyncio.Lock()


def _json_default(value: Any):
    try:
        return value.isoformat()
    except Exception:
        return str(value)


def _meminfo() -> dict:
    result = {"available_mb": None, "total_mb": None, "swap_free_mb": None, "swap_total_mb": None}
    try:
        values = {}
        with open("/proc/meminfo", "r", encoding="utf-8") as fh:
            for line in fh:
                key, raw = line.split(":", 1)
                values[key] = int(raw.strip().split()[0]) // 1024
        result.update(
            {
                "available_mb": values.get("MemAvailable"),
                "total_mb": values.get("MemTotal"),
                "swap_free_mb": values.get("SwapFree"),
                "swap_total_mb": values.get("SwapTotal"),
            }
        )
    except Exception:
        pass
    return result


def _diskinfo(path: str = ".") -> dict:
    try:
        usage = shutil.disk_usage(path)
        return {
            "total_gb": round(usage.total / 1024 ** 3, 2),
            "free_gb": round(usage.free / 1024 ** 3, 2),
            "used_percent": round((usage.used / usage.total) * 100, 2) if usage.total else 0,
        }
    except Exception:
        return {"total_gb": None, "free_gb": None, "used_percent": None}


async def _collect_quality_refs(items: Any, live_refs: set[tuple[int, int]]) -> None:
    if not isinstance(items, list):
        return
    for q in items:
        if not isinstance(q, dict):
            continue
        encoded_id = q.get("id")
        if encoded_id:
            try:
                ref = await decode_string(encoded_id)
                if isinstance(ref, dict) and ref.get("chat_id") is not None and ref.get("msg_id") is not None:
                    live_refs.add((int(ref["chat_id"]), int(ref["msg_id"])))
            except Exception:
                pass
        for part in q.get("parts") or []:
            if isinstance(part, dict) and part.get("chat_id") is not None and part.get("msg_id") is not None:
                try:
                    live_refs.add((int(part["chat_id"]), int(part["msg_id"])))
                except Exception:
                    pass


async def orphan_cleanup(db) -> dict[str, int]:
    """Prune orphaned tracking[media_indexes] and tracking[subtitles] docs."""
    dbs = getattr(db, "dbs", None) or {}
    tracking = dbs.get("tracking")
    if tracking is None:
        return {"media_indexes": 0, "subtitles": 0}
    storage_keys = sorted(k for k in dbs if k.startswith("storage_"))
    if not storage_keys:
        return {"media_indexes": 0, "subtitles": 0}

    live_refs: set[tuple[int, int]] = set()
    live_imdb_ids: set[str] = set()

    for db_key in storage_keys:
        store = dbs[db_key]
        try:
            async for doc in store["movie"].find({}, {"_id": 0, "imdb_id": 1, "telegram": 1}):
                imdb_id = doc.get("imdb_id")
                if imdb_id:
                    live_imdb_ids.add(str(imdb_id))
                await _collect_quality_refs(doc.get("telegram"), live_refs)
        except Exception as exc:
            LOGGER.debug("orphan_cleanup movie scan skipped for %s: %s", db_key, exc)

        try:
            async for doc in store["tv"].find({}, {"_id": 0, "imdb_id": 1, "seasons.episodes.telegram": 1}):
                imdb_id = doc.get("imdb_id")
                if imdb_id:
                    live_imdb_ids.add(str(imdb_id))
                for season in doc.get("seasons") or []:
                    if not isinstance(season, dict):
                        continue
                    for ep in season.get("episodes") or []:
                        if isinstance(ep, dict):
                            await _collect_quality_refs(ep.get("telegram"), live_refs)
        except Exception as exc:
            LOGGER.debug("orphan_cleanup tv scan skipped for %s: %s", db_key, exc)

    deleted_indexes = 0
    try:
        orphaned_index_ids: list[Any] = []
        async for doc in tracking["media_indexes"].find({}, {"_id": 1}):
            raw_id = doc.get("_id")
            if raw_id is None:
                continue
            parts = str(raw_id).split(":", 1)
            if len(parts) == 2:
                try:
                    key: tuple[int, int] | None = (int(parts[0]), int(parts[1]))
                except ValueError:
                    key = None
            else:
                key = None
            if key is None or key not in live_refs:
                orphaned_index_ids.append(raw_id)
        for i in range(0, len(orphaned_index_ids), 500):
            batch = orphaned_index_ids[i:i + 500]
            res = await tracking["media_indexes"].delete_many({"_id": {"$in": batch}})
            deleted_indexes += int(getattr(res, "deleted_count", 0) or 0)
    except Exception as exc:
        LOGGER.debug("orphan_cleanup media_indexes skipped: %s", exc)

    deleted_subtitles = 0
    try:
        orphaned_sub_ids: list[Any] = []
        async for doc in tracking["subtitles"].find({}, {"_id": 1, "imdb_id": 1}):
            imdb_id = doc.get("imdb_id")
            if not imdb_id or str(imdb_id) not in live_imdb_ids:
                if "_id" in doc:
                    orphaned_sub_ids.append(doc["_id"])
        for i in range(0, len(orphaned_sub_ids), 500):
            batch = orphaned_sub_ids[i:i + 500]
            res = await tracking["subtitles"].delete_many({"_id": {"$in": batch}})
            deleted_subtitles += int(getattr(res, "deleted_count", 0) or 0)
    except Exception as exc:
        LOGGER.debug("orphan_cleanup subtitles skipped: %s", exc)

    return {"media_indexes": deleted_indexes, "subtitles": deleted_subtitles}


async def cleanup_old_diagnostics(db) -> dict:
    now = datetime.utcnow()
    stream_days = max(1, int(getattr(Telegram, "STREAM_LOG_RETENTION_DAYS", 30) or 30))
    billing_days = max(1, int(getattr(Telegram, "BILLING_LOG_RETENTION_DAYS", 180) or 180))
    deleted = {}
    try:
        result = await db.dbs["tracking"]["stream_analytics"].delete_many(
            {"logged_at": {"$lt": now - timedelta(days=stream_days)}}
        )
        deleted["stream_analytics"] = result.deleted_count
    except Exception as exc:
        LOGGER.debug("stream_analytics cleanup skipped: %s", exc)
    try:
        result = await db.dbs["tracking"]["watch_link_requests"].delete_many(
            {"clicked_at": {"$lt": now - timedelta(days=stream_days)}}
        )
        deleted["watch_link_requests"] = result.deleted_count
    except Exception as exc:
        LOGGER.debug("watch request cleanup skipped: %s", exc)
    try:
        result = await db.dbs["tracking"]["payment_audit"].delete_many(
            {"created_at": {"$lt": now - timedelta(days=billing_days)}}
        )
        deleted["payment_audit"] = result.deleted_count
    except Exception:
        pass
    try:
        orphans = await orphan_cleanup(db)
        deleted["orphan_media_indexes"] = orphans.get("media_indexes", 0)
        deleted["orphan_subtitles"] = orphans.get("subtitles", 0)
    except Exception as exc:
        LOGGER.debug("orphan_cleanup skipped: %s", exc)
    return deleted


async def create_tracking_backup(db, *, reason: str = "scheduled") -> dict:
    if not getattr(Telegram, "BACKUP_ENABLED", True):
        return {"ok": False, "message": "Backups disabled"}
    backup_dir = Path(getattr(Telegram, "BACKUP_DIR", "backups/production") or "backups/production")
    backup_dir.mkdir(parents=True, exist_ok=True)
    started_at = datetime.utcnow()
    stamp = started_at.strftime("%Y%m%d_%H%M%S")
    archive_path = backup_dir / f"production_{stamp}.jsonl.gz"
    tmp_path = backup_dir / f"production_{stamp}.jsonl.gz.tmp"
    collection_counts: dict[str, int] = {}
    database_counts: dict[str, dict[str, int]] = {}
    dbs = getattr(db, "dbs", None) or {}
    db_names = (["tracking"] if "tracking" in dbs else []) + sorted(
        k for k in dbs if k.startswith("storage_")
    )
    seen_db_ids: set[int] = set()
    seen_collections: set[tuple[str, str]] = set()
    try:
        with gzip.open(tmp_path, "wt", encoding="utf-8") as fh:
            for db_name in db_names:
                store = dbs[db_name]
                if id(store) in seen_db_ids:
                    LOGGER.debug("Skipping duplicate backup database alias %s (same db object)", db_name)
                    continue
                seen_db_ids.add(id(store))
                real_db_name = getattr(store, "name", None)
                if not isinstance(real_db_name, str) or not real_db_name:
                    real_db_name = None
                names = await store.list_collection_names()
                db_coll_counts: dict[str, int] = {}
                for name in sorted(names):
                    if real_db_name is not None:
                        dedupe_key = (real_db_name, name)
                        if dedupe_key in seen_collections:
                            LOGGER.debug(
                                "Skipping duplicate backup collection %s.%s (physical %s.%s already dumped)",
                                db_name,
                                name,
                                real_db_name,
                                name,
                            )
                            continue
                        seen_collections.add(dedupe_key)
                    count = 0
                    query = {"_id": {"$ne": "user_session"}} if (db_name == "tracking" and name == "state") else {}
                    async for doc in store[name].find(query):
                        payload = {"database": db_name, "collection": name, "document": doc}
                        fh.write(json.dumps(payload, default=_json_default, ensure_ascii=False) + "\n")
                        count += 1
                    db_coll_counts[name] = count
                    collection_counts[f"{db_name}.{name}"] = count
                database_counts[db_name] = db_coll_counts
        os.chmod(tmp_path, 0o600)
        verified_docs = 0
        with gzip.open(tmp_path, "rt", encoding="utf-8") as vf:
            for line in vf:
                if not line.strip():
                    continue
                json.loads(line)
                verified_docs += 1
        if verified_docs <= 0:
            raise ValueError("Backup verification failed: archive contains 0 documents")
        os.replace(tmp_path, archive_path)
        finished_at = datetime.utcnow()
        size_bytes = archive_path.stat().st_size
        status = {
            "ok": True,
            "reason": reason,
            "path": str(archive_path),
            "collections": collection_counts,
            "databases": database_counts,
            "verified_docs": verified_docs,
            "started_at": started_at,
            "finished_at": finished_at,
            "size_bytes": size_bytes,
        }
        retention = int(getattr(Telegram, "BACKUP_RETENTION_COUNT", 14) or 14)
        if status["ok"] is True and size_bytes > 0 and retention > 0:
            archives = sorted(
                backup_dir.glob("*.jsonl.gz"),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )
            for old_archive in archives[retention:]:
                try:
                    old_archive.unlink()
                except Exception as exc:
                    LOGGER.debug("Backup retention unlink skipped for %s: %s", old_archive, exc)
        if "tracking" in dbs:
            await dbs["tracking"]["state"].update_one(
                {"_id": "production_backup_status"},
                {"$set": status},
                upsert=True,
            )
        return status
    except Exception as exc:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except Exception:
            pass
        status = {
            "ok": False,
            "reason": reason,
            "path": str(archive_path),
            "started_at": started_at,
            "finished_at": datetime.utcnow(),
            "error": str(exc),
        }
        if "tracking" in dbs:
            await dbs["tracking"]["state"].update_one(
                {"_id": "production_backup_status"},
                {"$set": status},
                upsert=True,
            )
        try:
            from Backend.helper.owner_alerts import schedule_owner_alert

            schedule_owner_alert(
                f"🔴 Production backup FAILED ({reason}): {exc}",
                key="backup-failed",
                cooldown_sec=6 * 60 * 60,
            )
        except Exception:
            pass
        LOGGER.exception("Tracking backup failed")
        return status


async def get_backup_status(db) -> dict:
    try:
        doc = await db.dbs["tracking"]["state"].find_one({"_id": "production_backup_status"}) or {}
        doc.pop("_id", None)
        return doc
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


async def start_backup_loop(db) -> None:
    if not getattr(Telegram, "BACKUP_ENABLED", True):
        LOGGER.info("Production backup loop disabled.")
        return
    interval = max(1, int(getattr(Telegram, "BACKUP_INTERVAL_HOURS", 24) or 24)) * 3600
    await asyncio.sleep(300)
    while True:
        try:
            async with BACKGROUND_JOB_LOCK:
                await cleanup_old_diagnostics(db)
                await create_tracking_backup(db, reason="scheduled")
        except asyncio.CancelledError:
            break
        except Exception:
            LOGGER.exception("Production backup loop failed")
        await asyncio.sleep(interval)


async def get_launch_readiness(db) -> dict:
    from Backend.helper.custom_dl import ACTIVE_STREAMS

    tokens = await db.get_all_api_tokens()
    active_streams = [
        info for info in ACTIVE_STREAMS.values()
        if info.get("status", "active") == "active"
    ]
    backup = await get_backup_status(db)
    backup_ok = bool(backup.get("ok"))
    backup_fresh = False
    backup_age_hours = None
    if backup_ok:
        raw_finished = backup.get("finished_at")
        finished_dt = None
        if isinstance(raw_finished, datetime):
            finished_dt = raw_finished
        elif isinstance(raw_finished, str) and raw_finished:
            try:
                finished_dt = datetime.fromisoformat(raw_finished.replace("Z", "+00:00")).replace(tzinfo=None)
            except Exception:
                finished_dt = None
        if finished_dt is not None:
            age_sec = max(0.0, (datetime.utcnow() - finished_dt).total_seconds())
            backup_age_hours = round(age_sec / 3600.0, 2)
            backup_fresh = age_sec <= 48 * 3600
    disk = _diskinfo(".")
    mem = _meminfo()
    checks = {
        "subscription_enabled": bool(Telegram.SUBSCRIPTION),
        "shared_default_token_configured": bool(Telegram.DEFAULT_ADDON_TOKEN),
        "public_beta_enabled": beta_enabled(),
        "invite_only": bool(getattr(Telegram, "BETA_INVITE_ONLY", True)),
        "invited_users": len(invited_user_ids()),
        "api_tokens": len(tokens),
        "active_streams": len(active_streams),
        "global_stream_limit": int(getattr(Telegram, "MAX_ACTIVE_STREAMS_GLOBAL", 4) or 4),
        "backup_ok": backup_ok,
        "backup_fresh": backup_fresh,
        "backup_age_hours": backup_age_hours,
        "memory_available_mb": mem.get("available_mb"),
        "swap_free_mb": mem.get("swap_free_mb"),
        "disk_free_gb": disk.get("free_gb"),
        "warp": get_warp_status(),
        "egress": get_nginx_egress_summary(),
        "vps_outbound": await get_vps_outbound_summary(db),
    }
    warnings = []
    if not checks["subscription_enabled"]:
        warnings.append("Subscription mode is disabled.")
    if checks["shared_default_token_configured"]:
        warnings.append("DEFAULT_ADDON_TOKEN is configured; avoid sharing it for paid beta.")
    if not checks["backup_ok"]:
        warnings.append("No successful production backup recorded.")
    elif not checks["backup_fresh"]:
        warnings.append("Production backup is stale (> 48h old).")
    if mem.get("available_mb") is not None and mem["available_mb"] < 150:
        warnings.append("Available memory is low.")
    if disk.get("free_gb") is not None and disk["free_gb"] < 5:
        warnings.append("Disk free space is low.")
    return {
        "status": "ready" if not warnings else "needs_attention",
        "checks": checks,
        "warnings": warnings,
        "backup": backup,
        "generated_at": datetime.utcnow(),
    }


# -------------------------------
# Ops watch loop — disk + TLS + memory/load owner alerts
# -------------------------------

_OPS_TLS_INTERVAL_SEC = 6 * 60 * 60
_OPS_DISK_MIN_FREE_GB = 10.0
_OPS_DISK_MIN_FREE_PCT = 15.0
_OPS_TLS_WARN_DAYS = 14

#: Stable public endpoints for the egress reachability probe (run from
#: inside the WARP namespace — the app shares wgcf_kernel's netns).
_TELEGRAM_PROBE_ENDPOINTS = (
    ("149.154.167.91", 443),  # Telegram DC4
    ("91.108.56.130", 443),   # Telegram DC5
)


def _ops_watch_interval_sec() -> int:
    try:
        minutes = int(getattr(Telegram, "OPS_WATCH_INTERVAL_MIN", 5) or 5)
    except Exception:
        minutes = 5
    return max(1, minutes) * 60


def _loadavg_1m() -> float | None:
    """1-minute load average (None if /proc/loadavg uncheckable)."""
    try:
        with open("/proc/loadavg", "r", encoding="utf-8") as fh:
            return float(fh.read().split()[0])
    except Exception:
        return None


_STEAL_LAST: tuple[int, int] | None = None


def _steal_percent(path: str = "/proc/stat") -> float | None:
    """Hypervisor CPU steal % since the previous call (None on first call).

    The Sep-23 15:40 near-miss measured 43% steal: E2.1.Micro burst
    throttling hands the core to other tenants and no on-box fix exists,
    so chronic steal is the early signal that the shape itself is the
    bottleneck (A1.Flex is the only cure).
    """
    global _STEAL_LAST
    try:
        with open(path, "r", encoding="utf-8") as fh:
            fields = fh.readline().split()[1:]
        total = sum(int(value) for value in fields)
        steal = int(fields[7])
    except Exception:
        return None
    if _STEAL_LAST is None or total <= _STEAL_LAST[1]:
        _STEAL_LAST = (steal, total)
        return None
    delta_total = total - _STEAL_LAST[1]
    delta_steal = steal - _STEAL_LAST[0]
    _STEAL_LAST = (steal, total)
    if delta_total <= 0:
        return None
    return round(100.0 * delta_steal / delta_total, 1)


async def _check_load_memory() -> None:
    """Freeze early-warning: memory starvation + CPU saturation alerts.

    Sep-15 and Sep-23 instance freezes were userland CPU starvation with
    zero warnings sent — this check fires while a deploy-free fix (shed
    streams) is still possible.
    """
    from Backend.helper.owner_alerts import schedule_owner_alert

    warn_mb = int(getattr(Telegram, "OPS_MEM_WARN_MB", 200) or 200)
    crit_mb = int(getattr(Telegram, "OPS_MEM_CRIT_MB", 120) or 120)
    load_warn = float(getattr(Telegram, "OPS_LOAD_WARN", 2.0) or 2.0)

    available = _meminfo().get("available_mb")
    if available is not None:
        if available < crit_mb:
            schedule_owner_alert(
                f"🔴 CRITICAL memory: MemAvailable {available} MB (< {crit_mb} MB) — starvation risk",
                key="mem-critical",
                cooldown_sec=10 * 60,
            )
        elif available < warn_mb:
            schedule_owner_alert(
                f"⚠️ Memory low: MemAvailable {available} MB (< {warn_mb} MB)",
                key="mem-warn",
                cooldown_sec=30 * 60,
            )

    load1 = _loadavg_1m()
    if load1 is not None and load1 > load_warn:
        schedule_owner_alert(
            f"⚠️ High load: 1-min load {load1:.2f} (> {load_warn}) — CPU starvation risk",
            key="load-high",
            cooldown_sec=30 * 60,
        )

    steal_pct = _steal_percent()
    steal_warn = float(getattr(Telegram, "OPS_STEAL_WARN_PCT", 20.0) or 20.0)
    if steal_pct is not None and steal_pct > steal_warn:
        schedule_owner_alert(
            f"🕵️ Hypervisor steal {steal_pct:.0f}% (> {steal_warn:.0f}%) — Oracle is throttling the VM "
            "(burst limit / noisy neighbors). Nothing on-box can stop it; if chronic, A1.Flex is the cure",
            key="cpu-steal",
            cooldown_sec=6 * 60 * 60,
        )


async def _check_disk_paths() -> None:
    from Backend.helper.owner_alerts import schedule_owner_alert

    paths = {
        "/": "root",
        str(Telegram.TORRENT_DOWNLOAD_ROOT or "/downloads"): "downloads",
        "/app/cache": "cache",
        "/app/backups": "backups",
    }
    for path, label in paths.items():
        info = _diskinfo(path)
        free_gb = info.get("free_gb")
        used_pct = info.get("used_percent")
        if free_gb is None:
            continue
        low_gb = float(free_gb) < _OPS_DISK_MIN_FREE_GB
        low_pct = used_pct is not None and float(used_pct) > (100 - _OPS_DISK_MIN_FREE_PCT)
        if low_gb or low_pct:
            schedule_owner_alert(
                f"🔴 Disk low [{label}]: {free_gb} GB free ({used_pct}% used) at {path}",
                key=f"disk-low:{label}",
                cooldown_sec=6 * 60 * 60,
            )


def _tls_expiry_days() -> float | None:
    """Days until our public TLS cert expires (None if uncheckable)."""
    import socket
    import ssl
    from urllib.parse import urlparse

    base = str(Telegram.BASE_URL or "").strip()
    if not base:
        return None
    try:
        host = urlparse(base).hostname
        if not host:
            return None
        ctx = ssl.create_default_context()
        with socket.create_connection((host, 443), timeout=10) as sock:
            with ctx.wrap_socket(sock, server_hostname=host) as tls:
                not_after = tls.getpeercert()["notAfter"]
        expires = datetime.strptime(not_after, "%b %d %H:%M:%S %Y %Z")
        return (expires - datetime.utcnow()).total_seconds() / 86400
    except Exception:
        return None


async def _check_tls_expiry() -> None:
    days = await asyncio.to_thread(_tls_expiry_days)
    if days is None:
        return
    if days < _OPS_TLS_WARN_DAYS:
        from Backend.helper.owner_alerts import schedule_owner_alert

        schedule_owner_alert(
            f"⚠️ TLS certificate expires in {days:.0f} day(s) — check certbot renewal.",
            key="cert-expiry",
            cooldown_sec=24 * 60 * 60,
        )


async def _tcp_connect_ok(host: str, port: int, timeout: float = 6.0) -> bool:
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=timeout)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        return True
    except Exception:
        return False


async def _check_telegram_reachability() -> None:
    """Light Telegram DC reachability probe from inside the WARP namespace.

    Total TCP failure to both well-known DC endpoints means egress is
    degraded (tunnel desync / routing) — the class behind the recurring
    slow-stream incidents. Alert-only by design: the documented manual
    recreate (AGENTS §11) stays stream-gated and operator-driven.
    """
    from Backend.helper.owner_alerts import schedule_owner_alert

    results = await asyncio.gather(
        *[_tcp_connect_ok(host, port) for host, port in _TELEGRAM_PROBE_ENDPOINTS],
        return_exceptions=True,
    )
    if any(result is True for result in results):
        return
    LOGGER.warning("Telegram DC reachability probe failed for all endpoints")
    schedule_owner_alert(
        "🟠 Telegram DC unreachable from the VPS (all probe endpoints failed) — egress/WARP degraded; playback may stall until it recovers. Manual tunnel recreate (stream-gated) is the known fix.",
        key="telegram-unreach",
        cooldown_sec=30 * 60,
    )


async def ops_watch_loop() -> None:
    """Background ops monitor.

    Memory/load are checked every 60 s (the 2026-10-18 collapse took ~90 s
    from healthy to frozen — a 5-min cadence can miss it entirely), disk
    every OPS_WATCH_INTERVAL_MIN, TLS every 6 h, and a light Telegram DC
    reachability probe every OPS_TELEGRAM_PROBE_MIN.
    """
    import time as _time

    interval = _ops_watch_interval_sec()
    try:
        probe_interval = max(300, int(getattr(Telegram, "OPS_TELEGRAM_PROBE_MIN", 15) or 15) * 60)
    except Exception:
        probe_interval = 15 * 60
    LOGGER.info(
        "Ops watch loop started (mem/load every 60s, disk every %dm, TLS every 6h, Telegram probe every %dm)",
        interval // 60,
        probe_interval // 60,
    )
    last_tls = 0.0
    last_disk = 0.0
    last_probe = 0.0
    while True:
        now_mono = _time.monotonic()
        try:
            await _check_load_memory()
        except Exception:
            pass
        if now_mono - last_disk >= interval:
            last_disk = now_mono
            try:
                await _check_disk_paths()
            except Exception:
                pass
        if now_mono - last_tls >= _OPS_TLS_INTERVAL_SEC:
            last_tls = now_mono
            try:
                await _check_tls_expiry()
            except Exception:
                pass
        if now_mono - last_probe >= probe_interval:
            last_probe = now_mono
            try:
                await _check_telegram_reachability()
            except Exception:
                pass
        await asyncio.sleep(60)


# -------------------------------
# Family Wrapped: daily rollup of stream_analytics into wrapped_monthly
# (immune to the raw-records TTL) + token stats for the /wrapped page
# -------------------------------

async def wrapped_rollup_yesterday(db) -> int:
    """Aggregate yesterday's stream records per token into wrapped_monthly.
    Returns the number of token-days written."""
    from datetime import timedelta

    tracking = db.dbs.get("tracking")
    if tracking is None:
        return 0
    analytics = tracking["stream_analytics"]
    wrapped = tracking["wrapped_monthly"]

    now = datetime.utcnow()
    day_start = (now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    day_end = day_start + timedelta(days=1)

    rows = await (await analytics.aggregate([
        {"$match": {"logged_at": {"$gte": day_start, "$lt": day_end}, "token": {"$exists": True, "$ne": None}}},
        {"$group": {
            "_id": "$token",
            "plays": {"$sum": 1},
            "total_bytes": {"$sum": "$total_bytes"},
            "seconds": {"$sum": "$duration_sec"},
            "titles": {"$addToSet": "$title"},
        }},
    ])).to_list(None)

    day_label = day_start.strftime("%Y-%m-%d")
    written = 0
    for row in rows:
        token = row["_id"]
        month_label = day_start.strftime("%Y-%m")
        titles = [t for t in (row.get("titles") or []) if t]
        top_title = max(set(titles), key=titles.count) if titles else ""
        await wrapped.update_one(
            {"_id": f"{token}:{month_label}"},
            {
                "$setOnInsert": {"token": token, "month": month_label},
                "$inc": {
                    "plays": int(row.get("plays") or 0),
                    "total_bytes": int(row.get("total_bytes") or 0),
                    "seconds": round(float(row.get("seconds") or 0), 1),
                    f"days.{day_label}.plays": int(row.get("plays") or 0),
                },
                "$addToSet": {"titles": {"$each": titles}},
                "$set": {f"days.{day_label}.top_title": top_title},
            },
            upsert=True,
        )
        written += 1
    return written


async def wrapped_rollup_loop(db) -> None:
    """Daily rollup so Wrapped numbers survive stream_analytics TTL expiry."""
    await asyncio.sleep(120)  # let the app finish booting
    while True:
        try:
            written = await wrapped_rollup_yesterday(db)
            if written:
                LOGGER.info(f"Wrapped rollup wrote {written} token-day(s).")
        except asyncio.CancelledError:
            break
        except Exception:
            LOGGER.exception("Wrapped rollup failed")
        await asyncio.sleep(24 * 3600)


# -------------------------------
# Viewer Insights daily digest (owner-only DM)
# -------------------------------

async def send_insights_digest(db) -> bool:
    """Build + DM yesterday's viewing summary; False when silent.

    Owner-only by construction — schedule_owner_alert() only ever messages
    Telegram.OWNER_ID (the owner).  Zero-activity days send nothing.
    """
    from datetime import datetime, timedelta

    from Backend.helper import insights_agg
    from Backend.helper.owner_alerts import schedule_owner_alert

    now = datetime.utcnow()
    day_start = datetime(now.year, now.month, now.day) - timedelta(days=1)
    day_end = day_start + timedelta(days=1)
    records = await db.fetch_insight_records(since=day_start, until=day_end, limit=5000)
    if not records:
        return False
    sessions = insights_agg.build_sessions(records)
    token_map = await db.get_token_user_map()
    message = insights_agg.digest_message(
        sessions, token_map, day_label=day_start.strftime("%d %b %Y")
    )
    if not message:
        return False
    schedule_owner_alert(message, key="insights-digest", cooldown_sec=20 * 3600)
    LOGGER.info(
        "Insights digest sent: %s play(s), %s viewer(s)",
        len(sessions),
        len({insights_agg.classify_identity(s, token_map)["key"] for s in sessions}),
    )
    return True


async def insights_digest_loop(db) -> None:
    """Daily owner DM once the clock passes INSIGHTS_DIGEST_HOUR_UTC."""
    from datetime import datetime

    if not bool(getattr(Telegram, "INSIGHTS_DIGEST_ENABLED", True)):
        LOGGER.info("Insights digest disabled via config.")
        return
    try:
        target_hour = max(0, min(23, int(getattr(Telegram, "INSIGHTS_DIGEST_HOUR_UTC", 3) or 3)))
    except Exception:
        target_hour = 3
    LOGGER.info(f"Viewer-insights digest loop started (daily at {target_hour}:00 UTC, owner-only).")
    await asyncio.sleep(180)  # let the app finish booting
    last_sent_date = None
    while True:
        try:
            now = datetime.utcnow()
            today = now.strftime("%Y-%m-%d")
            if now.hour >= target_hour and last_sent_date != today:
                last_sent_date = today
                await send_insights_digest(db)
        except asyncio.CancelledError:
            break
        except Exception:
            LOGGER.exception("Insights digest failed")
        await asyncio.sleep(600)

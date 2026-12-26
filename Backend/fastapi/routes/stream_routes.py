import base64
import ipaddress
import secrets
import mimetypes
import time
from typing import Dict, Optional
from pathlib import Path
from urllib.parse import quote

from fastapi import APIRouter, Request, HTTPException, Depends
from fastapi.responses import StreamingResponse, JSONResponse

from collections import deque

from Backend import db
from Backend.helper.encrypt import decode_string
from Backend.helper.analytics import client_ip_from, record_stream_start
from Backend.helper.insights import enrich_stream_meta, resolve_media_identity
from Backend.helper.exceptions import InvalidHash, FIleNotFound
from Backend.helper.pyro import get_file_ids
from Backend.helper.custom_dl import (
    ByteStreamer,
    _save_persisted_file_ref,
    ACTIVE_STREAMS,
    RECENT_STREAMS,
    TAIL_CACHE,
    prefetch_file_tail,
    HEAD_CACHE,
    prefetch_stream_head,
    SEEK_CACHE,
    prefetch_seek_window,
    client_dc_avg_mbps,
    client_dc_ttfb_sec,
    client_dc_last_seen,
    smart_client_score,
    get_client_cooldown_state,
    is_client_cooled_down,
    record_route_failure,
)
from Backend.helper.virtual_dl import resolve_virtual_parts, virtual_stream_generator
from Backend.helper.zip_stream import resolve_zip_entry
from Backend.helper.disk_cache import (
    disk_cache_enabled,
    cache_abspath,
    cache_root_dir,
    is_complete_cache_file,
    touch_cache_file,
    nginx_accel_enabled,
    nginx_accel_redirect_uri,
    first_cache_bytes,
    first_cache_enabled,
    first_cache_relpath,
    first_cache_abspath,
    is_complete_first_cache,
    get_first_cache_available_bytes,
    evict_lru,
)
from Backend.helper import media_index, spill_cache
from Backend.helper.torrent_downloads import (
    download_root_dir,
    guess_mime_type,
    nginx_download_redirect_uri,
    safe_download_file_path,
)
from Backend.pyrofork.bot import (
    StreamBot,
    USERBOT_CLIENT_INDEX,
    Userbot,
    work_loads,
    multi_clients,
    client_dc_map,
    client_failures,
    client_avg_mbps,
    client_cooldowns,
    client_dc_cooldowns,
)
from Backend.config import Telegram
from Backend.logger import LOGGER
from Backend.fastapi.security.tokens import enforce_playback_token, verify_token

try:
    from Backend.fastapi.security.tokens import verify_stream_signature_if_present as _verify_stream_signature_impl
except ImportError:
    _verify_stream_signature_impl = None


def verify_stream_signature_if_present(
    token: str,
    resource_id: str,
    exp: Optional[int] = None,
    sig: Optional[str] = None,
    kind: str = "dl",
) -> None:
    if _verify_stream_signature_impl is not None:
        _verify_stream_signature_impl(kind, token, resource_id, exp=exp, sig=sig)
import asyncio
from pyrogram.file_id import FileId

from .streaming import (
    SUBTITLE_MIME_BY_EXTENSION,
    VIDEO_MIME_BY_EXTENSION,
    _FIRST_FILL_DEADLINE_SEC,
    _FIRST_FILL_MAX_CONCURRENT,
    _FIRST_FILL_MIN_CAP_BPS,
    _THUMB_CACHE_MAX,
    _THUMB_CACHE_TTL,
    _TITLE_CACHE,
    _TITLE_CACHE_MAX,
    _TITLE_CACHE_TTL,
    _client_route_trusted,
    _content_disposition,
    _dc_feed_capacity_bps,
    _fill_first_cache_head,
    _fills_active,
    _first_fill_inflight,
    _lookup_title,
    _prune_thumb_cache,
    _prune_title_cache,
    _read_virtual_range,
    _streamer_by_client,
    _thumb_cache,
    _title_cache,
    _zip_media_streamer,
    choose_effective_prefetch,
    choose_smart_client,
    count_active_telegram_streams,
    decay_client_failures,
    downloaded_torrent_stream_handler,
    get_configured_stream_concurrency,
    get_mem_available_mb,
    get_streamer,
    make_json_safe,
    parse_range_header,
    rank_pool_extras,
    resolve_video_mime_type,
    select_best_client,
    select_probe_candidates,
    select_telegram_chunk_size,
    should_probe_request,
    stream_file_range_with_usage,
    subtitle_handler,
    subtitle_mime_type,
    thumb_handler,
    track_usage_from_stats,
)

router = APIRouter(tags=["Streaming"])
router.add_api_route("/sub/{token}/{id}/{name}", subtitle_handler, methods=["GET"])
router.add_api_route("/downloaded/{token}/{id}/{name}", downloaded_torrent_stream_handler, methods=["GET", "HEAD"])
router.add_api_route("/thumb/{id}", thumb_handler, methods=["GET"])


@router.get("/dl/{token}/{id}/{name}")
@router.head("/dl/{token}/{id}/{name}")
async def stream_handler(
    request: Request,
    token: str,
    id: str,
    name: str,
    exp: Optional[int] = None,
    sig: Optional[str] = None,
    token_data: dict = Depends(verify_token),
):
    enforce_playback_token(token_data)
    verify_stream_signature_if_present(token, id, exp=exp, sig=sig)
    asyncio.create_task(record_stream_start(
        token,
        token_data.get("name") or "Unknown",
        client_ip_from(request),
        request.headers.get("user-agent"),
    ))
    decoded = await decode_string(id)
    if decoded.get("zip"):
        if decoded.get("global"):
            return await global_zip_media_streamer(
                request=request,
                parts_payload=decoded["parts"],
                token=token,
                token_data=token_data,
                stream_id_hash=id,
            )
        return await db_zip_media_streamer(
            request=request,
            parts_payload=decoded["parts"],
            token=token,
            token_data=token_data,
            stream_id_hash=id,
        )
    if decoded.get("parts"):
        return await virtual_media_streamer(
            request=request,
            parts_payload=decoded["parts"],
            token=token,
            token_data=token_data,
            stream_id_hash=id,
        )

    msg_id = decoded.get("msg_id")
    if not msg_id:
        raise HTTPException(status_code=400, detail="Missing id")

    if decoded.get("global"):
        if Userbot is None:
            raise HTTPException(status_code=503, detail="Global Search userbot is not configured")
        chat_id = int(decoded["chat_id"])
        message = await asyncio.wait_for(Userbot.get_messages(chat_id, int(msg_id)), timeout=8.0)
        source_type = "global_search"
        forced_client_index = USERBOT_CLIENT_INDEX
        file = message.video or message.document
        if not file:
            raise HTTPException(status_code=404, detail="No media found")
        secure_hash = file.file_unique_id[:6]
        try:
            target_dc = FileId.decode(file.file_id).dc_id
        except Exception:
            target_dc = None
    else:
        chat_id = int(f"-100{decoded['chat_id']}")
        source_type = "telegram"
        forced_client_index = None
        base_streamer = get_streamer(0)
        file_id = await asyncio.wait_for(base_streamer.get_file_properties(chat_id=chat_id, message_id=int(msg_id)), timeout=8.0)
        secure_hash = getattr(file_id, "unique_id", "")[:6]
        target_dc = getattr(file_id, "dc_id", None)

    return await media_streamer(
        request=request,
        chat_id=chat_id,
        msg_id=int(msg_id),
        secure_hash=secure_hash,
        token=token,
        token_data=token_data,
        stream_id_hash=id,
        target_dc=target_dc,
        forced_client_index=forced_client_index,
        source_type=source_type,
    )

async def virtual_media_streamer(
    request: Request,
    parts_payload: list,
    token: str,
    token_data: dict = None,
    stream_id_hash: str = None,
):
    base_index = select_best_client(0)
    streamer = get_streamer(base_index)
    parts, file_size = await resolve_virtual_parts(parts_payload, streamer)
    if not parts or file_size <= 0:
        raise HTTPException(status_code=404, detail="Split media parts not found")

    range_header = request.headers.get("Range", "")
    start, end = parse_range_header(range_header, file_size)
    req_length = end - start + 1
    chunk_size = select_telegram_chunk_size(range_header)

    first_file_id = parts[0]["file_id"]
    target_dc = int(getattr(first_file_id, "dc_id", 0) or 0)
    index = select_best_client(target_dc)
    streamer = get_streamer(index)

    file_name = first_file_id.file_name or f"{secrets.token_hex(4)}.bin"
    mime_type = resolve_video_mime_type(file_name, first_file_id.mime_type)
    if "." not in file_name and "/" in mime_type:
        file_name = f"{file_name}.{mime_type.split('/')[1]}"

    from urllib.parse import unquote

    stream_id = secrets.token_hex(8)
    decoded_name = unquote(request.path_params.get("name", ""))
    final_title = await _lookup_title(stream_id_hash, decoded_name)

    configured_prefetch, configured_parallelism = get_configured_stream_concurrency()
    active_streams = count_active_telegram_streams()
    mem_available_mb = get_mem_available_mb()
    prefetch_count, parallelism, prefetch_reason = choose_effective_prefetch(
        configured_prefetch,
        configured_parallelism,
        file_size=file_size,
        request_length=req_length,
        active_streams=active_streams,
        mem_available_mb=mem_available_mb,
    )

    meta = {
        "request_path": str(request.url.path),
        "request_range": range_header or None,
        "request_start": start,
        "request_end": end,
        "request_length": req_length,
        "client_host": request.client.host if request.client else None,
        "user_agent": request.headers.get("user-agent"),
        "title": final_title,
        "filename": file_name,
        "source_type": "telegram_split",
        "token": token,
        "token_user_id": token_data.get("user_id") if token_data else None,
        "split_parts": len(parts),
        "user_name": token_data.get("name", "Unknown") if token_data else "Unknown",
        "adaptive_prefetch": {
            "configured_prefetch": configured_prefetch,
            "configured_parallelism": configured_parallelism,
            "effective_prefetch": prefetch_count,
            "effective_parallelism": parallelism,
            "reason": prefetch_reason,
            "active_streams": active_streams,
            "mem_available_mb": mem_available_mb,
        },
        "smart_routing": {
            "target_dc": target_dc,
            "selected_client": index,
            "probe_results": [],
        },
    }
    # Insights: viewer identity for this split/virtual stream (first part's origin).
    _first_part = (parts_payload[0] if parts_payload else {}) or {}
    enrich_stream_meta(
        meta,
        request=request,
        token=token,
        stream_id_hash=stream_id_hash,
        media_identity=await resolve_media_identity(
            _first_part.get("chat_id"), _first_part.get("msg_id")
        ),
    )

    from fastapi.responses import Response as PlainResponse

    headers = {
        "Content-Type": mime_type,
        "Content-Disposition": _content_disposition(file_name),
        "Accept-Ranges": "bytes",
        "Cache-Control": "public, max-age=3600",
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
    }
    if range_header:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
        status = 206
    else:
        status = 200

    if request.method == "HEAD":
        headers["Content-Length"] = str(req_length)
        return PlainResponse(status_code=status, headers=headers)

    body_gen = virtual_stream_generator(
        parts=parts,
        start=start,
        end=end,
        chunk_size=chunk_size,
        streamer=streamer,
        client_index=index,
        request=request,
        meta=meta,
        stream_id=stream_id,
        parallelism=parallelism,
        prefetch_count=prefetch_count,
    )

    asyncio.create_task(track_usage_from_stats(stream_id, token, token_data))
    return StreamingResponse(
        body_gen,
        headers=headers,
        status_code=status,
        media_type=mime_type,
    )

#----- ZIP split from Global Search (streamed via the Userbot session)
async def global_zip_media_streamer(request: Request, parts_payload: list, token: str, token_data: dict = None, stream_id_hash: str = None):
    if Userbot is None:
        raise HTTPException(status_code=503, detail="Global Search streaming is unavailable (no Userbot connected)")
    return await _zip_media_streamer(
        request, parts_payload, token, token_data, stream_id_hash,
        get_streamer(USERBOT_CLIENT_INDEX), USERBOT_CLIENT_INDEX, 1, 1,
    )


#----- ZIP split from the indexed library (streamed via the multi-bot pool)
async def db_zip_media_streamer(request: Request, parts_payload: list, token: str, token_data: dict = None, stream_id_hash: str = None):
    index = select_best_client(0)
    streamer = get_streamer(index)
    return await _zip_media_streamer(
        request, parts_payload, token, token_data, stream_id_hash,
        streamer, index, None, None,
    )

async def media_streamer(
    request: Request,
    chat_id: int,
    msg_id: int,
    secure_hash: str,
    token: str,
    token_data: dict = None,
    stream_id_hash: str = None,
    target_dc: int | None = None,
    forced_client_index: int | None = None,
    source_type: str = "telegram",
):
    # NOTE: failure decay runs from a single background task started at app
    # startup (Backend/fastapi/main.py); a second lazy start here used to
    # double the decay rate.
    base_index = forced_client_index if forced_client_index is not None else select_best_client(target_dc or 0)
    base_streamer = get_streamer(base_index)

    # Fetch one FileId first so we can parse Range and validate the media.
    file_id = await asyncio.wait_for(base_streamer.get_file_properties(chat_id=chat_id, message_id=msg_id), timeout=8.0)

    if secure_hash != "SKIP_HASH_CHECK":  # Don't check this it is for my Webdav
        if file_id.unique_id[:6] != secure_hash:
            raise InvalidHash

    real_dc = file_id.dc_id
    if target_dc is None:
        target_dc = real_dc
    LOGGER.debug(f"File msg_id={msg_id} is in DC {real_dc}")

    file_size = file_id.file_size
    range_header = request.headers.get("Range", "")
    start, end = parse_range_header(range_header, file_size)
    req_length = end - start + 1

    file_name = file_id.file_name or f"{secrets.token_hex(4)}.bin"
    mime_type = resolve_video_mime_type(file_name, file_id.mime_type)

    if "." not in file_name and "/" in mime_type:
        file_name = f"{file_name}.{mime_type.split('/')[1]}"

    # ------------------------------------------------------------------
    # Tail cache hit path (instant MKV Cues / MP4 Moov for ExoPlayer)
    # Checked BEFORE media_index DB/cache lookup so fast RAM hits never stall.
    # ------------------------------------------------------------------
    if bool(getattr(Telegram, "TELEGRAM_TAIL_CACHE_ENABLED", True)) and file_size > 524288 and chat_id and msg_id:
        tail_cache_kb = max(64, int(getattr(Telegram, "TELEGRAM_TAIL_CACHE_SIZE_KB", 256) or 256))
        tail_threshold = max(0, file_size - max(tail_cache_kb * 1024, 2 * 1024 * 1024))
        if start >= tail_threshold:
            cached_tail = await TAIL_CACHE.get_tail(chat_id, msg_id, start, req_length)
            if cached_tail is not None and len(cached_tail) == req_length:
                LOGGER.debug("TailCache HIT (%s, %s) range=%s-%s len=%d", chat_id, msg_id, start, end, len(cached_tail))
                from fastapi.responses import Response as PlainResponse
                return PlainResponse(
                    content=cached_tail,
                    status_code=206,
                    headers={
                        "Content-Range": f"bytes {start}-{end}/{file_size}",
                        "Content-Length": str(len(cached_tail)),
                        "Content-Type": mime_type,
                        "Accept-Ranges": "bytes",
                        "Content-Disposition": _content_disposition(file_name),
                        "Access-Control-Allow-Origin": "*",
                        "Access-Control-Expose-Headers": "Content-Range, Content-Length, Accept-Ranges",
                    },
                )

    # ------------------------------------------------------------------
    # Head cache hit path (instant Chunk 0 playback from Stream Picker pre-buffering)
    # ------------------------------------------------------------------
    if bool(getattr(Telegram, "STREAM_PICKER_PREBUFFER_ENABLED", True)) and chat_id and msg_id:
        head_cache_kb = max(64, int(getattr(Telegram, "STREAM_PICKER_PREBUFFER_SIZE_KB", 256) or 256))
        head_ceiling = head_cache_kb * 1024
        if start < head_ceiling and (req_length <= head_ceiling or end < head_ceiling):
            cached_head = await HEAD_CACHE.get_head(chat_id, msg_id, start, req_length)
            if cached_head is not None and len(cached_head) == req_length:
                LOGGER.info("HeadCache HIT (%s, %s) range=%s-%s len=%d", chat_id, msg_id, start, end, len(cached_head))
                from fastapi.responses import Response as PlainResponse
                return PlainResponse(
                    content=cached_head,
                    status_code=206,
                    headers={
                        "Content-Range": f"bytes {start}-{end}/{file_size}",
                        "Content-Length": str(len(cached_head)),
                        "Content-Type": mime_type,
                        "Accept-Ranges": "bytes",
                        "Content-Disposition": _content_disposition(file_name),
                        "Access-Control-Allow-Origin": "*",
                        "Access-Control-Expose-Headers": "Content-Range, Content-Length, Accept-Ranges",
                    },
                )

    # ------------------------------------------------------------------
    # Runway bitrate guard — if the file's bitrate outruns the best known
    # feed speed for its DC, boost the first-MB head fill (30s runway) so
    # playback gets a buffer cushion instead of a minute-3 stall. Needs a
    # parsed container index (built at picker time / first open).
    # ------------------------------------------------------------------
    starved_bitrate = False
    head_fill_bytes: Optional[int] = None
    bitrate_bps: Optional[float] = None
    try:
        runway_on = bool(getattr(Telegram, "RUNWAY_PREFETCH_ENABLED", True))
        hint_on = bool(getattr(Telegram, "STREAM_BITRATE_HINT_ENABLED", False))
        if (runway_on or hint_on) and chat_id and msg_id:
            _idx = await media_index.get_media_index(chat_id, msg_id)
            _dur = float(_idx.duration_sec) if (_idx is not None and _idx.duration_sec) else None
            if _dur is None:
                _dur = await media_index.get_persisted_duration_sec(chat_id, msg_id)
            if _dur and _dur > 0:
                bitrate_bps = float(file_size) / float(_dur)
                if runway_on:
                    _feed_cap = _dc_feed_capacity_bps(int(target_dc or real_dc or 0))
                    if _feed_cap and bitrate_bps * 1.3 > _feed_cap:
                        starved_bitrate = True
                        _boost_mb = min(
                            float(getattr(Telegram, "RUNWAY_HEAD_BOOST_MAX_MB", 60) or 60),
                            max(first_cache_bytes() / 1048576.0, (bitrate_bps * 30.0) / 1048576.0),
                        )
                        head_fill_bytes = int(_boost_mb * 1024 * 1024)
                        LOGGER.info(
                            "Runway guard: starved bitrate %.2f MB/s vs feed cap %.2f MB/s — head boost to %.0f MB",
                            bitrate_bps / 1048576.0, _feed_cap / 1048576.0, _boost_mb,
                        )
    except Exception as exc:
        LOGGER.debug("Runway guard skipped: %s", exc)

    # ------------------------------------------------------------------
    # First-MB Disk Cache hit path (Tier 2 fast-start from NVMe disk)
    # ------------------------------------------------------------------
    first_cache_hit = False
    first_cache_fill = False
    unique_id = getattr(file_id, "unique_id", None) or ""
    if first_cache_enabled() and start < first_cache_bytes() and unique_id:
        fc_bytes = min(first_cache_bytes(), file_size)
        fc_path = first_cache_abspath(chat_id, msg_id, unique_id)
        if end < fc_bytes and get_first_cache_available_bytes(fc_path) >= fc_bytes:
            first_cache_hit = True
            touch_cache_file(fc_path)
            LOGGER.info("FirstDiskCache HIT (%s, %s) range=%s-%s len=%d", chat_id, msg_id, start, end, req_length)
            from fastapi.responses import Response as PlainResponse
            headers = {
                "Content-Type": mime_type,
                "Content-Disposition": _content_disposition(file_name),
                "Accept-Ranges": "bytes",
                "Cache-Control": "public, max-age=3600",
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
            }
            if range_header:
                headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
            headers["Content-Length"] = str(req_length)

            if request.method == "HEAD":
                return PlainResponse(status_code=206 if range_header else 200, headers=headers)

            return StreamingResponse(
                stream_file_range_with_usage(str(fc_path), start, end, token),
                headers=headers,
                status_code=206 if range_header else 200,
                media_type=mime_type,
            )
        elif start == 0:
            # Populate Tier 2 NVMe disk in background while Tier 1 RAM serves Chunk 0.
            # A runway head-boost raises the fill target for starved-bitrate files.
            first_cache_fill = True
            asyncio.create_task(
                _fill_first_cache_head(
                    chat_id, msg_id, unique_id, int(fc_bytes), base_index,
                    target_bytes=head_fill_bytes,
                )
            )

    # ------------------------------------------------------------------
    # Spill cache hit path (backward seeks / replays / 2nd viewer from NVMe
    # disk, zero MTProto calls). Chunks delivered by any earlier stream of
    # this file were persisted to a sparse range file.
    # ------------------------------------------------------------------
    if spill_cache.spill_enabled() and unique_id and chat_id and msg_id:
        try:
            if nginx_accel_enabled() and await spill_cache.is_range_covered(chat_id, msg_id, unique_id, start, end + 1):
                LOGGER.info("SpillCache X-Accel HIT (%s, %s) range=%s-%s len=%d", chat_id, msg_id, start, end, req_length)
                from fastapi.responses import Response as PlainResponse
                accel_headers = {
                    "Content-Type": mime_type,
                    "Content-Disposition": _content_disposition(file_name),
                    "Accept-Ranges": "bytes",
                    "Cache-Control": "public, max-age=3600",
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
                    "X-Accel-Redirect": spill_cache.range_redirect_uri(chat_id, msg_id, unique_id),
                }
                return PlainResponse(
                    status_code=206 if range_header else 200,
                    headers=accel_headers,
                )
            if req_length <= 8 * 1024 * 1024:
                spilled = await spill_cache.read_spilled(chat_id, msg_id, unique_id, start, req_length)
                if spilled is not None and len(spilled) == req_length:
                    LOGGER.info("SpillCache HIT (%s, %s) range=%s-%s len=%d", chat_id, msg_id, start, end, req_length)
                    from fastapi.responses import Response as PlainResponse
                    return PlainResponse(
                        content=spilled,
                        status_code=206,
                        headers={
                            "Content-Range": f"bytes {start}-{end}/{file_size}",
                            "Content-Length": str(len(spilled)),
                            "Content-Type": mime_type,
                            "Accept-Ranges": "bytes",
                            "Content-Disposition": _content_disposition(file_name),
                            "Access-Control-Allow-Origin": "*",
                            "Access-Control-Expose-Headers": "Content-Range, Content-Length, Accept-Ranges",
                        },
                    )
        except Exception as exc:
            LOGGER.debug("SpillCache read skipped: %s", exc)

    # ------------------------------------------------------------------
    # Seek Cache hit path (ExoPlayer / VLC micro-range seek probes)
    # ------------------------------------------------------------------
    if bool(getattr(Telegram, "SEEK_COALESCING_ENABLED", True)) and req_length <= 131072 and start > 0 and chat_id and msg_id:
        cached_seek = await SEEK_CACHE.get_seek_range(chat_id, msg_id, start, req_length)
        if cached_seek is not None and len(cached_seek) == req_length:
            LOGGER.debug("SeekCache HIT (%s, %s) range=%s-%s len=%d", chat_id, msg_id, start, end, len(cached_seek))
            from fastapi.responses import Response as PlainResponse
            return PlainResponse(
                content=cached_seek,
                status_code=206,
                headers={
                    "Content-Range": f"bytes {start}-{end}/{file_size}",
                    "Content-Length": str(len(cached_seek)),
                    "Content-Type": mime_type,
                    "Accept-Ranges": "bytes",
                    "Content-Disposition": _content_disposition(file_name),
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Expose-Headers": "Content-Range, Content-Length, Accept-Ranges",
                },
            )
        else:
            # Fetch aligned 512 KB seek window and satisfy micro-probe immediately
            window_data = await prefetch_seek_window(file_id, base_streamer, None, chat_id=chat_id, message_id=msg_id, start_offset=start)
            if window_data:
                cached_seek = await SEEK_CACHE.get_seek_range(chat_id, msg_id, start, req_length)
                if cached_seek is not None and len(cached_seek) == req_length:
                    LOGGER.debug("SeekCache FETCHED (%s, %s) range=%s-%s len=%d", chat_id, msg_id, start, end, len(cached_seek))
                    from fastapi.responses import Response as PlainResponse
                    return PlainResponse(
                        content=cached_seek,
                        status_code=206,
                        headers={
                            "Content-Range": f"bytes {start}-{end}/{file_size}",
                            "Content-Length": str(len(cached_seek)),
                            "Content-Type": mime_type,
                            "Accept-Ranges": "bytes",
                            "Content-Disposition": _content_disposition(file_name),
                            "Access-Control-Allow-Origin": "*",
                            "Access-Control-Expose-Headers": "Content-Range, Content-Length, Accept-Ranges",
                        },
                    )

    probe_granularity = max(4096, min(int(getattr(Telegram, "SMART_ROUTING_PROBE_BYTES", 32768) or 32768), 1024 * 1024))
    probe_offset = start - (start % probe_granularity)
    # -- Instant-start client selection ---------------------------------------
    # The live probe can cost up to SMART_ROUTING_PROBE_TIMEOUT_SEC on a cold
    # route. Three ways to avoid holding the first frame hostage:
    #   1) forced/seek/HEAD requests never probe;
    #   2) trust window: if this (client, DC) route succeeded within the last
    #      SMART_ROUTING_PROBE_TRUST_SEC a repeat open skips the probe entirely
    #      and the first byte arrives after one Telegram round-trip;
    #   3) overlap: a real probe starts the stream on the best-known base client
    #      immediately; if the probe finishes within SMART_ROUTING_PROBE_OVERLAP_SEC
    #      its pick is used instead, otherwise it continues in the background and
    #      only sharpens future route choices.
    probe_decision = "probe"
    if forced_client_index is not None:
        probe_decision = "forced"
    elif request.method == "HEAD":
        probe_decision = "head"
    elif not should_probe_request(range_header, start):
        probe_decision = "seek"
    elif _client_route_trusted(base_index, target_dc or real_dc):
        probe_decision = "trust_window"

    if probe_decision != "probe":
        index, streamer, probe_results = base_index, base_streamer, []
    else:
        if request is not None and await request.is_disconnected():
            LOGGER.debug("Client disconnected before smart-routing probe for (%s, %s)", chat_id, msg_id)
            raise HTTPException(status_code=499, detail="Client disconnected")
        overlap_sec = max(0.0, float(getattr(Telegram, "SMART_ROUTING_PROBE_OVERLAP_SEC", 0.4) or 0.4))

        async def _choose_with_overlap() -> tuple:
            return await choose_smart_client(
                request=request,
                chat_id=chat_id,
                msg_id=msg_id,
                target_dc=target_dc or real_dc,
                base_index=base_index,
                probe_offset=probe_offset,
            )

        probe_task = asyncio.create_task(_choose_with_overlap())

        def _probe_done(t: asyncio.Task) -> None:
            # Consume late probe results so a background failure isn't reported
            # as an unretrieved task exception; metrics were already updated.
            try:
                t.exception()
            except Exception:
                pass

        probe_task.add_done_callback(_probe_done)
        try:
            index, streamer, file_id, probe_results = await asyncio.wait_for(
                asyncio.shield(probe_task),
                timeout=max(overlap_sec, 0.05),
            )
        except asyncio.TimeoutError:
            index, streamer, probe_results = base_index, base_streamer, []
            probe_decision = "overlap_base"
            LOGGER.debug(
                "Smart-routing probe still running after %.2fs — streaming starts on base client %s (DC %s)",
                overlap_sec, base_index, target_dc or real_dc,
            )

    if secure_hash != "SKIP_HASH_CHECK":
        if file_id.unique_id[:6] != secure_hash:
            raise InvalidHash

    real_dc = file_id.dc_id
    file_size = file_id.file_size
    start, end = parse_range_header(range_header, file_size)
    req_length = end - start + 1

    chunk_size = select_telegram_chunk_size(range_header, start=start, req_length=req_length)
    offset = start - (start % chunk_size)
    first_part_cut = start - offset
    last_part_cut = (end % chunk_size) + 1
    part_count = (end // chunk_size) - (offset // chunk_size) + 1

    from urllib.parse import unquote

    stream_id = secrets.token_hex(8)

    # Extract original title from the URL path name, fallback to raw name
    decoded_name = unquote(request.path_params.get("name", ""))

    # Look up the real title from the database using the Stremio stream_id_hash
    final_title = await _lookup_title(stream_id_hash, decoded_name)

    meta = {
        "request_path": str(request.url.path),
        "request_range": range_header or None,
        "request_start": start,
        "request_end": end,
        "request_length": req_length,
        "client_host": request.client.host if request.client else None,
        "user_agent": request.headers.get("user-agent"),
        "title": final_title,
        "filename": file_name,
        "source_type": source_type,
        "token": token,
        "token_user_id": token_data.get("user_id") if token_data else None,
        "user_name": token_data.get("name", "Unknown") if token_data else "Unknown",
        "bitrate_bps": round(bitrate_bps, 1) if bitrate_bps else None,
        "starved_bitrate": starved_bitrate,
        "smart_routing": {
            "target_dc": real_dc,
            "selected_client": index,
            "decision": probe_decision,
            "probe_results": [
                {
                    "client": r.get("client_index"),
                    "ok": r.get("ok"),
                    "ttfb_sec": round(float(r.get("ttfb_sec") or 0.0), 3) if r.get("ttfb_sec") else None,
                    "mibps": round(float(r.get("mbps") or 0.0), 3) if r.get("mbps") else None,
                    "error": r.get("error"),
                }
                for r in (probe_results or [])
            ],
        },
    }
    # Insights: viewer identity + media join for this playback request.
    enrich_stream_meta(
        meta,
        request=request,
        token=token,
        stream_id_hash=stream_id_hash,
        media_identity=await resolve_media_identity(chat_id, msg_id),
    )

    # ------------------------------------------------------------------
    # Disk cache hit path (optional)
    # ------------------------------------------------------------------
    if disk_cache_enabled():
        try:
            unique_id = getattr(file_id, "unique_id", None) or ""
            cache_path = cache_abspath(chat_id, msg_id, unique_id)
            if unique_id and is_complete_cache_file(cache_path, expected_size=file_size):
                touch_cache_file(cache_path)

                asyncio.create_task(
                    db.log_stream_stats(
                        {
                            "stream_id": stream_id,
                            "msg_id": msg_id,
                            "chat_id": chat_id,
                            "dc_id": file_id.dc_id,
                            "client_index": index,
                            "file_size": file_size,
                            "total_bytes": 0 if nginx_accel_enabled() else req_length,
                            "duration": 0.0,
                            "avg_mbps": 0.0,
                            "peak_mbps": 0.0,
                            "status": "finished",
                            "parallelism": 0,
                            "chunk_size": 0,
                            "ttfb_sec": 0.0,
                            "chunk_timeouts": 0,
                            "chunk_errors": 0,
                            "fallback_chunks": 0,
                            "zero_pad_chunks": 0,
                            "cached": True,
                            "served_via": "nginx" if nginx_accel_enabled() else "disk",
                            "usage_accounted": not nginx_accel_enabled(),
                            "meta": meta,
                        }
                    )
                )

                from fastapi.responses import Response as PlainResponse

                headers = {
                    "Content-Type": mime_type,
                    "Content-Disposition": _content_disposition(file_name),
                    "Accept-Ranges": "bytes",
                    "Cache-Control": "public, max-age=3600",
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
                }
                if range_header:
                    headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

                if range_header or request.method == "HEAD":
                    headers["Content-Length"] = str(req_length)

                if nginx_accel_enabled():
                    headers["X-Accel-Redirect"] = nginx_accel_redirect_uri(chat_id, msg_id, unique_id)
                    return PlainResponse(status_code=206 if range_header else 200, headers=headers)

                if request.method == "HEAD":
                    return PlainResponse(status_code=206 if range_header else 200, headers=headers)

                # Fallback: stream from disk directly and account only bytes
                # actually yielded by the app process.
                return StreamingResponse(
                    stream_file_range_with_usage(str(cache_path), start, end, token),
                    headers=headers,
                    status_code=206 if range_header else 200,
                    media_type=mime_type,
                )
        except Exception as e:
            LOGGER.debug("Disk cache lookup failed: %s", e)

    meta["first_cache"] = {
        "enabled": first_cache_enabled(),
        "cached_bytes": min(first_cache_bytes(), file_size) if first_cache_enabled() else 0,
        "hit": first_cache_hit,
        "fill_started": first_cache_fill,
    }

    configured_prefetch, configured_parallelism = get_configured_stream_concurrency()
    active_streams = count_active_telegram_streams()
    mem_available_mb = get_mem_available_mb()
    prefetch_count, parallelism, prefetch_reason = choose_effective_prefetch(
        configured_prefetch,
        configured_parallelism,
        file_size=file_size,
        request_length=req_length,
        active_streams=active_streams,
        mem_available_mb=mem_available_mb,
    )
    meta["adaptive_prefetch"] = {
        "configured_prefetch": configured_prefetch,
        "configured_parallelism": configured_parallelism,
        "effective_prefetch": prefetch_count,
        "effective_parallelism": parallelism,
        "reason": prefetch_reason,
        "active_streams": active_streams,
        "mem_available_mb": mem_available_mb,
    }

    # HEAD: return headers only, include Content-Length so the client knows
    # the file/range size without opening a stream.
    # GET 200: keep full-file Telegram streams chunked. If Telegram ends early,
    # h11 would enforce Content-Length strictly and log protocol errors.
    # GET 206: keep Telegram-backed live streams chunked. Telegram may fail a
    # later chunk after headers are sent; strict Content-Length would then cause
    # h11 LocalProtocolError ("Too little data for declared Content-Length").
    # Disk-cache/downloaded paths can still use Content-Length because their
    # byte source is local and deterministic.

    # HEAD request support
    from fastapi.responses import Response as PlainResponse

    if request.method == "HEAD":
        headers = {
            "Content-Type": mime_type,
            "Content-Length": str(req_length),
            "Content-Disposition": _content_disposition(file_name),
            "Accept-Ranges": "bytes",
            "Cache-Control": "public, max-age=3600",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
        }

        if range_header:
            headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

        return PlainResponse(
            status_code=206 if range_header else 200,
            headers=headers,
        )

    extra_clients_for_stream = []
    if parallelism > 1 and len(multi_clients) > 1:
        # Build a multi-client chunk pool: other healthy helpers feed the same
        # file in parallel (round-robin by chunk), multiplying per-stream
        # throughput. Cooldowns are respected; failures are skipped.
        other_indices = rank_pool_extras(
            [i for i in multi_clients if i != index and not is_client_cooled_down(i, target_dc or real_dc)],
            target_dc or real_dc,
        )
        want = parallelism - 1

        async def _get_extra_file_id(ec_idx: int):
            ec_streamer = get_streamer(ec_idx)
            try:
                ec_fid = await asyncio.wait_for(ec_streamer.get_file_properties(chat_id=chat_id, message_id=msg_id), timeout=8.0)
                return (ec_idx, ec_streamer, ec_fid)
            except Exception as e:
                LOGGER.debug("Extra client %s file_id fetch failed: %s", ec_idx, e)
                return None

        results = await asyncio.gather(*[_get_extra_file_id(i) for i in other_indices[:want]], return_exceptions=True)
        extra_clients_for_stream = [r for r in results if r is not None]
        LOGGER.info(
            "Stream %s pool: primary=%s extras=%s effective_parallelism=%s",
            stream_id, index, [ec[0] for ec in extra_clients_for_stream], parallelism,
        )

    meta["stream_pool"] = {
        "primary": index,
        "extras": [ec[0] for ec in extra_clients_for_stream],
        "pool_size": 1 + len(extra_clients_for_stream),
        "effective_parallelism": parallelism,
    }

    if start == 0 and file_size > 524288 and chat_id and msg_id:
        asyncio.create_task(prefetch_file_tail(file_id, streamer, extra_clients_for_stream, chat_id=chat_id, message_id=msg_id))
        if bool(getattr(Telegram, "STREAM_INDEX_ENABLED", True)):
            # Parse MKV Cues / MP4 moov once in the background — powers exact
            # skip pre-warm and runway bitrate math for this file. Reuse the
            # already-warm DC session when available (no throwaway Client).
            try:
                _idx_sess = await streamer._get_media_session(file_id)
                _idx_loc = await streamer._get_location(file_id)
            except Exception:
                _idx_sess = None
                _idx_loc = None
            asyncio.create_task(
                media_index.build_media_index(
                    file_id,
                    streamer,
                    chat_id=chat_id,
                    message_id=msg_id,
                    media_session=_idx_sess,
                    location=_idx_loc,
                )
            )

    body_gen = await streamer.prefetch_stream(
        file_id=file_id,
        client_index=index,
        offset=offset,
        first_part_cut=first_part_cut,
        last_part_cut=last_part_cut,
        part_count=part_count,
        chunk_size=chunk_size,
        prefetch=prefetch_count,
        stream_id=stream_id,
        meta=meta,
        parallelism=parallelism,
        request=request,
        chat_id=chat_id,
        message_id=msg_id,
        extra_clients=extra_clients_for_stream,
    )

    asyncio.create_task(track_usage_from_stats(stream_id, token, token_data))

    headers = {
        "Content-Type": mime_type,
        "Content-Disposition": _content_disposition(file_name),
        "Accept-Ranges": "bytes",
        "Cache-Control": "public, max-age=3600",
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
    }

    if range_header:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
        status = 206
    else:
        status = 200

    return StreamingResponse(
        body_gen,
        headers=headers,
        status_code=status,
        media_type=mime_type,
    )


@router.get("/stream/stats")
async def get_stream_stats():
    now = time.time()

    PRUNE_SECONDS = 3
    INACTIVE_TIMEOUT = 25  # 25 sec no data = inactive

    for sid, info in list(ACTIVE_STREAMS.items()):
        status = info.get("status", "active")

        current_bytes = info.get("total_bytes", 0)

        if "last_bytes" not in info:
            info["last_bytes"] = current_bytes
            info["last_activity_ts"] = now

        
        if current_bytes > info["last_bytes"]:
            # Data is flowing → update activity timestamp
            info["last_bytes"] = current_bytes
            info["last_activity_ts"] = now
            info["status"] = "active"  # ensure it stays active if resumed
        else:
            # No data flow → check inactivity timeout
            if now - info["last_activity_ts"] > INACTIVE_TIMEOUT:
                if status == "active":
                    info["status"] = "cancelled"
                    info["end_ts"] = now
                    
        if info.get("status") in ("cancelled", "error", "finished", "inactive"):
            last_ts = info.get("end_ts", info.get("last_activity_ts", now))
            if now - last_ts > PRUNE_SECONDS:
                try:
                    RECENT_STREAMS.appendleft(ACTIVE_STREAMS.pop(sid))
                except KeyError:
                    pass

    active = []
    for sid, info in ACTIVE_STREAMS.items():
        meta = info.get("meta", {}) or {}
        active.append(
            {
                "stream_id": sid,
                "msg_id": info.get("msg_id"),
                "chat_id": info.get("chat_id"),
                "title": meta.get("title"),
                "filename": meta.get("filename"),
                "source_type": meta.get("source_type", "telegram"),
                "user_name": meta.get("user_name"),
                "client_host": meta.get("client_host"),
                "user_agent": meta.get("user_agent"),
                "request_range": meta.get("request_range"),
                "request_start": meta.get("request_start"),
                "request_end": meta.get("request_end"),
                "request_length": meta.get("request_length"),
                "adaptive_prefetch": meta.get("adaptive_prefetch"),
                "smart_routing": meta.get("smart_routing"),
                "client_index": info.get("client_index"),
                "dc_id": info.get("dc_id"),
                "status": info.get("status"),
                "total_bytes": info.get("total_bytes"),
                "ttfb_sec": info.get("ttfb_sec"),
                "instant_mbps": round(info.get("instant_mbps", 0.0), 3),
                "avg_mbps": round(info.get("avg_mbps", 0.0), 3),
                "peak_mbps": round(info.get("peak_mbps", 0.0), 3),
                "chunk_timeouts": info.get("chunk_timeouts", 0),
                "chunk_errors": info.get("chunk_errors", 0),
                "fallback_chunks": info.get("fallback_chunks", 0),
                "hedge_rescues": info.get("hedge_rescues", 0),
                "zero_pad_chunks": info.get("zero_pad_chunks", 0),
                "cdn_redirects": info.get("cdn_redirects", 0),
                "cdn_chunks": info.get("cdn_chunks", 0),
                "cdn_bytes": info.get("cdn_bytes", 0),
                "cdn_errors": info.get("cdn_errors", 0),
                "cdn_fallbacks": info.get("cdn_fallbacks", 0),
                "cdn_dc": info.get("cdn_dc"),
                "error_reason": info.get("error_reason"),
                "route_attempts": info.get("route_attempts", []),
                "start_ts": info.get("start_ts"),
            }
        )

    recent = []
    for info in RECENT_STREAMS:
        meta = info.get("meta", {}) or {}
        recent.append(
            {
                "stream_id": info.get("stream_id"),
                "msg_id": info.get("msg_id"),
                "chat_id": info.get("chat_id"),
                "title": meta.get("title"),
                "filename": meta.get("filename"),
                "source_type": meta.get("source_type", "telegram"),
                "user_name": meta.get("user_name"),
                "client_host": meta.get("client_host"),
                "user_agent": meta.get("user_agent"),
                "request_range": meta.get("request_range"),
                "adaptive_prefetch": meta.get("adaptive_prefetch"),
                "smart_routing": meta.get("smart_routing"),
                "client_index": info.get("client_index"),
                "dc_id": info.get("dc_id"),
                "status": info.get("status"),
                "total_bytes": info.get("total_bytes"),
                "ttfb_sec": info.get("ttfb_sec"),
                "duration": info.get("duration"),
                "avg_mbps": round(info.get("avg_mbps", 0.0), 3),
                "peak_mbps": round(info.get("peak_mbps", 0.0), 3),
                "chunk_timeouts": info.get("chunk_timeouts", 0),
                "chunk_errors": info.get("chunk_errors", 0),
                "fallback_chunks": info.get("fallback_chunks", 0),
                "hedge_rescues": info.get("hedge_rescues", 0),
                "zero_pad_chunks": info.get("zero_pad_chunks", 0),
                "cdn_redirects": info.get("cdn_redirects", 0),
                "cdn_chunks": info.get("cdn_chunks", 0),
                "cdn_bytes": info.get("cdn_bytes", 0),
                "cdn_errors": info.get("cdn_errors", 0),
                "cdn_fallbacks": info.get("cdn_fallbacks", 0),
                "cdn_dc": info.get("cdn_dc"),
                "error_reason": info.get("error_reason"),
                "route_attempts": info.get("route_attempts", []),
                "start_ts": info.get("start_ts"),
                "end_ts": info.get("end_ts"),
            }
        )
    recent_failed = [
        stream for stream in recent
        if stream.get("status") == "error" or stream.get("error_reason")
    ]

    try:
        recent_watch_requests = await db.get_recent_watch_link_requests(20)
    except Exception as e:
        LOGGER.warning(f"Could not load recent watch link requests: {e}")
        recent_watch_requests = []

    return JSONResponse(
        {
            "active_streams": active,
            "recent_streams": recent,
            "recent_failed_streams": recent_failed,
            "recent_watch_requests": recent_watch_requests,
            "client_dc_map": client_dc_map,
            "work_loads": work_loads,
            "client_cooldowns": get_client_cooldown_state(),
            "client_avg_mibps": {str(k): round(float(v or 0.0), 3) for k, v in client_avg_mbps.items()},
            "client_dc_avg_mibps": {
                f"{idx}->dc{dc}": round(float(v or 0.0), 3)
                for (idx, dc), v in client_dc_avg_mbps.items()
            },
            "client_dc_ttfb_sec": {
                f"{idx}->dc{dc}": round(float(v or 0.0), 3)
                for (idx, dc), v in client_dc_ttfb_sec.items()
            },
            "head_cache": {
                "size": len(HEAD_CACHE._cache),
                "max_entries": HEAD_CACHE.max_entries,
                "entries": [f"({c},{m})" for (c, m) in HEAD_CACHE._cache.keys()],
            },
            "seek_cache": {
                "size": len(SEEK_CACHE._cache),
                "max_entries": SEEK_CACHE.max_entries,
                "entries": [f"({c},{m})" for (c, m) in SEEK_CACHE._cache.keys()],
            },
            "first_cache": {
                "enabled": first_cache_enabled(),
                "head_mb": first_cache_bytes() / (1024 * 1024),
            },
            "index_cache": media_index.get_index_cache_stats(),
            "spill_cache": await spill_cache.get_spill_stats(),
        }
    )

@router.get("/stream/stats/{stream_id}")
async def get_stream_detail(stream_id: str):
    info = ACTIVE_STREAMS.get(stream_id)
    if info:
        return JSONResponse(make_json_safe(info))

    for rec in RECENT_STREAMS:
        if rec.get("stream_id") == stream_id:
            return JSONResponse(make_json_safe(rec))

    raise HTTPException(status_code=404, detail="Stream not found")


_INTERNAL_ALLOWED_NETWORKS = (
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("10.0.0.0/8"),
)


def _is_internal_file_ref_allowed(request: Request) -> bool:
    if "x-forwarded-for" in request.headers:
        return False
    client = request.client
    host = (client.host if client is not None else "") or ""
    host = host.strip()
    if not host:
        return False
    if host.lower() == "localhost":
        return True
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return ip.is_loopback or any(ip in net for net in _INTERNAL_ALLOWED_NETWORKS)


@router.get("/internal/file-ref")
async def get_internal_file_ref(
    request: Request,
    chat_id: int,
    msg_id: int,
    client_idx: int = 0,
    force_refresh: bool = False,
):
    if not _is_internal_file_ref_allowed(request):
        raise HTTPException(status_code=403, detail="Forbidden")

    c_id = int(chat_id)
    m_id = int(msg_id)
    requested_idx = int(client_idx)

    streamer = None
    resolved_idx = requested_idx
    try:
        if requested_idx in multi_clients:
            streamer = get_streamer(requested_idx)
            resolved_idx = requested_idx
        elif requested_idx == 0:
            if StreamBot is not None:
                streamer = ByteStreamer._instances.get(0) or ByteStreamer(StreamBot, 0)
                resolved_idx = 0
        else:
            return JSONResponse(
                {"detail": f"client_idx {requested_idx} not available"},
                status_code=404,
            )
    except HTTPException:
        raise
    except Exception:
        streamer = None

    if streamer is None:
        raise HTTPException(status_code=503, detail="Telegram bot client unavailable")

    try:
        if force_refresh:
            cache = getattr(streamer, "_file_id_cache", None)
            if cache is not None:
                cache.pop((c_id, m_id), None)
            file_id = await asyncio.wait_for(
                get_file_ids(streamer.client, c_id, m_id),
                timeout=8.0,
            )
            if not file_id:
                raise FIleNotFound("Message not found")
            if cache is not None:
                cache[(c_id, m_id)] = file_id
            _save_persisted_file_ref(resolved_idx, c_id, m_id, file_id)
        else:
            file_id = await asyncio.wait_for(
                streamer.get_file_properties(chat_id=c_id, message_id=m_id),
                timeout=8.0,
            )
    except FIleNotFound:
        raise HTTPException(status_code=404, detail="Message or media not found")
    except HTTPException:
        raise
    except asyncio.TimeoutError:
        raise HTTPException(status_code=502, detail="Upstream Telegram timeout")
    except Exception as exc:
        LOGGER.warning("Internal file-ref lookup failed for %s/%s: %s", c_id, m_id, type(exc).__name__)
        raise HTTPException(status_code=502, detail="Upstream Telegram error")

    if not file_id:
        raise HTTPException(status_code=404, detail="Message or media not found")

    ref_bytes = bytes(getattr(file_id, "file_reference", b"") or b"")
    return JSONResponse(
        {
            "chat_id": c_id,
            "msg_id": m_id,
            "client_idx": resolved_idx,
            "media_id": int(getattr(file_id, "media_id", 0) or 0),
            "access_hash": int(getattr(file_id, "access_hash", 0) or 0),
            "file_reference_b64": base64.b64encode(ref_bytes).decode("ascii"),
            "dc_id": int(getattr(file_id, "dc_id", 0) or 0),
            "file_size": int(getattr(file_id, "file_size", 0) or 0),
            "mime_type": str(getattr(file_id, "mime_type", "") or ""),
            "file_name": str(getattr(file_id, "file_name", "") or ""),
        }
    )

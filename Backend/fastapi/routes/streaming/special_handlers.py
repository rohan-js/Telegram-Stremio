"""Special-purpose streaming handlers (disk head-cache fill, subtitles, local downloads, thumbnails, split ZIPs)."""

import asyncio
import secrets
import time
from pathlib import Path
from typing import Dict, Optional

from fastapi import Depends, HTTPException, Request
from fastapi.responses import StreamingResponse

from Backend import db
from Backend.config import Telegram
from Backend.fastapi.security.tokens import enforce_playback_token, verify_token
from Backend.helper.insights import enrich_stream_meta, resolve_media_identity
from Backend.helper.subtitles import normalize_subtitle_to_vtt
from Backend.helper.custom_dl import client_dc_avg_mbps
from Backend.helper.disk_cache import (
    evict_lru,
    first_cache_abspath,
    first_cache_relpath,
    get_first_cache_available_bytes,
    touch_cache_file,
)
from Backend.helper.encrypt import decode_string
from Backend.helper.exceptions import InvalidHash
from Backend.helper.torrent_downloads import (
    download_root_dir,
    guess_mime_type,
    nginx_download_redirect_uri,
    safe_download_file_path,
)
from Backend.helper.virtual_dl import resolve_virtual_parts, virtual_stream_generator
from Backend.helper.zip_stream import resolve_zip_entry
from Backend.logger import LOGGER
from Backend.pyrofork.bot import StreamBot, USERBOT_CLIENT_INDEX, multi_clients

from .client_routing import (
    choose_effective_prefetch,
    count_active_telegram_streams,
    get_configured_stream_concurrency,
    get_mem_available_mb,
    get_streamer,
    select_best_client,
    select_telegram_chunk_size,
)
from .helpers import (
    _content_disposition,
    _sr,
    parse_range_header,
    resolve_video_mime_type,
    subtitle_mime_type,
    track_usage_from_stats,
)

# In-flight first-N-MiB head-cache fills (dedup by cache relpath).
_first_fill_inflight: set = set()
# Fill guardrails (2026-10-18 storm): bound concurrent fills process-wide,
# skip fills while the file's DC feed is measurably starved (the live viewer
# needs that bandwidth more than the cache does), and abort any single fill
# that outlives its deadline instead of trickling for minutes.
_FIRST_FILL_MAX_CONCURRENT = 2
_FIRST_FILL_DEADLINE_SEC = 90.0
_FIRST_FILL_MIN_CAP_BPS = 1 * 1024 * 1024
_fills_active = 0

# Serve a Telegram video/document thumbnail (public artwork source)
_thumb_cache: Dict[str, tuple] = {}
_THUMB_CACHE_TTL = 3600
_THUMB_CACHE_MAX = 128  # ~a few MB of JPEG bytes; it holds image data, so bound it


async def stream_file_range_with_usage(
    path: Path | str,
    start_pos: int,
    end_pos: int,
    token: str | None = None,
    read_size: int = 1024 * 1024,
):
    import aiofiles

    db_obj = _sr("db", db)
    remaining = (end_pos - start_pos) + 1
    pending_usage = 0
    async with aiofiles.open(path, "rb") as f:
        await f.seek(start_pos)
        try:
            while remaining > 0:
                chunk = await f.read(min(read_size, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                pending_usage += len(chunk)
                if token and pending_usage >= 8 * 1024 * 1024:
                    await db_obj.update_token_usage(token, pending_usage)
                    pending_usage = 0
                yield chunk
        finally:
            if token and pending_usage > 0:
                await db_obj.update_token_usage(token, pending_usage)


async def _fill_first_cache_head(
    chat_id: int,
    msg_id: int,
    unique_id: str,
    expected_bytes: int,
    client_index: int,
    target_bytes: Optional[int] = None,
) -> None:
    """Download the file's head (first expected_bytes) from Telegram to disk.

    Runs fully in the background — a failure never affects the live stream.
    The prefix file lives under the same LRU-bounded cache root, so the shared
    DISK_CACHE_MAX_BYTES budget and eviction apply. ``target_bytes`` (runway
    head-boost) may raise the fill size above the default first-MB window.
    """
    global _fills_active
    inflight = _sr("_first_fill_inflight", _first_fill_inflight)
    rel = _sr("first_cache_relpath", first_cache_relpath)(chat_id, msg_id, unique_id)
    if rel in inflight:
        return
    if _fills_active >= _FIRST_FILL_MAX_CONCURRENT:
        return
    inflight.add(rel)
    _fills_active += 1
    try:
        streamer = _sr("get_streamer", get_streamer)(client_index)
        fid = await streamer.get_file_properties(chat_id=chat_id, message_id=msg_id)
        size = int(getattr(fid, "file_size", 0) or 0)
        if size <= 0:
            return
        dc_id = int(getattr(fid, "dc_id", 0) or 0)
        # Starved-DC skip: only trust a measurement for the file's OWN DC
        # (never the global fallback — another DC's speed says nothing about
        # this one) and only when the DC id is real.
        if dc_id > 0:
            _cap = None
            try:
                dc_mbps = _sr("client_dc_avg_mbps", client_dc_avg_mbps)
                for (_idx, _dc), _mbps in dc_mbps.items():
                    if int(_dc) == dc_id and _mbps and _mbps > 0:
                        _cap = max(_cap or 0.0, float(_mbps))
            except Exception:
                _cap = None
            if _cap is not None and _cap < _FIRST_FILL_MIN_CAP_BPS:
                LOGGER.debug(
                    "First-cache fill skipped chat_id=%s msg_id=%s: DC %s feed cap %.2f MB/s (starved)",
                    chat_id, msg_id, dc_id, _cap / 1048576.0,
                )
                return
        want = min(int(target_bytes or expected_bytes), size)
        if want <= 0:
            return
        dest = _sr("first_cache_abspath", first_cache_abspath)(chat_id, msg_id, unique_id)
        avail_fn = _sr("get_first_cache_available_bytes", get_first_cache_available_bytes)
        if await asyncio.to_thread(avail_fn, dest) >= want:
            return
        location = await streamer._get_location(fid)
        media_session = await streamer._get_media_session(fid)
        tmp = dest.with_suffix(dest.suffix + ".part")

        def _prepare_tmp() -> None:
            dest.parent.mkdir(parents=True, exist_ok=True)
            try:
                if tmp.exists():
                    tmp.unlink(missing_ok=True)
            except Exception:
                pass

        await asyncio.to_thread(_prepare_tmp)

        written = 0
        chunk_size = 512 * 1024
        fill_deadline = time.monotonic() + _FIRST_FILL_DEADLINE_SEC
        f = None
        try:
            f = await asyncio.to_thread(open, str(tmp), "wb")
            while written < want:
                if time.monotonic() > fill_deadline:
                    LOGGER.info(
                        "First-cache fill deadline reached chat_id=%s msg_id=%s (%s/%s bytes)",
                        chat_id, msg_id, written, want,
                    )
                    break
                limit = min(chunk_size, want - written)
                data = await streamer._fetch_file_bytes(
                    media_session,
                    location,
                    offset=written,
                    limit=limit,
                )
                if not data:
                    break
                await asyncio.to_thread(f.write, data)
                written += len(data)
            await asyncio.to_thread(f.close)
            f = None
            if written == want:
                await asyncio.to_thread(tmp.replace, dest)
                _sr("touch_cache_file", touch_cache_file)(dest)
                LOGGER.info(
                    "First-cache filled chat_id=%s msg_id=%s (%s bytes)",
                    chat_id, msg_id, written,
                )
                await _sr("evict_lru", evict_lru)()
            else:
                LOGGER.debug("First-cache fill short chat_id=%s msg_id=%s (%s/%s)", chat_id, msg_id, written, want)
                try:
                    await asyncio.to_thread(tmp.unlink, True)
                except Exception:
                    pass
        except Exception as exc:
            LOGGER.warning("First-cache fill failed chat_id=%s msg_id=%s: %s", chat_id, msg_id, exc)
            try:
                await asyncio.to_thread(tmp.unlink, True)
            except Exception:
                pass
        finally:
            if f is not None:
                try:
                    await asyncio.to_thread(f.close)
                except Exception:
                    pass
    except Exception as exc:
        LOGGER.debug("First-cache fill skipped chat_id=%s msg_id=%s: %s", chat_id, msg_id, exc)
    finally:
        inflight.discard(rel)
        _fills_active = max(0, _fills_active - 1)


async def subtitle_handler(
    token: str,
    id: str,
    name: str,
    exp: Optional[int] = None,
    sig: Optional[str] = None,
    format: Optional[str] = None,
    token_data: dict = Depends(verify_token),
):
    _sr("enforce_playback_token", enforce_playback_token)(token_data)
    verify_sig_fn = _sr("verify_stream_signature_if_present", None)
    if verify_sig_fn is not None:
        verify_sig_fn(token, id, exp=exp, sig=sig, kind="sub")
    try:
        decoded = await _sr("decode_string", decode_string)(id)
    except InvalidHash:
        raise HTTPException(status_code=403, detail="Invalid subtitle token")

    if not isinstance(decoded, dict) or decoded.get("source_type") != "subtitle":
        raise HTTPException(status_code=400, detail="Invalid subtitle source")

    chat_id = int(f"-100{str(decoded['chat_id']).replace('-100', '')}")
    msg_id = int(decoded["msg_id"])
    bot = _sr("StreamBot", StreamBot)
    try:
        message = await asyncio.wait_for(bot.get_messages(chat_id, msg_id), timeout=8.0)
        if not message or not (message.document or message.video):
            raise HTTPException(status_code=404, detail="Subtitle message not found")
        file_obj = message.document or message.video
        file_name = getattr(file_obj, "file_name", None) or name or "subtitle.srt"
        downloaded = await bot.download_media(message, in_memory=True)
        downloaded.seek(0)
        data = downloaded.read()
        try:
            downloaded.close()
        except Exception:
            pass
        src_ext = Path(file_name).suffix.lower()
        want_vtt = (str(format or "").strip().lower() == "vtt") or str(name or "").lower().endswith(".vtt")
        if want_vtt and src_ext in {".srt", ".ass", ".ssa"}:
            data = _sr("normalize_subtitle_to_vtt", normalize_subtitle_to_vtt)(data, file_name)
            media_type = "text/vtt; charset=utf-8"
            out_name = f"{Path(file_name).stem}.vtt"
        else:
            media_type = _sr("subtitle_mime_type", subtitle_mime_type)(file_name)
            out_name = Path(file_name).name
        return StreamingResponse(
            iter([data]),
            media_type=media_type,
            headers={
                "Content-Disposition": _sr("_content_disposition", _content_disposition)(out_name),
                "Cache-Control": "private, max-age=3600",
            },
        )
    except HTTPException:
        raise
    except Exception as exc:
        LOGGER.error("Subtitle delivery failed chat=%s msg=%s: %s", chat_id, msg_id, exc)
        raise HTTPException(status_code=502, detail="Subtitle fetch failed")


async def downloaded_torrent_stream_handler(
    request: Request,
    token: str,
    id: str,
    name: str,
    token_data: dict = Depends(verify_token),
):
    _sr("enforce_playback_token", enforce_playback_token)(token_data)
    decoded = await _sr("decode_string", decode_string)(id)
    if decoded.get("source_type") not in {"downloaded_torrent", "local_vps"}:
        raise HTTPException(status_code=400, detail="Invalid downloaded stream id")

    rel_path = decoded.get("rel_path")
    if not rel_path:
        raise HTTPException(status_code=400, detail="Missing downloaded file path")

    try:
        root_dir = _sr("download_root_dir", download_root_dir)()
        file_path = _sr("safe_download_file_path", safe_download_file_path)(root_dir, rel_path)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid downloaded file path")

    if not file_path.exists() or not file_path.is_file():
        raise HTTPException(status_code=404, detail="Downloaded file not found")

    file_size = file_path.stat().st_size
    range_header = request.headers.get("Range", "")
    start, end = _sr("parse_range_header", parse_range_header)(range_header, file_size)
    req_length = end - start + 1

    file_name = Path(str(decoded.get("name") or file_path.name)).name or file_path.name
    mime_type = _sr("guess_mime_type", guess_mime_type)(file_path)

    tg = _sr("Telegram", Telegram)
    db_obj = _sr("db", db)
    enrich_fn = _sr("enrich_stream_meta", enrich_stream_meta)

    # Insights: log nginx/streamed file plays — previously a blind spot for
    # downloaded_torrent / local_vps titles. GET only (HEAD probes skipped);
    # completion for these records comes from the requested range end.
    if getattr(request, "method", "GET") != "HEAD":
        _dl_nginx = bool(getattr(tg, "NGINX_DOWNLOAD_ACCEL_REDIRECT_ENABLED", True))
        _dl_headers = getattr(request, "headers", {}) or {}
        _dl_client = getattr(request, "client", None)
        _dl_meta = {
            "request_path": str(getattr(getattr(request, "url", None), "path", "") or ""),
            "request_range": range_header or None,
            "request_start": start,
            "request_end": end,
            "request_length": req_length,
            "client_host": getattr(_dl_client, "host", None),
            "file_size": file_size,
            "user_agent": _dl_headers.get("user-agent"),
            "title": file_name,
            "filename": file_name,
            "source_type": str(decoded.get("source_type") or "downloaded_torrent"),
            "token": token,
            "token_user_id": token_data.get("user_id") if token_data else None,
            "user_name": token_data.get("name", "Unknown") if token_data else "Unknown",
        }
        try:
            enrich_fn(_dl_meta, request=request, token=token, stream_id_hash=id)
        except Exception:
            pass
        try:
            asyncio.create_task(
                db_obj.log_stream_stats(
                    {
                        "stream_id": secrets.token_hex(8),
                        "msg_id": None,
                        "chat_id": None,
                        "dc_id": None,
                        "client_index": None,
                        "file_size": file_size,
                        "total_bytes": 0 if _dl_nginx else req_length,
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
                        "served_via": "nginx" if _dl_nginx else "nginx_stream",
                        "usage_accounted": False,
                        "meta": _dl_meta,
                    }
                )
            )
        except Exception:
            pass

    headers = {
        "Content-Type": mime_type,
        "Content-Disposition": _sr("_content_disposition", _content_disposition)(file_name),
        "Accept-Ranges": "bytes",
        "Cache-Control": "public, max-age=3600",
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
    }

    from fastapi.responses import Response as PlainResponse

    if getattr(tg, "NGINX_DOWNLOAD_ACCEL_REDIRECT_ENABLED", True):
        # Nginx sends the body after this internal redirect. Counting the full
        # requested range here overcounts badly when players request "bytes=N-"
        # and disconnect before reading the rest of a large file.
        # Do not set Content-Length/Content-Range here: this response has no
        # app body, and h11 will reject a non-zero declared length before nginx
        # can serve the redirected file.
        headers["X-Accel-Redirect"] = _sr("nginx_download_redirect_uri", nginx_download_redirect_uri)(rel_path)
        return PlainResponse(status_code=200, headers=headers)

    if range_header:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
    if range_header or request.method == "HEAD":
        headers["Content-Length"] = str(req_length)

    if request.method == "HEAD":
        return PlainResponse(status_code=206 if range_header else 200, headers=headers)

    return StreamingResponse(
        _sr("stream_file_range_with_usage", stream_file_range_with_usage)(file_path, start, end, token),
        headers=headers,
        status_code=206 if range_header else 200,
        media_type=mime_type,
    )


def _prune_thumb_cache() -> None:
    cache = _sr("_thumb_cache", _thumb_cache)
    max_entries = int(_sr("_THUMB_CACHE_MAX", _THUMB_CACHE_MAX))
    if len(cache) <= max_entries:
        return
    now = time.time()
    for key in [k for k, v in cache.items() if now >= v[1]]:
        cache.pop(key, None)
    overflow = len(cache) - max_entries
    if overflow > 0:
        oldest = sorted(cache.items(), key=lambda kv: kv[1][1])[:overflow]
        for key, _ in oldest:
            cache.pop(key, None)


async def thumb_handler(id: str):
    import time as _time
    from fastapi.responses import Response as _ThumbResponse

    cache = _sr("_thumb_cache", _thumb_cache)
    ttl = int(_sr("_THUMB_CACHE_TTL", _THUMB_CACHE_TTL))
    prune_fn = _sr("_prune_thumb_cache", _prune_thumb_cache)
    clients = _sr("multi_clients", multi_clients)

    now = _time.time()
    cached = cache.get(id)
    if cached and now < cached[1]:
        data = cached[0]
    else:
        try:
            decoded = await _sr("decode_string", decode_string)(id)
            chat_id = int(f"-100{decoded['chat_id']}")
            msg_id = int(decoded["msg_id"])
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid thumbnail id")
        if not clients:
            raise HTTPException(status_code=503, detail="No client available")
        tg_client = clients[_sr("select_best_client", select_best_client)(0)]
        try:
            message = await asyncio.wait_for(tg_client.get_messages(chat_id, msg_id), timeout=8.0)
            media = getattr(message, "video", None) or getattr(message, "document", None)
            thumbs = getattr(media, "thumbs", None) if media else None
            if not thumbs:
                raise HTTPException(status_code=404, detail="No thumbnail")
            buf = await tg_client.download_media(thumbs[-1].file_id, in_memory=True)
            data = buf.getvalue()
        except HTTPException:
            raise
        except Exception as e:
            LOGGER.warning(f"[THUMB] fetch failed for {id}: {e}")
            raise HTTPException(status_code=404, detail="Thumbnail unavailable")
        cache[id] = (data, now + ttl)
        prune_fn()

    return _ThumbResponse(
        content=data,
        media_type="image/jpeg",
        headers={"Cache-Control": "public, max-age=86400", "Access-Control-Allow-Origin": "*"},
    )


async def _read_virtual_range(
    parts,
    start,
    length,
    streamer,
    request,
    client_index=USERBOT_CLIENT_INDEX,
    parallelism=1,
    prefetch_count=1,
):
    buf = bytearray()
    gen = _sr("virtual_stream_generator", virtual_stream_generator)(
        parts=parts, start=start, end=start + length - 1, chunk_size=1024 * 1024,
        streamer=streamer, client_index=client_index, request=request,
        meta={"title": "zip-index", "user_name": "system", "token": ""},
        stream_id=secrets.token_hex(6), parallelism=parallelism, prefetch_count=prefetch_count,
    )
    try:
        async for chunk in gen:
            buf.extend(chunk)
            if len(buf) >= length:
                break
    finally:
        await gen.aclose()
    return bytes(buf[:length])


async def _zip_media_streamer(
    request,
    parts_payload,
    token,
    token_data,
    stream_id_hash,
    streamer,
    client_index,
    parallelism=None,
    prefetch_count=None,
):
    """Stream a split ZIP archive (.zip.001/.002 ...) as its inner video, with seeking.

    Only STORED (uncompressed) archives are seekable; the inner file bytes are served
    directly at their offset inside the concatenated zip (no stream-unzip needed).
    """
    if streamer is None:
        raise HTTPException(status_code=503, detail="ZIP streaming is unavailable (no client/session)")

    parts, zip_size = await _sr("resolve_virtual_parts", resolve_virtual_parts)(parts_payload, streamer)
    if not parts or zip_size <= 0:
        raise HTTPException(status_code=404, detail="Split archive parts not accessible")

    read_fn = _sr("_read_virtual_range", _read_virtual_range)

    async def _read(off, length):
        return await read_fn(parts, off, length, streamer, request, client_index, parallelism or 1, prefetch_count or 1)

    entry = await _sr("resolve_zip_entry", resolve_zip_entry)(_read, zip_size)
    if not entry:
        raise HTTPException(status_code=415, detail="Unreadable or incomplete split archive")
    if entry["method"] != 0:
        raise HTTPException(
            status_code=415,
            detail="This archive is compressed; only stored (uncompressed) ZIP archives can be seek-streamed.",
        )

    inner_size = entry["size"]
    data_offset = entry["data_offset"]
    if inner_size <= 0 or data_offset + inner_size > zip_size:
        raise HTTPException(status_code=415, detail="Split archive has an unexpected layout")

    range_header = request.headers.get("Range", "")
    start, end = _sr("parse_range_header", parse_range_header)(range_header, inner_size)
    req_length = end - start + 1
    stream_id = secrets.token_hex(8)

    if parallelism is None or prefetch_count is None:
        configured_prefetch, configured_parallelism = _sr("get_configured_stream_concurrency", get_configured_stream_concurrency)()
        active_streams = _sr("count_active_telegram_streams", count_active_telegram_streams)()
        mem_available_mb = _sr("get_mem_available_mb", get_mem_available_mb)()
        prefetch_count, parallelism, _prefetch_reason = _sr("choose_effective_prefetch", choose_effective_prefetch)(
            configured_prefetch,
            configured_parallelism,
            file_size=inner_size,
            request_length=req_length,
            active_streams=active_streams,
            mem_available_mb=mem_available_mb,
        )

    from urllib.parse import unquote

    inner_name = (entry.get("name") or "").split("/")[-1] or unquote(request.path_params.get("name", "")) or "video.mkv"
    mime_type = _sr("resolve_video_mime_type", resolve_video_mime_type)(inner_name) or "video/x-matroska"

    db_obj = _sr("db", db)
    db_title = await db_obj.get_title_by_stream_id(stream_id_hash) if stream_id_hash else None
    final_title = db_title if db_title else inner_name

    meta = {
        "request_path": str(request.url.path),
        "request_range": range_header or None,
        "request_start": start,
        "request_end": end,
        "request_length": req_length,
        "client_host": request.client.host if request.client else None,
        "title": final_title,
        "filename": inner_name,
        "source_type": "zip_parts",
        "token": token,
        "token_user_id": token_data.get("user_id") if token_data else None,
        "zip_parts": len(parts),
        "user_name": token_data.get("name", "Unknown") if token_data else "Unknown",
    }
    _first_part = (parts[0] if parts else {}) or {}
    _sr("enrich_stream_meta", enrich_stream_meta)(
        meta,
        request=request,
        token=token,
        stream_id_hash=stream_id_hash,
        media_identity=await _sr("resolve_media_identity", resolve_media_identity)(
            _first_part.get("chat_id"), _first_part.get("msg_id")
        ),
    )

    from fastapi.responses import Response as PlainResponse

    headers = {
        "Content-Type": mime_type,
        "Content-Disposition": _sr("_content_disposition", _content_disposition)(inner_name),
        "Accept-Ranges": "bytes",
        "Cache-Control": "public, max-age=3600",
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
    }
    if range_header:
        headers["Content-Range"] = f"bytes {start}-{end}/{inner_size}"
        status = 206
    else:
        status = 200

    if request.method == "HEAD":
        headers["Content-Length"] = str(req_length)
        return PlainResponse(status_code=status, headers=headers)

    body_gen = _sr("virtual_stream_generator", virtual_stream_generator)(
        parts=parts,
        start=data_offset + start,
        end=data_offset + end,
        chunk_size=_sr("select_telegram_chunk_size", select_telegram_chunk_size)(range_header),
        streamer=streamer,
        client_index=client_index,
        request=request,
        meta=meta,
        stream_id=stream_id,
        parallelism=parallelism,
        prefetch_count=prefetch_count,
    )
    asyncio.create_task(_sr("track_usage_from_stats", track_usage_from_stats)(stream_id, token, token_data))
    return StreamingResponse(body_gen, headers=headers, status_code=status, media_type=mime_type)

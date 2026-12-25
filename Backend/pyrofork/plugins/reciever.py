from asyncio import Queue, Lock, create_task, sleep as asleep, to_thread
from html import escape
import struct
from time import monotonic

import Backend
from pyrogram import Client, filters
from pyrogram.enums.parse_mode import ParseMode
from pyrogram.errors import FloodWait
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

from Backend import db
from Backend.config import Telegram
from Backend.helper.encrypt import encode_string
from Backend.helper.metadata import metadata, extract_default_id, pop_match_failure
from Backend.helper.pyro import clean_filename, finalize_media_name, get_readable_file_size, remove_urls
from Backend.helper.split_files import VIDEO_EXTENSIONS as MEDIA_VIDEO_EXTENSIONS, parse_split_info
from Backend.helper.manual_add import resolve_telegram_message
from Backend.helper.manual_session import manual_session_manager
from Backend.helper.nuvio import build_nuvio_bridge_url
from Backend.helper.settings_manager import SettingsManager
from Backend.helper.task_manager import delete_message, edit_message
from Backend.helper.torrent_source import (
    TorrentItem,
    extract_magnet_links,
    parse_magnet,
    parse_torrent,
)
from Backend.helper.torrent_downloads import (
    TORRENT_DOWNLOAD_MANAGER,
    torrent_download_callback_data,
)
from Backend.helper.watch_links import (
    callback_data_fits,
    nuvio_callback_data,
    telegram_user_display_name,
    watch_callback_data,
)
from Backend.helper.youtube_links import (
    extract_youtube_ids,
    fetch_youtube_oembed,
    strip_youtube_urls,
    youtube_watch_url,
)
from Backend.logger import LOGGER
from Backend.helper.disk_cache import PRECACHE_MANAGER, PrecacheJob
from Backend.helper.announcer import announce_new_media
from Backend.helper.requests_manager import mark_uploaded_for_media
from Backend.helper.subtitles import ingest_subtitle, is_subtitle_file, remove_subtitle
from Backend.helper.metadata import analyze_metadata_failure
from Backend.helper.manual_add import stamp_caption_by_ref
from Backend.helper.skip_channel import is_skip_channel, route_to_skip_channel


def _extract_file_attrs(file) -> dict:
    dc_id = None
    raw_file_id = getattr(file, "file_id", None)
    if raw_file_id:
        try:
            from pyrogram.file_id import FileId
            decoded = FileId.decode(raw_file_id)
            raw_dc = getattr(decoded, "dc_id", None)
            if raw_dc is not None:
                dc_id = int(raw_dc)
        except Exception:
            dc_id = None
    raw_size = getattr(file, "file_size", None)
    file_size = int(raw_size) if raw_size else None
    mime_type = getattr(file, "mime_type", None) or None
    return {
        "dc_id": dc_id,
        "file_size": file_size,
        "mime_type": mime_type,
    }


_EBML_CODEC_MAP = {
    "V_MPEG4/ISO/AVC": "h264",
    "V_MPEGH/ISO/HEVC": "hevc",
    "V_AV1": "av1",
    "V_VP9": "vp9",
    "V_VP8": "vp8",
    "V_MPEG2": "mpeg2",
    "A_AAC": "aac",
    "A_AC3": "ac3",
    "A_EAC3": "eac3",
    "A_DTS": "dts",
    "A_TRUEHD": "truehd",
    "A_OPUS": "opus",
    "A_FLAC": "flac",
    "A_MPEG/L3": "mp3",
    "A_VORBIS": "vorbis",
}

_MP4_VIDEO_CODEC_MAP = {
    b"avc1": "h264",
    b"avc3": "h264",
    b"hvc1": "hevc",
    b"hev1": "hevc",
    b"av01": "av1",
    b"vp09": "vp9",
    b"mp4v": "mpeg4",
}

_MP4_AUDIO_CODEC_MAP = {
    b"mp4a": "aac",
    b"ac-3": "ac3",
    b"ec-3": "eac3",
    b"Opus": "opus",
    b"fLaC": "flac",
    b"dtsc": "dts",
    b"dtsh": "dts",
    b"dtsl": "dts",
    b"mlpa": "truehd",
}


def _read_ebml_id(buf: bytes, pos: int) -> tuple[int | None, int]:
    if pos >= len(buf):
        return None, pos
    first = buf[pos]
    if first == 0:
        return None, pos + 1
    length = 1
    mask = 0x80
    while length <= 4 and not (first & mask):
        mask >>= 1
        length += 1
    if length > 4 or pos + length > len(buf):
        return None, len(buf)
    val = int.from_bytes(buf[pos:pos + length], "big")
    return val, pos + length


def _read_ebml_size(buf: bytes, pos: int) -> tuple[int | None, int]:
    if pos >= len(buf):
        return None, pos
    first = buf[pos]
    if first == 0:
        return None, pos + 1
    length = 1
    mask = 0x80
    while length <= 8 and not (first & mask):
        mask >>= 1
        length += 1
    if length > 8 or pos + length > len(buf):
        return None, len(buf)
    val = int.from_bytes(buf[pos:pos + length], "big")
    data_mask = (1 << (7 * length)) - 1
    size = val & data_mask
    if size == data_mask:
        size = len(buf) - (pos + length)
    return size, pos + length


def _parse_ebml_media_info(buf: bytes) -> dict | None:
    if len(buf) < 4 or buf[:4] != b"\x1a\x45\xdf\xa3":
        return None

    info: dict = {
        "width": None,
        "height": None,
        "video_codec": None,
        "hdr": False,
        "audio_codec": None,
        "audio_channels": None,
        "languages": [],
        "duration_sec": None,
    }
    timecode_scale = 1_000_000
    raw_duration = None
    _CONTAINERS = {0x18538067, 0x1549A966, 0x1654AE6B, 0xAE, 0xE0, 0xE1, 0x55B0}

    def _walk(start: int, end: int, track_ctx: dict) -> None:
        nonlocal timecode_scale, raw_duration
        pos = start
        while pos < end:
            eid, npos = _read_ebml_id(buf, pos)
            if eid is None:
                break
            esize, dstart = _read_ebml_size(buf, npos)
            if esize is None:
                break
            dend = min(end, dstart + esize)
            if eid == 0xAE:
                tctx = {"type": None, "codec": None, "lang": None, "width": None, "height": None, "channels": None}
                _walk(dstart, dend, tctx)
                ttype = tctx["type"]
                if ttype == 1:
                    if info["width"] is None and tctx["width"]:
                        info["width"] = tctx["width"]
                    if info["height"] is None and tctx["height"]:
                        info["height"] = tctx["height"]
                    if info["video_codec"] is None and tctx["codec"]:
                        info["video_codec"] = tctx["codec"]
                elif ttype == 2:
                    if info["audio_codec"] is None and tctx["codec"]:
                        info["audio_codec"] = tctx["codec"]
                    if info["audio_channels"] is None and tctx["channels"]:
                        info["audio_channels"] = tctx["channels"]
                if tctx["lang"] and tctx["lang"] not in info["languages"] and tctx["lang"] != "und":
                    info["languages"].append(tctx["lang"])
            elif eid in _CONTAINERS:
                _walk(dstart, dend, track_ctx)
            else:
                payload = buf[dstart:dend]
                if eid == 0x2AD7B1 and payload:
                    timecode_scale = int.from_bytes(payload, "big") or 1_000_000
                elif eid == 0x4489:
                    if len(payload) == 4:
                        raw_duration = struct.unpack(">f", payload)[0]
                    elif len(payload) == 8:
                        raw_duration = struct.unpack(">d", payload)[0]
                elif eid == 0x83 and payload:
                    track_ctx["type"] = int.from_bytes(payload, "big")
                elif eid == 0x86 and payload:
                    cid = payload.split(b"\x00", 1)[0].decode("ascii", "ignore").strip()
                    mapped = _EBML_CODEC_MAP.get(cid)
                    if not mapped:
                        for prefix, norm in _EBML_CODEC_MAP.items():
                            if cid.startswith(prefix):
                                mapped = norm
                                break
                    track_ctx["codec"] = mapped or cid.lower() or None
                elif eid in (0x22B59C, 0x22B59D) and payload:
                    lang = payload.split(b"\x00", 1)[0].decode("ascii", "ignore").strip().lower()
                    if lang:
                        track_ctx["lang"] = lang
                elif eid == 0xB0 and payload:
                    track_ctx["width"] = int.from_bytes(payload, "big")
                elif eid == 0xBA and payload:
                    track_ctx["height"] = int.from_bytes(payload, "big")
                elif eid == 0x9F and payload:
                    track_ctx["channels"] = int.from_bytes(payload, "big")
                elif eid == 0x55BB and payload:
                    tc = int.from_bytes(payload, "big")
                    if tc in (16, 18):
                        info["hdr"] = True
            if dend <= pos:
                break
            pos = dend

    _walk(0, len(buf), {})
    if raw_duration is not None and raw_duration > 0:
        info["duration_sec"] = round((raw_duration * timecode_scale) / 1_000_000_000.0, 2)
    return info


def _decode_mp4_lang(code: int) -> str | None:
    if not code:
        return None
    chars = [
        chr(((code >> 10) & 0x1F) + 0x60),
        chr(((code >> 5) & 0x1F) + 0x60),
        chr((code & 0x1F) + 0x60),
    ]
    lang = "".join(chars)
    if not lang.isalpha() or lang == "und":
        return None
    return lang


def _iter_isobmff_boxes(buf: bytes, start: int, end: int):
    pos = start
    while pos + 8 <= end:
        size = struct.unpack(">I", buf[pos:pos + 4])[0]
        btype = buf[pos + 4:pos + 8]
        hdr_len = 8
        if size == 1:
            if pos + 16 > end:
                break
            size = struct.unpack(">Q", buf[pos + 8:pos + 16])[0]
            hdr_len = 16
        elif size == 0:
            size = end - pos
        if size < hdr_len:
            break
        box_end = min(end, pos + size)
        yield btype, pos + hdr_len, box_end
        if box_end <= pos:
            break
        pos = box_end


def _parse_isobmff_media_info(buf: bytes) -> dict | None:
    is_iso = len(buf) >= 12 and (buf[4:8] in (b"ftyp", b"moov", b"mdat", b"free", b"skip"))
    if not is_iso and b"moov" not in buf:
        return None

    info: dict = {
        "width": None,
        "height": None,
        "video_codec": None,
        "hdr": False,
        "audio_codec": None,
        "audio_channels": None,
        "languages": [],
        "duration_sec": None,
    }
    _CONTAINERS = {b"moov", b"trak", b"mdia", b"minf", b"stbl"}

    def _walk_stsd(dstart: int, dend: int, handler: str | None) -> None:
        if dstart + 8 > dend:
            return
        for codec_tag, cs, ce in _iter_isobmff_boxes(buf, dstart + 8, dend):
            if codec_tag in _MP4_VIDEO_CODEC_MAP or handler == "vide":
                if info["video_codec"] is None:
                    info["video_codec"] = _MP4_VIDEO_CODEC_MAP.get(
                        codec_tag, codec_tag.decode("ascii", "ignore").strip().lower() or None
                    )
                if cs + 28 <= ce:
                    w = struct.unpack(">H", buf[cs + 24:cs + 26])[0]
                    h = struct.unpack(">H", buf[cs + 26:cs + 28])[0]
                    if w and h and info["width"] is None:
                        info["width"] = w
                        info["height"] = h
                if cs + 78 <= ce:
                    for sub_tag, ss, se in _iter_isobmff_boxes(buf, cs + 78, ce):
                        if sub_tag in (b"dvcC", b"dvvC"):
                            info["hdr"] = True
                        elif sub_tag == b"colr" and ss + 10 <= se and buf[ss:ss + 4] == b"nclx":
                            transfer = struct.unpack(">H", buf[ss + 6:ss + 8])[0]
                            if transfer in (16, 18):
                                info["hdr"] = True
            elif codec_tag in _MP4_AUDIO_CODEC_MAP or handler == "soun":
                if info["audio_codec"] is None:
                    info["audio_codec"] = _MP4_AUDIO_CODEC_MAP.get(
                        codec_tag, codec_tag.decode("ascii", "ignore").strip().lower() or None
                    )
                if cs + 18 <= ce and info["audio_channels"] is None:
                    ch = struct.unpack(">H", buf[cs + 16:cs + 18])[0]
                    if ch:
                        info["audio_channels"] = ch

    def _walk(start: int, end: int, trak_ctx: dict) -> None:
        for btype, ds, de in _iter_isobmff_boxes(buf, start, end):
            if btype == b"trak":
                _walk(ds, de, {"handler": None})
            elif btype in _CONTAINERS:
                _walk(ds, de, trak_ctx)
            elif btype == b"mvhd" and ds + 20 <= de:
                ver = buf[ds]
                if ver == 0 and ds + 20 <= de:
                    ts, dur = struct.unpack(">II", buf[ds + 12:ds + 20])
                    if ts > 0 and dur > 0:
                        info["duration_sec"] = round(dur / ts, 2)
                elif ver == 1 and ds + 32 <= de:
                    ts = struct.unpack(">I", buf[ds + 20:ds + 24])[0]
                    dur = struct.unpack(">Q", buf[ds + 24:ds + 32])[0]
                    if ts > 0 and dur > 0:
                        info["duration_sec"] = round(dur / ts, 2)
            elif btype == b"mdhd" and ds + 22 <= de:
                ver = buf[ds]
                lang_off = ds + (32 if ver == 1 else 20)
                if lang_off + 2 <= de:
                    lang_code = struct.unpack(">H", buf[lang_off:lang_off + 2])[0]
                    lang = _decode_mp4_lang(lang_code)
                    if lang and lang not in info["languages"]:
                        info["languages"].append(lang)
            elif btype == b"hdlr" and ds + 12 <= de:
                trak_ctx["handler"] = buf[ds + 8:ds + 12].decode("ascii", "ignore")
            elif btype == b"stsd":
                _walk_stsd(ds, de, trak_ctx.get("handler"))

    _walk(0, len(buf), {})
    if not any([info["width"], info["video_codec"], info["audio_codec"], info["duration_sec"]]):
        return None
    return info


def parse_container_media_info(head_bytes: bytes | None, tail_bytes: bytes | None = None) -> dict | None:
    """Lightweight pure-Python EBML (MKV/WebM) and ISOBMFF (MP4/MOV) header parser."""
    head = bytes(head_bytes or b"")
    tail = bytes(tail_bytes or b"")
    if head.startswith(b"\x1a\x45\xdf\xa3"):
        return _parse_ebml_media_info(head)
    if head:
        parsed = _parse_isobmff_media_info(head)
        if parsed and (parsed.get("video_codec") or parsed.get("duration_sec")):
            return parsed
    if tail:
        # Tail may contain the moov box directly or at an offset within tail_bytes
        idx = tail.find(b"moov")
        if idx >= 4:
            parsed = _parse_isobmff_media_info(tail[idx - 4:])
            if parsed:
                return parsed
    return None


async def _persist_media_info(chat_id: int, msg_id: int, media_info: dict, encoded_id: str | None = None) -> bool:
    if not media_info:
        return False
    channel = int(str(chat_id).replace("-100", ""))
    origin_chat = int(f"-100{channel}")
    msg_id_int = int(msg_id)
    if not encoded_id:
        encoded_id = await encode_string({"chat_id": channel, "msg_id": msg_id_int})

    for db_idx in range(1, db.current_db_index + 1):
        storage = db.dbs.get(f"storage_{db_idx}")
        if storage is None:
            continue
        res = await storage["movie"].update_one(
            {"telegram.id": encoded_id},
            {"$set": {"telegram.$.media_info": media_info}},
        )
        if getattr(res, "modified_count", 0):
            return True
        res = await storage["movie"].update_one(
            {"telegram.origin_chat_id": origin_chat, "telegram.origin_msg_id": msg_id_int},
            {"$set": {"telegram.$.media_info": media_info}},
        )
        if getattr(res, "modified_count", 0):
            return True
        res = await storage["tv"].update_one(
            {"seasons.episodes.telegram.id": encoded_id},
            {"$set": {"seasons.$[].episodes.$[].telegram.$[q].media_info": media_info}},
            array_filters=[{"q.id": encoded_id}],
        )
        if getattr(res, "modified_count", 0):
            return True
        res = await storage["tv"].update_one(
            {"seasons.episodes.telegram": {"$elemMatch": {"origin_chat_id": origin_chat, "origin_msg_id": msg_id_int}}},
            {"$set": {"seasons.$[].episodes.$[].telegram.$[q].media_info": media_info}},
            array_filters=[{"q.origin_chat_id": origin_chat, "q.origin_msg_id": msg_id_int}],
        )
        if getattr(res, "modified_count", 0):
            return True
    return False


file_queue = Queue()
db_lock = Lock()
reply_queue = Queue()
STATUS_EDIT_MIN_INTERVAL = 1.0

METADATA_FAILED_TEXT = (
    "⚠️ <b>Metadata failed</b>\n"
    "<code>{title}</code>\n\n"
    "I could not find any usable movie/series metadata for this file. "
    "Please resend it with an IMDb/TMDb link in the caption, or use a clearer filename like "
    "<code>Movie Name 2024 1080p</code> / <code>Show.Name.S01E01</code>."
)

TORRENT_METADATA_FAILED_TEXT = (
    "⚠️ <b>Metadata failed</b>\n"
    "<code>{title}</code>\n\n"
    "I could not find any usable movie/series metadata for this torrent. "
    "Please resend it with an IMDb/TMDb link in the caption, or use a clearer torrent/file name like "
    "<code>Movie Name 2024 1080p</code> / <code>Show.Name.S01E01</code>."
)

VIDEO_EXTENSIONS = tuple(f".{extension}" for extension in MEDIA_VIDEO_EXTENSIONS)


def _telegram_user_name(user) -> str:
    if not user:
        return "Telegram User"
    return telegram_user_display_name(
        getattr(user, "first_name", None),
        getattr(user, "last_name", None),
        getattr(user, "username", None),
        getattr(user, "id", None),
    )


def _requester_from_callback(callback_query: CallbackQuery) -> dict:
    user = callback_query.from_user
    if not user:
        return {}
    return {
        "user_id": user.id,
        "first_name": user.first_name,
        "last_name": user.last_name,
        "username": user.username,
        "name": _telegram_user_name(user),
    }


async def _edit_status(chat_id: int | None, msg_id: int | None, text: str) -> None:
    if not chat_id or not msg_id:
        return
    try:
        from Backend.pyrofork.bot import StreamBot
        await StreamBot.edit_message_text(
            chat_id=int(chat_id),
            message_id=int(msg_id),
            text=text,
            parse_mode=ParseMode.HTML,
        )
    except Exception as e:
        LOGGER.debug(f"Could not edit ingest status message {msg_id}: {e}")


async def _delete_status(chat_id: int | None, msg_id: int | None) -> None:
    if not chat_id or not msg_id:
        return
    try:
        from Backend.pyrofork.bot import StreamBot
        await StreamBot.delete_messages(chat_id=int(chat_id), message_ids=int(msg_id))
    except Exception as e:
        LOGGER.debug(f"Could not delete ingest status message {msg_id}: {e}")


async def _send_status_message(message: Message, title: str, position: int | None) -> tuple[int | None, int | None]:
    try:
        sent = await message.reply_text(
            _format_queue_status("queued", title, position=position),
            quote=True,
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
        return int(sent.chat.id), int(sent.id)
    except FloodWait as e:
        LOGGER.info(f"FloodWait in ingest status reply: sleeping for {e.value}s")
        await asleep(e.value)
        return await _send_status_message(message, title, position)
    except Exception as e:
        LOGGER.debug(f"Could not create ingest status message for {getattr(message, 'id', None)}: {e}")
        return None, None


def _format_queue_status(state: str, title: str, position: int | None = None, reason: str | None = None) -> str:
    parts = [f"📥 <b>Ingestion {escape(state)}</b>", f"<code>{escape(title)}</code>"]
    if position:
        parts.append(f"Queue position: <code>{position}</code>")
    if reason:
        parts.append(f"Reason: <code>{escape(reason[:220])}</code>")
    return "\n".join(parts)


async def _set_status(job: dict, state: str, reason: str | None = None, force: bool = False) -> None:
    title = job.get("display_name") or job.get("title") or job.get("file_name") or "unknown"
    text = _format_queue_status(state, title, position=job.get("queue_position"), reason=reason)
    if text == job.get("_last_status_text"):
        return
    now = monotonic()
    last_at = float(job.get("_last_status_at") or 0)
    if not force and last_at and now - last_at < STATUS_EDIT_MIN_INTERVAL:
        await asleep(STATUS_EDIT_MIN_INTERVAL - (now - last_at))
    await _edit_status(job.get("status_chat_id"), job.get("status_msg_id"), text)
    job["_last_status_text"] = text
    job["_last_status_at"] = monotonic()


async def _finalize_failed_status_or_reply(job: dict, reason: str) -> None:
    if job.get("status_chat_id") and job.get("status_msg_id"):
        title = job.get("display_name") or job.get("title") or job.get("file_name") or "unknown"
        template = TORRENT_METADATA_FAILED_TEXT if job.get("source_type") == "torrent" else METADATA_FAILED_TEXT
        text = f"{template.format(title=escape(title))}\n\nReason: <code>{escape(str(reason)[:120])}</code>"
        if job.get("source_type") != "torrent":
            text += f"\n\n{escape(analyze_metadata_failure(job.get('file_name') or title))}"
        await _edit_status(job.get("status_chat_id"), job.get("status_msg_id"), text)
        job["_last_status_text"] = text
        job["_last_status_at"] = monotonic()
        return
    await _send_metadata_failed_reply(job, reason)


async def _enqueue_ingest_job(message: Message, job: dict) -> None:
    title = job.get("display_name") or job.get("title") or job.get("file_name") or "unknown"
    # Capture who put this file in the channel (Insights "Uploaded by").
    if "uploader" not in job:
        try:
            from Backend.helper.uploader import uploader_from_message

            job["uploader"] = uploader_from_message(message)
        except Exception:
            job["uploader"] = None
    position = file_queue.qsize() + 1
    status_chat_id, status_msg_id = await _send_status_message(message, title, position)
    job.update({
        "queue_position": position,
        "status_chat_id": status_chat_id,
        "status_msg_id": status_msg_id,
        "message": message,
        "_last_status_text": _format_queue_status("queued", title, position=position) if status_msg_id else None,
        "_last_status_at": monotonic() if status_msg_id else 0,
    })
    await file_queue.put(job)


async def _send_metadata_failed_reply(job: dict, reason: str) -> None:
    chat_id = job.get("chat_id")
    msg_id = job.get("original_msg_id") or job.get("msg_id")
    if not chat_id or not msg_id:
        return

    title = job.get("display_name") or job.get("title") or job.get("file_name") or "unknown"
    template = TORRENT_METADATA_FAILED_TEXT if job.get("source_type") == "torrent" else METADATA_FAILED_TEXT
    text = f"{template.format(title=escape(title))}\n\nReason: <code>{escape(str(reason)[:120])}</code>"

    try:
        from Backend.pyrofork.bot import StreamBot
        await StreamBot.send_message(
            chat_id=int(chat_id),
            text=text,
            reply_to_message_id=int(msg_id),
            parse_mode=ParseMode.HTML,
            disable_web_page_preview=True,
        )
    except FloodWait as e:
        LOGGER.info(f"FloodWait in metadata failure reply: sleeping for {e.value}s")
        await asleep(e.value)
        await _send_metadata_failed_reply(job, reason)
    except Exception as e:
        LOGGER.error(f"Failed to send metadata failure reply: {e}")


async def _metadata_for_job(job: dict) -> dict | None:
    if job.get("metadata_info"):
        return dict(job["metadata_info"])
    title = job.get("title") or job.get("file_name") or "unknown"
    return await metadata(
        clean_filename(title),
        int(job["channel"]),
        int(job["msg_id"]),
        override_id=job.get("override_id"),
        season_hint=job.get("season_hint"),
    )


async def _process_ingest_job(job: dict) -> None:
    title = job.get("title") or job.get("file_name") or "unknown"

    await _set_status(job, "processing metadata")
    await _set_status(job, "matching movie/series")
    metadata_info = await _metadata_for_job(job)
    if metadata_info is None:
        match_details = pop_match_failure(job.get("channel"), job.get("msg_id"))
        reason = match_details.get("match_rejection_reason") or "metadata_failed"
        if match_details:
            job["match_details"] = match_details
        await _finalize_failed_status_or_reply(job, reason)
        if job.get("source_type") == "telegram" and job.get("channel") and job.get("msg_id"):
            try:
                from Backend.pyrofork.bot import StreamBot as _skip_client
                skip_task = None
                try:
                    msg_ref = await _skip_client.get_messages(int(job["channel"]), int(job["msg_id"]))
                    if msg_ref:
                        skip_task = create_task(route_to_skip_channel(_skip_client, msg_ref))
                except Exception as skip_err:
                    LOGGER.debug(f"Skip-channel route skipped: {skip_err}")
                if skip_task:
                    skip_task.add_done_callback(lambda t: t.exception() and LOGGER.debug(f"Skip route failed: {t.exception()}"))
            except Exception:
                pass
        LOGGER.warning(f"Metadata failed for queued {job.get('source_type')} item: {title} (ID: {job.get('msg_id')})")
        return

    if job.get("source_type") == "telegram":
        finalized_name = finalize_media_name(
            job.get("display_name") or title,
            is_split=bool(metadata_info.get("group_key")),
        )
        job["display_name"] = finalized_name

    if job.get("source_type") == "torrent":
        torrent = job.get("torrent") or {}
        encoded_string = await encode_string({
            "source_type": "torrent",
            "chat_id": int(job["channel"]),
            "msg_id": int(job["msg_id"]),
            "info_hash": torrent.get("info_hash"),
            "file_idx": torrent.get("file_idx"),
            "name": torrent.get("file_name"),
        })
        metadata_info.update({
            "source_type": "torrent",
            "encoded_string": encoded_string,
            "info_hash": torrent.get("info_hash"),
            "file_idx": torrent.get("file_idx"),
            "sources": torrent.get("sources") or [],
            "filename": torrent.get("file_name") or title,
            "video_size": torrent.get("video_size"),
            "origin_chat_id": int(job["chat_id"]),
            "origin_msg_id": int(job["msg_id"]),
            "torrent_private": bool(torrent.get("torrent_private", False)),
            "torrent_source_uri": torrent.get("torrent_source_uri"),
            "torrent_file_chat_id": torrent.get("torrent_file_chat_id"),
            "torrent_file_msg_id": torrent.get("torrent_file_msg_id"),
        })

    if job.get("source_type") == "youtube":
        youtube = job.get("youtube") or {}
        youtube_id = str(youtube.get("youtube_id") or "").strip()
        encoded_string = await encode_string({
            "source_type": "youtube",
            "chat_id": int(job["channel"]),
            "msg_id": int(job["msg_id"]),
            "youtube_id": youtube_id,
            "name": job.get("file_name") or title,
        })
        metadata_info.update({
            "source_type": "youtube",
            "encoded_string": encoded_string,
            "youtube_id": youtube_id,
            "filename": job.get("file_name") or title,
            "video_size": None,
            "origin_chat_id": int(job["chat_id"]),
            "origin_msg_id": int(job["msg_id"]),
        })

    uploader = job.get("uploader")
    if uploader:
        metadata_info["uploader"] = uploader
    for attr in ("dc_id", "file_size", "mime_type"):
        if job.get(attr) is not None and metadata_info.get(attr) is None:
            metadata_info[attr] = job[attr]

    await _set_status(job, "indexing stream")
    insert_status: dict = {}
    updated_id = await db.insert_media(
        metadata_info,
        channel=int(job["channel"]),
        msg_id=int(job["msg_id"]),
        size=job.get("size") or "",
        name=job.get("display_name") or title,
        raw_size=int(job.get("file_size") or job.get("raw_size") or 0),
        status=insert_status,
    )
    if not updated_id:
        reason = "database_insert_failed"
        if job.get("status_chat_id") and job.get("status_msg_id"):
            await _set_status(job, "failed", reason=reason, force=True)
        else:
            await _send_metadata_failed_reply(job, reason)
        LOGGER.info("Queued update failed due to validation/database errors.")
    elif insert_status.get("duplicate_skipped"):
        LOGGER.info(f"Duplicate protection: deleting duplicate message {job.get('msg_id')} from channel {job.get('channel')}.")
        create_task(delete_message(int(f"-100{int(job['channel'])}"), int(job["msg_id"])))
        if job.get("status_chat_id") and job.get("status_msg_id"):
            await _delete_status(job.get("status_chat_id"), job.get("status_msg_id"))
    else:
        LOGGER.info(f"{metadata_info['media_type']} updated with ID: {updated_id}")
        announce_new_media(metadata_info)
        if job.get("source_type") == "telegram" and job.get("channel") and job.get("msg_id"):
            from Backend.pyrofork.bot import StreamBot as _stamp_client
            _stamp_msg = job.pop("message", None)
            create_task(
                stamp_caption_by_ref(
                    _stamp_client,
                    job["channel"],
                    job["msg_id"],
                    metadata_info,
                    message=_stamp_msg,
                )
            )
            # Ingest-time prewarm: fetch the head + tail + container index so
            # the FIRST viewer of this upload gets an instant start (same
            # machinery the quality-picker prebuffer uses).
            create_task(_prepare_new_media(job))
        try:
            await mark_uploaded_for_media(metadata_info)
        except Exception as e:
            LOGGER.debug(f"Could not update request status for {metadata_info.get('title')}: {e}")
        await _set_status(job, "preparing reply")
        await reply_queue.put({
            "chat_id": job["chat_id"],
            "msg_id": job["original_msg_id"],
            "metadata_info": metadata_info,
            "title": job.get("display_name") or title,
            "size": job.get("size") or "",
            "status_chat_id": job.get("status_chat_id"),
            "status_msg_id": job.get("status_msg_id"),
        })


async def _prepare_new_media(job: dict) -> None:
    """Background: prewarm head/tail/index for a freshly ingested telegram file.

    Mirrors the picker-prebuffer sequence (stremio_routes._trigger_picker_prebuffer):
    reuses the main StreamBot's warm MTProto session — no throwaway client, no
    extra auth. Best-effort: every failure is swallowed; the single-flight
    guards inside prefetch_stream_head / build_media_index dedupe against the
    picker path if a viewer arrives first.
    """
    try:
        from Backend.config import Telegram
        if not bool(getattr(Telegram, "INGEST_PREWARM_ENABLED", True)):
            return
        if job.get("source_type") not in (None, "telegram"):
            return
        chat_id = job.get("chat_id")
        msg_id = job.get("msg_id")
        if not chat_id or not msg_id:
            return

        from Backend.fastapi.routes.stream_routes import get_streamer
        from Backend.helper.custom_dl import HEAD_CACHE, TAIL_CACHE, prefetch_stream_head, prefetch_file_tail
        from Backend.helper import media_index

        streamer = get_streamer(0)
        file_id = await streamer.get_file_properties(chat_id=int(chat_id), message_id=int(msg_id))
        if not file_id:
            return
        LOGGER.info("Ingest prewarm: preparing (%s, %s)", chat_id, msg_id)
        await prefetch_stream_head(file_id, streamer, chat_id=int(chat_id), message_id=int(msg_id), warm_spill=True)
        try:
            await prefetch_file_tail(file_id, streamer, chat_id=int(chat_id), message_id=int(msg_id))
        except Exception as e:
            LOGGER.debug("Ingest prewarm tail skipped for (%s, %s): %s", chat_id, msg_id, e)
        try:
            head_bytes = await HEAD_CACHE.get_head(int(chat_id), int(msg_id), 0, 1024 * 1024)
            tail_bytes = None
            async with TAIL_CACHE._lock:
                tail_entry = TAIL_CACHE._cache.get((int(chat_id), int(msg_id)))
                if tail_entry:
                    tail_bytes = tail_entry[1]
            parsed_media_info = None
            if head_bytes:
                try:
                    from Backend.helper.dataplane_client import DataplaneClient
                    dp_client = DataplaneClient()
                    if dp_client.is_socket_present:
                        async with dp_client:
                            dp_probe = await dp_client.probe_bytes(
                                head_bytes,
                                tail=tail_bytes or b"",
                                file_size=int(getattr(file_id, "file_size", 0) or 0),
                            )
                        if isinstance(dp_probe, dict) and dp_probe:
                            parsed_media_info = dp_probe.get("media_info") or dp_probe
                except Exception as dp_exc:
                    LOGGER.debug("Dataplane probe_bytes skipped for (%s, %s): %s", chat_id, msg_id, dp_exc)
            if not parsed_media_info:
                parsed_media_info = parse_container_media_info(head_bytes, tail_bytes)
            if parsed_media_info:
                encoded_id = (job.get("metadata_info") or {}).get("encoded_string")
                await _persist_media_info(int(chat_id), int(msg_id), parsed_media_info, encoded_id=encoded_id)
        except Exception as e:
            LOGGER.debug("Ingest media_info parse skipped for (%s, %s): %s", chat_id, msg_id, e)
        try:
            _idx_sess = await streamer._get_media_session(file_id)
            _idx_loc = await streamer._get_location(file_id)
        except Exception:
            _idx_sess = None
            _idx_loc = None
        await media_index.build_media_index(
            file_id, streamer, chat_id=int(chat_id), message_id=int(msg_id),
            media_session=_idx_sess, location=_idx_loc,
        )
    except Exception as e:
        LOGGER.debug("Ingest prewarm failed for msg %s: %s", job.get("msg_id"), e)


async def process_file():
    while True:
        job = await file_queue.get()
        try:
            async with db_lock:
                if isinstance(job, dict):
                    await _process_ingest_job(job)
                else:
                    metadata_info, channel, msg_id, size, title, chat_id, original_msg_id = job
                    updated_id = await db.insert_media(
                        metadata_info,
                        channel=channel,
                        msg_id=msg_id,
                        size=size,
                        name=title,
                        raw_size=0,
                    )
                    if updated_id:
                        LOGGER.info(f"{metadata_info['media_type']} updated with ID: {updated_id}")
                        announce_new_media(metadata_info)
                        try:
                            await mark_uploaded_for_media(metadata_info)
                        except Exception:
                            pass
                        await reply_queue.put({
                            "chat_id": chat_id,
                            "msg_id": original_msg_id,
                            "metadata_info": metadata_info,
                            "title": title,
                            "size": size,
                            "status_chat_id": None,
                            "status_msg_id": None,
                        })
                    else:
                        LOGGER.info("Update failed due to validation errors.")
        except Exception as e:
            LOGGER.exception(f"Ingestion worker failed: {e}")
        finally:
            file_queue.task_done()


async def send_reply_messages():
    from Backend.pyrofork.bot import StreamBot

    while True:
        reply_job = await reply_queue.get()
        if isinstance(reply_job, dict):
            chat_id = reply_job["chat_id"]
            msg_id = reply_job["msg_id"]
            metadata_info = reply_job["metadata_info"]
            title = reply_job.get("title") or ""
            size = reply_job.get("size") or ""
            status_chat_id = reply_job.get("status_chat_id")
            status_msg_id = reply_job.get("status_msg_id")
        else:
            chat_id, msg_id, metadata_info, title, size = reply_job
            status_chat_id = None
            status_msg_id = None
        try:
            base_url = Telegram.BASE_URL.rstrip("/")
            token = Telegram.DEFAULT_ADDON_TOKEN
            imdb_id = metadata_info.get("imdb_id", "")
            tmdb_id = metadata_info.get("tmdb_id") or metadata_info.get("moviedb_id")
            media_type = metadata_info.get("media_type", "movie")
            movie_title = metadata_info.get("title", "Unknown")
            year = metadata_info.get("year", "")
            quality = metadata_info.get("quality", "")
            encoded_string = metadata_info.get("encoded_string", "")
            rating = metadata_info.get("rate", "")
            source_type = metadata_info.get("source_type", "telegram")

            if imdb_id:
                if media_type == "tv":
                    season = metadata_info.get("season_number", 1)
                    episode = metadata_info.get("episode_number", 1)
                    stremio_link = f"{base_url}/stremio/open/series/{imdb_id}?season={season}&episode={episode}"
                else:
                    stremio_link = f"{base_url}/stremio/open/movie/{imdb_id}"
            else:
                stremio_link = f"{base_url}/stremio/{token}/configure" if token else f"{base_url}/stremio"

            nuvio_link = None
            if Telegram.NUVIO_WATCH_ENABLED:
                try:
                    nuvio_link = build_nuvio_bridge_url(
                        base_url=base_url,
                        media_type=media_type,
                        imdb_id=imdb_id,
                        tmdb_id=tmdb_id,
                        season=metadata_info.get("season_number") if media_type in {"tv", "series"} else None,
                        episode=metadata_info.get("episode_number") if media_type in {"tv", "series"} else None,
                    )
                except (TypeError, ValueError) as e:
                    LOGGER.debug(f"Nuvio watch link unavailable for {movie_title}: {e}")

            if source_type == "telegram" and encoded_string and token:
                direct_stream = f"{base_url}/dl/{token}/{encoded_string}/video.mkv"
                vlc_page = f"{base_url}/vlc/{token}/{encoded_string}"
            else:
                direct_stream = "N/A"
                vlc_page = None

            rating_str = f"⭐ {rating}" if rating else ""
            detail_line = " | ".join(
                str(part)
                for part in (rating_str, quality, size)
                if part
            )
            if source_type == "torrent":
                help_note = "🧲 Torrent stream. Playback speed depends on seeders/peers.\n\n"
                stream_note = ""
            elif source_type == "youtube":
                help_note = "▶️ YouTube stream. Plays inside Stremio via YouTube (quality Auto + captions in the player).\n\n"
                stream_note = ""
            else:
                help_note = (
                    "⚠️ If streaming is slow or not loading, turn on 🌐 Cloudflare WARP and try again.\n\n"
                    "⏪ If seeking/jumping through the video goes back to the beginning on 📺 TV or 📱 mobile. "
                    "Try another file or use VLC Player / Windows\n\n"
                    "🛠️ Facing any issues? Just type them here and I'll help!\n\n"
                )
                stream_note = f"▶️ <b>Direct Stream Link:</b>\n<code>{direct_stream}</code>"
            if media_type == "tv":
                season = int(metadata_info.get("season_number", 0) or 0)
                episode = int(metadata_info.get("episode_number", 0) or 0)
                ep_title = metadata_info.get("episode_title", "")
                if metadata_info.get("season_pack"):
                    episode_count = int(metadata_info.get("season_pack_episode_count", 0) or 0)
                    reply_text = (
                        f"🎬 <b>{movie_title}</b>"
                        f"{f' ({year})' if year else ''}\n"
                        f"📺 Season {season:02d} Pack"
                        f"{f' | {episode_count} episodes' if episode_count else ''}\n"
                        f"{detail_line}\n\n"
                        f"{help_note}"
                        f"{stream_note}"
                    )
                else:
                    reply_text = (
                        f"🎬 <b>{movie_title}</b>"
                        f"{f' ({year})' if year else ''}\n"
                        f"📺 S{season:02d}E{episode:02d}"
                        f"{f' - {ep_title}' if ep_title else ''}\n"
                        f"{detail_line}\n\n"
                        f"{help_note}"
                        f"{stream_note}"
                    )
            else:
                reply_text = (
                    f"🎬 <b>{movie_title}</b>"
                    f"{f' ({year})' if year else ''}\n"
                    f"{detail_line}\n\n"
                    f"{help_note}"
                    f"{stream_note}"
                )

            buttons_row = []
            try:
                watch_request_id = await db.create_watch_link_request({
                    "stremio_link": stremio_link,
                    "nuvio_link": nuvio_link,
                    "media_title": movie_title,
                    "media_type": media_type,
                    "imdb_id": imdb_id,
                    "tmdb_id": tmdb_id,
                    "season_number": metadata_info.get("season_number"),
                    "episode_number": metadata_info.get("episode_number"),
                    "source_type": source_type,
                    "origin_chat_id": chat_id,
                    "origin_msg_id": msg_id,
                })
                watch_data = watch_callback_data(watch_request_id)
                if callback_data_fits(watch_data):
                    buttons_row.append(InlineKeyboardButton("▶️ Watch in Stremio", callback_data=watch_data))
                else:
                    buttons_row.append(InlineKeyboardButton("▶️ Watch in Stremio", url=stremio_link))
                if nuvio_link:
                    nuvio_data = nuvio_callback_data(watch_request_id)
                    if callback_data_fits(nuvio_data):
                        buttons_row.append(InlineKeyboardButton("▶️ Watch in Nuvio", callback_data=nuvio_data))
                    else:
                        buttons_row.append(InlineKeyboardButton("▶️ Watch in Nuvio", url=nuvio_link))
            except Exception as e:
                LOGGER.warning(f"Could not create watch callback link, falling back to direct URL: {e}")
                buttons_row.append(InlineKeyboardButton("▶️ Watch in Stremio", url=stremio_link))
                if nuvio_link:
                    buttons_row.append(InlineKeyboardButton("▶️ Watch in Nuvio", url=nuvio_link))

            button_rows = [buttons_row]
            if vlc_page:
                button_rows.append([InlineKeyboardButton("🎬 Watch in VLC", url=vlc_page)])
            if source_type == "torrent" and metadata_info.get("info_hash"):
                button_rows.append([
                    InlineKeyboardButton(
                        "⬇️ Download to VPS",
                        callback_data=torrent_download_callback_data(metadata_info["info_hash"]),
                    )
                ])
            buttons = InlineKeyboardMarkup(button_rows)

            await StreamBot.send_message(
                chat_id=chat_id,
                text=reply_text,
                reply_to_message_id=msg_id,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
                reply_markup=buttons,
            )
            await _delete_status(status_chat_id, status_msg_id)
            LOGGER.info(f"Sent stream link reply for: {movie_title}")
        except FloodWait as e:
            LOGGER.info(f"FloodWait in reply: sleeping for {e.value}s")
            await asleep(e.value)
            await reply_queue.put(reply_job)
        except Exception as e:
            LOGGER.error(f"Failed to send reply message: {e}")
            await _edit_status(
                status_chat_id,
                status_msg_id,
                _format_queue_status("failed", title or "unknown", reason="final_reply_failed"),
            )
        reply_queue.task_done()


try:
    from asyncio import get_running_loop
    get_running_loop()
    create_task(process_file())
    create_task(send_reply_messages())
except RuntimeError:
    pass


def _is_video_document(message: Message) -> bool:
    return bool(
        message.document and (
            (message.document.mime_type and message.document.mime_type.startswith("video/")) or
            (message.document.file_name and message.document.file_name.lower().endswith(VIDEO_EXTENSIONS)) or
            parse_split_info(message.caption or message.document.file_name or "")
        )
    )


def _manual_channel(chat_id: int) -> bool:
    normalized = str(chat_id).replace("-100", "")
    return normalized in {
        str(channel).strip().replace("-100", "")
        for channel in SettingsManager.current().manual_channels
    }


def _metadata_base_from_document(document: dict) -> dict:
    return {
        "tmdb_id": document.get("tmdb_id"),
        "imdb_id": document.get("imdb_id"),
        "title": document.get("title") or "",
        "year": document.get("release_year") or 0,
        "rate": document.get("rating") or 0,
        "description": document.get("description") or "",
        "poster": document.get("poster") or "",
        "backdrop": document.get("backdrop") or "",
        "logo": document.get("logo") or "",
        "genres": document.get("genres") or [],
        "cast": document.get("cast") or [],
        "runtime": str(document.get("runtime") or ""),
        "original_language": document.get("original_language"),
        "origin_country": document.get("origin_country") or [],
    }


async def _enqueue_personal_session(client: Client, message: Message, session: dict) -> None:
    resolved = await resolve_telegram_message(
        client,
        chat_id=str(message.chat.id).replace("-100", ""),
        msg_id=message.id,
    )
    document = await db.get_document(
        session["media_type"],
        int(session["tmdb_id"]),
        int(session["db_index"]),
    )
    if not document:
        raise ValueError("The active Manual Upload Session title no longer exists.")

    quality = resolved.get("quality") or session.get("quality") or "HD"
    split_key = resolved.get("split_key")
    metadata_info = _metadata_base_from_document(document)
    metadata_info.update({
        "media_type": session["media_type"],
        "quality": quality,
        "encoded_string": await encode_string({
            "chat_id": int(resolved["chat_id"]),
            "msg_id": int(resolved["msg_id"]),
        }),
        "group_key": f"manual:{resolved['chat_id']}:{quality}:{split_key}" if split_key else None,
        "part_number": resolved.get("part_number"),
        "is_anime": bool(document.get("is_anime")),
    })

    if session["media_type"] == "tv":
        season_number = int(session["season"])
        episode_number = await manual_session_manager.assign_episode(
            document,
            season_number,
            explicit_episode=session.get("episode"),
            split_key=split_key,
        )
        metadata_info.update({
            "season_number": season_number,
            "episode_number": episode_number,
            "episode_title": f"S{season_number:02d}E{episode_number:02d}",
            "episode_backdrop": metadata_info.get("backdrop") or "",
            "episode_overview": "",
            "episode_released": "",
        })

    await _enqueue_ingest_job(message, {
        "source_type": "telegram",
        "source_key": f"telegram:{message.chat.id}:{message.id}",
        "channel": int(resolved["chat_id"]),
        "chat_id": int(message.chat.id),
        "msg_id": int(message.id),
        "original_msg_id": int(message.id),
        "title": resolved["name"],
        "file_name": resolved["name"],
        "display_name": resolved["name"],
        "size": resolved["size"],
        "file_size": int(resolved.get("raw_size") or 0),
        "metadata_info": metadata_info,
        "message": message,
    })


def _is_torrent_document(message: Message) -> bool:
    return bool(
        message.document and (
            (message.document.file_name and message.document.file_name.lower().endswith(".torrent")) or
            message.document.mime_type == "application/x-bittorrent"
        )
    )


def _is_subtitle_document(message: Message) -> bool:
    return bool(message.document and is_subtitle_file(message.document.file_name or ""))


def _message_text(message: Message) -> str:
    return message.text or message.caption or ""


def _torrent_title(item: TorrentItem, text: str) -> str:
    title = item.file_name or item.display_name
    if title and title != item.info_hash:
        return title

    cleaned_text = text
    for magnet in extract_magnet_links(text):
        cleaned_text = cleaned_text.replace(magnet, " ")
    cleaned_text = remove_urls(cleaned_text).strip()
    return cleaned_text or item.display_name


@Client.on_callback_query(filters.regex(r"^tdl_([a-fA-F0-9]{40})$"))
async def torrent_download_callback(client: Client, callback_query: CallbackQuery):
    try:
        info_hash = callback_query.matches[0].group(1).lower()
        requester_id = callback_query.from_user.id if callback_query.from_user else None
        message = callback_query.message
        if not message:
            return await callback_query.answer("Missing status message.", show_alert=True)

        ok, text, _ = await TORRENT_DOWNLOAD_MANAGER.queue_from_info_hash(
            client=client,
            info_hash=info_hash,
            requester_user_id=requester_id,
            status_message_chat_id=message.chat.id,
            status_message_id=message.id,
        )
        await callback_query.answer(text, show_alert=not ok)
    except Exception as e:
        LOGGER.error(f"Torrent download callback failed: {e}")
        await callback_query.answer("Could not queue torrent download.", show_alert=True)


@Client.on_callback_query(filters.regex(r"^watch_([A-Za-z0-9_-]{6,24})$"))
async def watch_link_callback(client: Client, callback_query: CallbackQuery):
    request_id = callback_query.matches[0].group(1)
    await _deliver_watch_link_callback(client, callback_query, request_id, "stremio")


@Client.on_callback_query(filters.regex(r"^nuvio_([A-Za-z0-9_-]{6,24})$"))
async def nuvio_link_callback(client: Client, callback_query: CallbackQuery):
    request_id = callback_query.matches[0].group(1)
    await _deliver_watch_link_callback(client, callback_query, request_id, "nuvio")


async def _deliver_watch_link_callback(
    client: Client,
    callback_query: CallbackQuery,
    request_id: str,
    platform: str,
):
    requester = _requester_from_callback(callback_query)
    if not requester.get("user_id"):
        return await callback_query.answer("Could not identify your Telegram account.", show_alert=True)

    try:
        watch_request = await db.mark_watch_link_requested(request_id, requester, platform=platform)
        if not watch_request:
            return await callback_query.answer("This watch link expired. Please use a newer post.", show_alert=True)

        platform_name = "Nuvio" if platform == "nuvio" else "Stremio"
        link_key = "nuvio_link" if platform == "nuvio" else "stremio_link"
        watch_url = watch_request.get(link_key)
        if not watch_url:
            await db.mark_watch_link_delivery(request_id, "failed", "watch link unavailable", platform=platform)
            return await callback_query.answer(
                f"{platform_name} link is unavailable for this title.",
                show_alert=True,
            )

        await db.update_user_interaction(
            int(requester["user_id"]),
            requester.get("first_name") or requester.get("name") or f"User {requester['user_id']}",
            requester.get("username"),
        )

        title = watch_request.get("media_title") or "this title"
        media_type = watch_request.get("media_type") or "media"
        season = watch_request.get("season_number")
        episode = watch_request.get("episode_number")
        episode_text = ""
        if media_type == "tv" and season and episode:
            episode_text = f"\n📺 S{int(season):02d}E{int(episode):02d}"

        platform_note = f"Tap the button below to open this title in {platform_name}."
        if platform == "nuvio" and media_type == "tv" and season and episode:
            platform_note += " Nuvio opens the series page; select the episode there."

        message = callback_query.message
        target_chat_id = message.chat.id if message else int(requester["user_id"])
        reply_to_message_id = message.id if message else None
        await client.send_message(
            chat_id=target_chat_id,
            text=(
                f"▶️ <b>Watch in {platform_name}</b>\n\n"
                f"🎬 <b>{escape(str(title))}</b>{episode_text}\n\n"
                f"{platform_note}"
            ),
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton(f"▶️ Watch in {platform_name}", url=watch_url)]
            ]),
            disable_web_page_preview=True,
            reply_to_message_id=reply_to_message_id,
        )
        await db.mark_watch_link_delivery(request_id, "sent", platform=platform)
        await callback_query.answer(f"{platform_name} link posted in the channel.", show_alert=False)
    except Exception as e:
        LOGGER.warning(f"Could not deliver {platform} watch link callback {request_id}: {e}")
        try:
            await db.mark_watch_link_delivery(request_id, "failed", str(e), platform=platform)
        except Exception:
            pass
        await callback_query.answer("Could not post the watch link. Please try again.", show_alert=True)


async def _queue_torrent_item(message: Message, item: TorrentItem, override_id: str | None) -> bool:
    channel = int(str(message.chat.id).replace("-100", ""))
    msg_id = message.id
    raw_text = _message_text(message)
    title = _torrent_title(item, raw_text)
    if not title or title == item.info_hash:
        return False

    display_title = remove_urls(item.file_name or title)
    if display_title and not display_title.lower().endswith(VIDEO_EXTENSIONS):
        display_title += ".mkv"

    await _enqueue_ingest_job(message, {
        "source_type": "torrent",
        "source_key": f"torrent:{message.chat.id}:{msg_id}:{item.info_hash}:{item.file_idx}",
        "item_key": f"{item.info_hash}:{item.file_idx}",
        "channel": channel,
        "chat_id": int(message.chat.id),
        "msg_id": msg_id,
        "original_msg_id": message.id,
        "title": title,
        "file_name": item.file_name or display_title,
        "display_name": display_title or title,
        "size": item.size_text,
        "override_id": override_id,
        "message": message,
        "torrent": {
            "info_hash": item.info_hash,
            "file_idx": item.file_idx,
            "sources": item.sources,
            "file_name": item.file_name or display_title,
            "video_size": item.size_bytes,
            "torrent_private": bool(item.is_private),
            "torrent_source_uri": item.source_uri,
            "torrent_file_chat_id": int(message.chat.id) if not item.source_uri and _is_torrent_document(message) else None,
            "torrent_file_msg_id": int(msg_id) if not item.source_uri and _is_torrent_document(message) else None,
        },
    })
    db.queue_torrent_stats_refresh(
        item.info_hash,
        item.sources,
        torrent_private=bool(item.is_private),
    )
    return True


async def _youtube_title(video_id: str, text: str) -> str:
    """Matcher title intent for a YouTube link: cleaned caption first,
    YouTube oEmbed title as fallback."""
    cleaned = remove_urls(strip_youtube_urls(text or "")).strip()
    if cleaned:
        return cleaned
    try:
        oembed = await to_thread(fetch_youtube_oembed, video_id)
        if oembed and oembed.get("title"):
            return str(oembed["title"])
    except Exception as e:
        LOGGER.debug(f"YouTube oEmbed lookup failed for {video_id}: {e}")
    return f"YouTube {video_id}"


async def _queue_youtube_item(message: Message, video_id: str, override_id: str | None) -> bool:
    msg_id = message.id
    raw_text = _message_text(message)
    title = await _youtube_title(video_id, raw_text)
    if not title:
        return False

    display_title = remove_urls(title)
    await _enqueue_ingest_job(message, {
        "source_type": "youtube",
        "source_key": f"youtube:{message.chat.id}:{msg_id}:{video_id}",
        "item_key": f"youtube:{video_id}",
        "channel": int(str(message.chat.id).replace("-100", "")),
        "chat_id": int(message.chat.id),
        "msg_id": msg_id,
        "original_msg_id": message.id,
        "title": title,
        "file_name": display_title or title,
        "display_name": display_title or title,
        "size": "YouTube",
        "override_id": override_id,
        "message": message,
        "youtube": {
            "youtube_id": video_id,
            "watch_url": youtube_watch_url(video_id),
        },
    })
    return True


async def _handle_youtube_message(client: Client, message: Message) -> bool:
    del client
    text = _message_text(message)
    if not text:
        return False
    try:
        video_ids = extract_youtube_ids(text)
    except Exception as e:
        LOGGER.debug(f"YouTube link scan failed for message {message.id}: {e}")
        return False
    if not video_ids:
        return False

    override_id = extract_default_id(text)
    queued = 0
    for video_id in video_ids:
        try:
            if await _queue_youtube_item(message, video_id, override_id):
                queued += 1
        except Exception as e:
            LOGGER.warning(f"Failed to queue YouTube link {video_id} in message {message.id}: {e}")

    if queued == 0:
        LOGGER.warning(f"No supported YouTube links found in message {message.id}.")
        return True

    LOGGER.info(f"Queued {queued} YouTube stream(s) from message {message.id}.")
    return True


async def _handle_torrent_message(client: Client, message: Message) -> bool:
    text = _message_text(message)
    override_id = extract_default_id(text) if text else None
    items: list[TorrentItem] = []

    for magnet in extract_magnet_links(text):
        try:
            items.append(parse_magnet(magnet, fallback_name=None))
        except Exception as e:
            LOGGER.warning(f"Failed to parse magnet in message {message.id}: {e}")

    if _is_torrent_document(message):
        try:
            torrent_file = await client.download_media(message, in_memory=True)
            torrent_file.seek(0)
            items.extend(parse_torrent(torrent_file.read()))
            torrent_file.close()
        except Exception as e:
            LOGGER.warning(f"Failed to parse torrent document {message.id}: {e}")

    if not items:
        return False

    queued = 0
    for item in items:
        if await _queue_torrent_item(message, item, override_id):
            queued += 1

    if queued == 0:
        LOGGER.warning(f"No supported torrent video items found in message {message.id}.")
        return True

    LOGGER.info(f"Queued {queued} torrent stream(s) from message {message.id}.")
    return True


@Client.on_message(filters.channel & (filters.document | filters.video | filters.text))
async def file_receive_handler(client: Client, message: Message):
    if is_skip_channel(message):
        return
    is_manual = _manual_channel(message.chat.id)
    if str(message.chat.id) in Telegram.AUTH_CHANNEL or is_manual:
        try:
            if _is_subtitle_document(message):
                name = message.document.file_name or message.caption or "subtitle.srt"
                channel = int(str(message.chat.id).replace("-100", ""))
                ok = await ingest_subtitle(name, channel, int(message.id), caption=message.caption)
                await message.reply_text(
                    "✅ Subtitle indexed." if ok else "⚠️ Subtitle metadata match failed. Add IMDb/TMDb link in the caption or use a clearer subtitle filename.",
                    quote=True,
                    disable_web_page_preview=True,
                )
                return

            if await _handle_torrent_message(client, message):
                return

            if await _handle_youtube_message(client, message):
                return

            is_video_doc = _is_video_document(message)
            if message.video or is_video_doc:
                manual_session = manual_session_manager.current() if is_manual else None
                if is_manual and not manual_session:
                    await message.reply_text(
                        "No Manual Upload Session is active. Start one from Admin → Tools, then resend the file.",
                        quote=True,
                    )
                    return
                if manual_session and manual_session.get("kind") == "personal":
                    await _enqueue_personal_session(client, message, manual_session)
                    return

                file = message.video or message.document
                file_name = getattr(file, "file_name", None) or ""
                if file_name and file_name.lower().endswith(VIDEO_EXTENSIONS):
                    title = file_name
                else:
                    title = message.caption or file_name or "unknown"

                msg_id = message.id
                size = get_readable_file_size(file.file_size)
                channel = str(message.chat.id).replace("-100", "")

                # Background pre-cache to disk (optional, behind config flags)
                try:
                    if getattr(file, "file_unique_id", None) and getattr(file, "file_size", None):
                        create_task(
                            PRECACHE_MANAGER.enqueue(
                                client,
                                PrecacheJob(
                                    chat_id=int(message.chat.id),
                                    msg_id=int(msg_id),
                                    unique_id=str(file.file_unique_id),
                                    expected_size=int(file.file_size or 0),
                                ),
                            )
                        )
                except Exception as e:
                    LOGGER.debug(f"Precache enqueue failed for msg {msg_id}: {e}")

                title = finalize_media_name(title)

                if Backend.USE_DEFAULT_ID:
                    new_caption = (message.caption + "\n\n" + Backend.USE_DEFAULT_ID) if message.caption else Backend.USE_DEFAULT_ID
                    create_task(edit_message(chat_id=message.chat.id, msg_id=message.id, new_caption=new_caption))

                await _enqueue_ingest_job(message, {
                    "source_type": "telegram",
                    "source_key": f"telegram:{message.chat.id}:{msg_id}",
                    "channel": int(channel),
                    "chat_id": int(message.chat.id),
                    "msg_id": int(msg_id),
                    "original_msg_id": message.id,
                    "title": title,
                    "file_name": file_name or title,
                    "display_name": title,
                    "size": size,
                    **_extract_file_attrs(file),
                    "file_size": int(getattr(file, "file_size", 0) or 0),
                    "override_id": (
                        manual_session.get("default_id")
                        if manual_session and manual_session.get("kind") == "real"
                        else extract_default_id(message.caption) if message.caption else None
                    ),
                    "season_hint": manual_session.get("season") if manual_session else None,
                    "message": message,
                })
            else:
                await message.reply_text("> Not supported")
        except FloodWait as e:
            LOGGER.info(f"Sleeping for {str(e.value)}s")
            await asleep(e.value)
            await message.reply_text(
                text=f"Got Floodwait of {str(e.value)}s",
                disable_web_page_preview=True,
                parse_mode=ParseMode.MARKDOWN,
            )
    else:
        # Silent skip (upstream 7295126): replying here reaches non-authorized
        # channels on every message and sits outside the FloodWait guard.
        pass


@Client.on_edited_message(filters.channel & (filters.document | filters.video | filters.text))
async def file_edited_handler(client: Client, message: Message):
    if str(message.chat.id) in Telegram.AUTH_CHANNEL:
        try:
            if _is_subtitle_document(message):
                name = message.document.file_name or message.caption or "subtitle.srt"
                channel = int(str(message.chat.id).replace("-100", ""))
                ok = await ingest_subtitle(name, channel, int(message.id), caption=message.caption)
                if ok:
                    await message.reply_text("✅ Subtitle updated.", quote=True, disable_web_page_preview=True)
                return

            if await _handle_torrent_message(client, message):
                return

            if await _handle_youtube_message(client, message):
                return

            if message.video or _is_video_document(message):
                file = message.video or message.document
                title = message.caption or file.file_name
                msg_id = message.id
                size = get_readable_file_size(file.file_size)
                channel = str(message.chat.id).replace("-100", "")
                override_id = extract_default_id(message.caption) if message.caption else None

                # Pre-cache edited media too (in case the file itself changed)
                try:
                    if getattr(file, "file_unique_id", None) and getattr(file, "file_size", None):
                        create_task(
                            PRECACHE_MANAGER.enqueue(
                                client,
                                PrecacheJob(
                                    chat_id=int(message.chat.id),
                                    msg_id=int(msg_id),
                                    unique_id=str(file.file_unique_id),
                                    expected_size=int(file.file_size or 0),
                                ),
                            )
                        )
                except Exception as e:
                    LOGGER.debug(f"Precache enqueue failed for edited msg {msg_id}: {e}")

                if override_id:
                    LOGGER.info(f"Detected override ID '{override_id}' in edited message {msg_id}")
                    stream_id_hash = await encode_string({"chat_id": int(channel), "msg_id": msg_id})
                    await db.delete_media_by_stream_id(stream_id_hash)
                    title = finalize_media_name(title)
                    await _enqueue_ingest_job(message, {
                        "source_type": "telegram",
                        "source_key": f"telegram:{message.chat.id}:{msg_id}",
                        "channel": int(channel),
                        "chat_id": int(message.chat.id),
                        "msg_id": int(msg_id),
                        "original_msg_id": message.id,
                        "title": title,
                        "file_name": getattr(file, "file_name", None) or title,
                        "display_name": title,
                        "size": size,
                        **_extract_file_attrs(file),
                        "file_size": int(getattr(file, "file_size", 0) or 0),
                        "override_id": override_id,
                        "message": message,
                    })
        except Exception as e:
            LOGGER.error(f"Error handling edited generic file {message.id}: {e}")


@Client.on_deleted_messages(filters.channel)
async def file_deleted_handler(client: Client, messages: list[Message]):
    try:
        for message in messages:
            if message.chat and str(message.chat.id) in Telegram.AUTH_CHANNEL:
                channel = str(message.chat.id).replace("-100", "")
                msg_id = message.id
                try:
                    stream_id_hash = await encode_string({"chat_id": int(channel), "msg_id": msg_id})
                    media_ref = await db.find_media_ref_by_origin(int(message.chat.id), int(msg_id))
                    deleted = await db.delete_media_by_origin(int(message.chat.id), int(msg_id))
                    if not deleted:
                        deleted = await db.delete_media_by_stream_id(stream_id_hash)
                    sub_deleted = await remove_subtitle(int(message.chat.id), int(msg_id))
                    if deleted:
                        LOGGER.info(f"Automatically purged deleted message {msg_id} from database.")
                        if media_ref and media_ref.get("tmdb_id"):
                            try:
                                from Backend.helper.announcer import delete_announcement_async
                                delete_announcement_async(media_ref["media_type"], media_ref["tmdb_id"])
                            except Exception:
                                pass
                    if sub_deleted:
                        LOGGER.info(f"Automatically purged deleted subtitle {msg_id} from database.")
                except Exception as ex:
                    LOGGER.error(f"Failed to scrub deleted message {msg_id}: {ex}")
    except Exception as e:
        LOGGER.error(f"Error handling deleted messages: {e}")

import re
from typing import Optional, Tuple

import PTN
from Backend.helper.pyro import clean_filename, finalize_media_name, get_readable_file_size, is_media
from Backend.helper.split_files import parse_split_info, strip_part_suffix
from Backend.helper.metadata import caption_with_id
from Backend.logger import LOGGER

_PRIVATE_LINK = re.compile(r"t\.me/c/(\d+)(?:/\d+)*/(\d+)")
_PUBLIC_LINK = re.compile(r"t\.me/([A-Za-z][\w]{3,})/(?:\d+/)?(\d+)")
_FORWARD_ATTRS = (
    "forward_date",
    "forward_from",
    "forward_from_chat",
    "forward_origin",
    "forward_sender_name",
)


def _is_editable_channel_message(message) -> bool:
    if not message or getattr(message, "empty", False):
        return False
    return not any(getattr(message, attr, None) for attr in _FORWARD_ATTRS)


def parse_telegram_link(url: str) -> Tuple[Optional[object], Optional[int]]:
    url = (url or "").strip()
    private = _PRIVATE_LINK.search(url)
    if private:
        return int(f"-100{private.group(1)}"), int(private.group(2))
    public = _PUBLIC_LINK.search(url)
    if public:
        return public.group(1), int(public.group(2))
    return None, None


def quality_from_height(height: int) -> str:
    if not height:
        return ""
    for threshold, label in (
        (1800, "2160p"),
        (1200, "1440p"),
        (900, "1080p"),
        (620, "720p"),
        (400, "480p"),
        (260, "360p"),
    ):
        if height >= threshold:
            return label
    return "240p"


def finalize_manual_name(raw_name: str, is_split: bool = False) -> str:
    return finalize_media_name(raw_name, is_split=is_split)


async def resolve_telegram_message(client, url: str = None, chat_id=None, msg_id=None) -> dict:
    if url:
        chat_ref, msg_id = parse_telegram_link(url)
        if chat_ref is None:
            raise ValueError("Could not read that Telegram link. Use a t.me/c/... or t.me/<channel>/... message link.")
    elif chat_id and msg_id:
        chat_ref = int(f"-100{str(chat_id).replace('-100', '')}")
        msg_id = int(msg_id)
    else:
        raise ValueError("Provide a Telegram message link, or a chat id and message id.")

    message = await client.get_messages(chat_ref, msg_id)
    if not message or getattr(message, "empty", False):
        raise ValueError("That message was not found. Make sure the bot can access the channel.")

    media = is_media(message)
    if not media:
        raise ValueError("That message has no downloadable file.")

    caption = (getattr(message, "caption", None) or "").strip()
    raw_name = caption or getattr(media, "file_name", None) or "video"
    cleaned = clean_filename(finalize_media_name(raw_name))
    split_info = parse_split_info(cleaned)
    try:
        parsed = PTN.parse(strip_part_suffix(cleaned) if split_info else cleaned)
    except Exception:
        parsed = {}
    raw_size = getattr(media, "file_size", 0) or 0
    height = getattr(media, "height", 0) or 0
    original_date = getattr(message, "forward_date", None) or getattr(message, "date", None)

    return {
        "chat_id": str(message.chat.id).replace("-100", ""),
        "msg_id": message.id,
        "name": finalize_manual_name(raw_name, bool(split_info)),
        "raw_size": raw_size,
        "size": get_readable_file_size(raw_size),
        "quality": quality_from_height(height) or parsed.get("resolution") or parsed.get("quality") or "",
        "season": parsed.get("season"),
        "episode": parsed.get("episode"),
        "width": getattr(media, "width", 0) or 0,
        "height": height,
        "has_thumb": bool(getattr(media, "thumbs", None)),
        "upload_year": original_date.year if original_date else 0,
        "split_key": split_info[0] if split_info else None,
        "part_number": split_info[1] if split_info else None,
    }


async def edit_message(chat_id, message_id, new_caption: str) -> None:
    from pyrogram import Client
    from Backend.pyrofork.bot import StreamBot

    chat_ref = int(f"-100{str(chat_id).replace('-100', '')}")
    await Client.edit_message_caption(StreamBot, chat_ref, int(message_id), new_caption)


async def stamp_caption_with_id(message, metadata_info: dict) -> bool:
    from pyrogram.errors import MessageIdInvalid

    try:
        if not _is_editable_channel_message(message):
            return False
        media = message.video or message.document
        base = (getattr(message, "caption", None) or getattr(media, "file_name", None) or "")
        new_caption = caption_with_id(base, metadata_info)
        if not new_caption:
            return False

        await edit_message(message.chat.id, message.id, new_caption)
        return True
    except MessageIdInvalid:
        LOGGER.debug(f"[Caption] Message {getattr(message, 'id', '?')} cannot be edited (MessageIdInvalid).")
        return False
    except Exception as e:
        LOGGER.warning(f"[Caption] Could not stamp id on message {getattr(message, 'id', '?')}: {e}")
        return False


async def stamp_caption_by_ref(client, chat_id, msg_id, metadata_info: dict, message=None) -> bool:
    from pyrogram.errors import MessageIdInvalid

    try:
        if message is None:
            chat_ref = int(f"-100{str(chat_id).replace('-100', '')}")
            message = await client.get_messages(chat_ref, int(msg_id))
        if not _is_editable_channel_message(message):
            return False
        return await stamp_caption_with_id(message, metadata_info)
    except MessageIdInvalid:
        LOGGER.debug(f"[Caption] Message {msg_id} cannot be edited (MessageIdInvalid).")
        return False
    except Exception as e:
        LOGGER.warning(f"[Caption] Could not stamp id on message {msg_id}: {e}")
        return False


#----- Re-tag every file of a title with its IMDb deeplink (upstream v5.3.3):
#----- wrong or raw captions are replaced so other Stremio addons can match.
async def retag_media(client, media_type: str, doc: dict) -> int:
    from Backend.helper.encrypt import decode_string
    info = {"imdb_id": doc.get("imdb_id"), "tmdb_id": doc.get("tmdb_id"), "media_type": media_type}
    qualities = (doc.get("telegram") or []) if media_type == "movie" else [
        q for s in doc.get("seasons") or [] for e in s.get("episodes") or [] for q in e.get("telegram") or []
    ]
    refs = []
    for q in qualities:
        if q.get("parts"):
            refs += [(p["chat_id"], p["msg_id"]) for p in q["parts"]]
        else:
            try:
                d = await decode_string(q["id"])
                refs.append((d["chat_id"], d["msg_id"]))
            except Exception:
                continue
    for chat_id, msg_id in refs:
        await stamp_caption_by_ref(client, chat_id, msg_id, info)
    return len(refs)

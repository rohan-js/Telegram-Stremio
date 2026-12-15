import os
import re
import time
from datetime import datetime
from pathlib import Path

import httpx

from Backend import db
from Backend.helper.bounded import BoundedDict
from Backend.helper.encrypt import encode_string
from Backend.helper.manual_add import parse_telegram_link
from Backend.helper.metadata import extract_default_id, metadata
from Backend.helper.pyro import clean_filename
from Backend.logger import LOGGER

SUBTITLE_EXTS = (".srt", ".vtt", ".ass", ".ssa", ".sub")

# (ISO 639-2 code, label, match aliases: full names + ISO 639-2/639-1 codes)
_LANGUAGES = [
    ("eng", "English", ("english", "eng", "en")),
    ("hin", "Hindi", ("hindi", "hin", "hi")),
    ("tam", "Tamil", ("tamil", "tam", "ta")),
    ("tel", "Telugu", ("telugu", "tel", "te")),
    ("kan", "Kannada", ("kannada", "kan", "kn")),
    ("mal", "Malayalam", ("malayalam", "mal", "ml")),
    ("ben", "Bengali", ("bengali", "bangla", "ben", "bn")),
    ("mar", "Marathi", ("marathi", "mar", "mr")),
    ("pan", "Punjabi", ("punjabi", "panjabi", "pan", "pa")),
    ("guj", "Gujarati", ("gujarati", "guj", "gu")),
    ("urd", "Urdu", ("urdu", "urd", "ur")),
    ("ori", "Odia", ("odia", "oriya", "ori", "or")),
    ("asm", "Assamese", ("assamese", "asm", "as")),
    ("bho", "Bhojpuri", ("bhojpuri", "bho")),
    ("kok", "Konkani", ("konkani", "kok")),
    ("nep", "Nepali", ("nepali", "nep", "ne")),
    ("sin", "Sinhala", ("sinhala", "sinhalese", "sin", "si")),
    ("san", "Sanskrit", ("sanskrit", "san", "sa")),
    ("spa", "Spanish", ("spanish", "espanol", "spa", "es")),
    ("fre", "French", ("french", "francais", "fre", "fra", "fr")),
    ("ger", "German", ("german", "deutsch", "ger", "deu", "de")),
    ("ita", "Italian", ("italian", "italiano", "ita", "it")),
    ("por", "Portuguese", ("portuguese", "portugues", "por", "pt")),
    ("rus", "Russian", ("russian", "rus", "ru")),
    ("ara", "Arabic", ("arabic", "ara", "ar")),
    ("jpn", "Japanese", ("japanese", "jpn", "ja")),
    ("kor", "Korean", ("korean", "kor", "ko")),
    ("chi", "Chinese", ("chinese", "mandarin", "cantonese", "chi", "zho", "zh")),
    ("tha", "Thai", ("thai", "tha", "th")),
    ("vie", "Vietnamese", ("vietnamese", "vie", "vi")),
    ("ind", "Indonesian", ("indonesian", "bahasa", "ind", "id")),
    ("may", "Malay", ("malay", "melayu", "msa", "ms")),
    ("fil", "Filipino", ("filipino", "tagalog", "fil", "tgl", "tl")),
    ("tur", "Turkish", ("turkish", "turkce", "tur", "tr")),
    ("dut", "Dutch", ("dutch", "nederlands", "dut", "nld", "nl")),
    ("pol", "Polish", ("polish", "polski", "pol", "pl")),
    ("swe", "Swedish", ("swedish", "svenska", "swe", "sv")),
    ("nor", "Norwegian", ("norwegian", "norsk", "nor", "no")),
    ("dan", "Danish", ("danish", "dansk", "dan", "da")),
    ("fin", "Finnish", ("finnish", "suomi", "fin", "fi")),
    ("gre", "Greek", ("greek", "gre", "ell", "el")),
    ("heb", "Hebrew", ("hebrew", "heb", "he")),
    ("per", "Persian", ("persian", "farsi", "per", "fas", "fa")),
    ("ukr", "Ukrainian", ("ukrainian", "ukr", "uk")),
    ("rum", "Romanian", ("romanian", "rum", "ron", "ro")),
    ("hun", "Hungarian", ("hungarian", "magyar", "hun", "hu")),
    ("cze", "Czech", ("czech", "cesky", "cze", "ces", "cs")),
    ("swa", "Swahili", ("swahili", "swa", "sw")),
]

_LANG_BY_TOKEN = {}
_LANG_WORDS = set()
for _code, _label, _aliases in _LANGUAGES:
    for _alias in _aliases:
        _LANG_BY_TOKEN.setdefault(_alias, (_code, _label))
        if len(_alias) >= 4:
            _LANG_WORDS.add(_alias)
    _LANG_WORDS.add(_label.lower())

_SUB_EXT_TOKENS = {ext.lstrip(".") for ext in SUBTITLE_EXTS}
_IGNORE_TOKENS = {
    "forced", "sdh", "cc", "full", "default", "hearing", "impaired",
    "dubbed", "dub", "sub", "subs", "subtitle", "subtitles",
}
_TRAILING_LANG_RE = re.compile(
    r"[\s._-]+(" + "|".join(sorted(_LANG_WORDS, key=len, reverse=True)) + r")\s*$",
    re.IGNORECASE,
)


def is_subtitle_file(name: str) -> bool:
    return bool(name) and Path(name.lower().strip()).suffix in SUBTITLE_EXTS


def subtitle_ext(name: str) -> str:
    suffix = Path(name or "").suffix.lower()
    return suffix if suffix in SUBTITLE_EXTS else ".srt"


def _decode_subtitle_bytes(raw_bytes: bytes) -> str:
    if not raw_bytes:
        return ""
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try:
            return raw_bytes.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw_bytes.decode("latin-1", errors="replace")


def _format_vtt_timestamp(raw: str) -> str:
    m = re.match(r"^\s*(\d{1,2}):(\d{1,2}):(\d{1,2})[.,](\d{1,3})\s*$", raw or "")
    if not m:
        return (raw or "").strip().replace(",", ".")
    hh, mm, ss, frac = m.groups()
    ms = frac.ljust(3, "0")[:3]
    return f"{int(hh):02d}:{int(mm):02d}:{int(ss):02d}.{ms}"


def normalize_subtitle_to_vtt(raw_bytes: bytes, filename: str = "") -> bytes:
    """Decode SRT/ASS/SSA/VTT bytes (UTF-8/cp1252/latin-1) and normalize to UTF-8 WebVTT."""
    text = _decode_subtitle_bytes(raw_bytes).replace("\r\n", "\n").replace("\r", "\n")
    ext = Path(filename or "").suffix.lower()

    if ext == ".vtt" or text.lstrip().startswith("WEBVTT"):
        body = text.lstrip()
        if not body.startswith("WEBVTT"):
            body = "WEBVTT\n\n" + body
        return body.encode("utf-8")

    is_ass = ext in {".ass", ".ssa"} or ("[Events]" in text and "Dialogue:" in text)
    if is_ass:
        in_events = False
        has_events_header = "[Events]" in text
        start_idx, end_idx, text_idx = 1, 2, 9
        cues: list[str] = []
        for line in text.splitlines():
            stripped = line.strip()
            if stripped.startswith("[") and stripped.endswith("]"):
                in_events = stripped.lower() == "[events]"
                continue
            if has_events_header and not in_events:
                continue
            if stripped.lower().startswith("format:"):
                cols = [c.strip().lower() for c in stripped.split(":", 1)[1].split(",")]
                if "start" in cols:
                    start_idx = cols.index("start")
                if "end" in cols:
                    end_idx = cols.index("end")
                if "text" in cols:
                    text_idx = cols.index("text")
                continue
            if stripped.lower().startswith("dialogue:"):
                payload = stripped.split(":", 1)[1].lstrip()
                parts = payload.split(",", text_idx)
                if len(parts) <= text_idx:
                    continue
                start_ts = _format_vtt_timestamp(parts[start_idx])
                end_ts = _format_vtt_timestamp(parts[end_idx])
                cue_text = parts[text_idx]
                cue_text = re.sub(r"\{[^}]*\}", "", cue_text)
                cue_text = cue_text.replace("\\N", "\n").replace("\\n", "\n").replace("\\h", " ")
                cue_text = "\n".join(ln.strip() for ln in cue_text.splitlines()).strip()
                if cue_text:
                    cues.append(f"{start_ts} --> {end_ts}\n{cue_text}")
        vtt = "WEBVTT\n\n" + ("\n\n".join(cues) + "\n" if cues else "")
        return vtt.encode("utf-8")

    # SRT (or plain text subtitle) -> WebVTT
    ts_re = re.compile(
        r"(\d{1,2}:\d{2}:\d{2}[.,]\d{1,3})\s*-->\s*(\d{1,2}:\d{2}:\d{2}[.,]\d{1,3})(.*)"
    )
    out_lines: list[str] = []
    for line in text.splitlines():
        m = ts_re.match(line.strip())
        if m:
            s_ts = _format_vtt_timestamp(m.group(1))
            e_ts = _format_vtt_timestamp(m.group(2))
            rest = m.group(3) or ""
            out_lines.append(f"{s_ts} --> {e_ts}{rest}")
        else:
            out_lines.append(line)
    body = "\n".join(out_lines).lstrip("\n")
    vtt = f"WEBVTT\n\n{body}\n" if body else "WEBVTT\n\n"
    return vtt.encode("utf-8")


def detect_language(name: str) -> tuple[str, str]:
    tokens = [t for t in re.split(r"[^a-z0-9]+", (name or "").lower()) if t and t not in _SUB_EXT_TOKENS]
    while tokens and tokens[-1] in _IGNORE_TOKENS:
        tokens.pop()
    for token in reversed(tokens):
        if len(token) >= 4 and token in _LANG_BY_TOKEN:
            return _LANG_BY_TOKEN[token]
    for token in reversed(tokens):
        if len(token) == 3 and token in _LANG_BY_TOKEN:
            return _LANG_BY_TOKEN[token]
    if tokens and len(tokens[-1]) == 2 and tokens[-1] in _LANG_BY_TOKEN:
        return _LANG_BY_TOKEN[tokens[-1]]
    return "und", "Unknown"


def _strip_language_and_ext(name: str) -> str:
    base = name or ""
    ext = subtitle_ext(base)
    if base.lower().endswith(ext):
        base = base[: -len(ext)]
    prev = None
    while prev != base:
        prev = base
        base = _TRAILING_LANG_RE.sub("", base)
    return base.strip() or (name or "")


async def ingest_subtitle(name: str, channel: int, msg_id: int, caption: str | None = None) -> bool:
    try:
        source_text = caption or name
        override_id = extract_default_id(source_text)
        match_name = clean_filename(_strip_language_and_ext(source_text))
        info = await metadata(match_name, int(channel), int(msg_id), override_id=override_id)
        if not info or not info.get("imdb_id"):
            LOGGER.info("[SUBTITLE] Could not match subtitle %s", name)
            return False

        code, label = detect_language(name)
        encoded = await encode_string({"source_type": "subtitle", "chat_id": int(channel), "msg_id": int(msg_id)})
        media_type = "tv" if info.get("media_type") == "tv" else "movie"
        await db.dbs["tracking"]["subtitles"].update_one(
            {"chat_id": int(channel), "msg_id": int(msg_id)},
            {
                "$set": {
                    "imdb_id": info.get("imdb_id"),
                    "tmdb_id": info.get("tmdb_id"),
                    "media_type": media_type,
                    "season": int(info.get("season_number") or 0) or None,
                    "episode": int(info.get("episode_number") or 0) or None,
                    "lang_code": code,
                    "lang_label": label,
                    "name": name,
                    "chat_id": int(channel),
                    "origin_chat_id": int(f"-100{str(channel).replace('-100', '')}"),
                    "msg_id": int(msg_id),
                    "encoded": encoded,
                    "source": "auto",
                    "added_at": datetime.utcnow(),
                    "updated_at": datetime.utcnow(),
                },
                "$setOnInsert": {"created_at": datetime.utcnow()},
            },
            upsert=True,
        )
        LOGGER.info("[SUBTITLE] Stored %s subtitle for %s: %s", label, info.get("imdb_id"), name)
        return True
    except Exception as exc:
        LOGGER.error("[SUBTITLE] ingest failed for %s: %s", name, exc)
        return False


def list_languages() -> list:
    return [{"code": code, "label": label} for code, label, _ in _LANGUAGES]


def _label_for(code: str) -> str:
    code = (code or "und").lower()
    return next((label for c, label, _ in _LANGUAGES if c == code), "Unknown")


async def resolve_subtitle_message(client, url: str = None, chat_id=None, msg_id=None) -> dict:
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
        raise ValueError("That message was not found. Make sure the bot is in the channel.")

    doc = getattr(message, "document", None)
    fname = getattr(doc, "file_name", None) if doc else None
    if not fname or not is_subtitle_file(fname):
        raise ValueError("That message has no subtitle file (.srt, .vtt, .ass, .ssa, .sub).")

    code, label = detect_language(fname)
    return {
        "chat_id": str(message.chat.id).replace("-100", ""),
        "msg_id": message.id,
        "name": fname,
        "ext": subtitle_ext(fname),
        "lang_code": code,
        "lang_label": label,
    }


async def manual_ingest_subtitle(imdb_id, media_type, season, episode, lang_code, chat_id, msg_id, name) -> dict:
    channel = int(str(chat_id).replace("-100", ""))
    msg_id = int(msg_id)
    code = (lang_code or "und").lower()
    doc = {
        "imdb_id": imdb_id,
        "media_type": "tv" if media_type in ("tv", "series") else "movie",
        "season": int(season) if season else None,
        "episode": int(episode) if episode else None,
        "lang_code": code,
        "lang_label": _label_for(code),
        "name": name,
        "chat_id": channel,
        "origin_chat_id": int(f"-100{str(channel).replace('-100', '')}"),
        "msg_id": msg_id,
        "encoded": await encode_string({"source_type": "subtitle", "chat_id": channel, "msg_id": msg_id}),
        "source": "manual",
        "added_at": datetime.utcnow(),
        "updated_at": datetime.utcnow(),
    }
    await db.dbs["tracking"]["subtitles"].update_one(
        {"chat_id": channel, "msg_id": msg_id}, {"$set": doc}, upsert=True
    )
    return doc


async def list_title_subtitles(imdb_id: str) -> list:
    out = []
    cursor = db.dbs["tracking"]["subtitles"].find({"imdb_id": imdb_id}).sort(
        [("season", 1), ("episode", 1), ("lang_label", 1)]
    )
    async for doc in cursor:
        doc["_id"] = str(doc.get("_id"))
        doc.pop("encoded", None)
        out.append(doc)
    return out


async def get_subtitles_for(imdb_id: str, media_type: str, season=None, episode=None) -> list[dict]:
    query = {"imdb_id": imdb_id}
    if media_type in ("tv", "series"):
        query["season"] = int(season) if season else None
        query["episode"] = int(episode) if episode else None
    cursor = db.dbs["tracking"]["subtitles"].find(query).sort("updated_at", -1)
    return await cursor.to_list(None)


async def remove_subtitle(channel: int, msg_id: int) -> bool:
    result = await db.dbs["tracking"]["subtitles"].delete_one(
        {"origin_chat_id": int(channel), "msg_id": int(msg_id)}
    )
    if not result.deleted_count:
        result = await db.dbs["tracking"]["subtitles"].delete_one(
            {"chat_id": int(str(channel).replace("-100", "")), "msg_id": int(msg_id)}
        )
    return result.deleted_count > 0


_EXTERNAL_SUB_TTL_SEC = 6 * 3600
_EXTERNAL_SUB_CACHE: BoundedDict = BoundedDict(500)


async def fetch_external_subtitles(
    imdb_id: str,
    media_type: str = "movie",
    season: int | None = None,
    episode: int | None = None,
) -> list[dict]:
    """Optional external subtitle fallback (OpenSubtitles / SubDL REST) with 6h BoundedDict cache."""
    imdb_clean = str(imdb_id or "").strip()
    if not imdb_clean:
        return []

    norm_type = "tv" if media_type in ("tv", "series") else "movie"
    try:
        s_num = int(season) if (norm_type == "tv" and season is not None) else None
    except (TypeError, ValueError):
        s_num = None
    try:
        e_num = int(episode) if (norm_type == "tv" and episode is not None) else None
    except (TypeError, ValueError):
        e_num = None

    cache_key = (imdb_clean, norm_type, s_num, e_num)
    cached = _EXTERNAL_SUB_CACHE.get(cache_key)
    now = time.time()
    if cached is not None:
        ts, items = cached
        if (now - ts) < _EXTERNAL_SUB_TTL_SEC:
            return list(items)

    os_key = (os.environ.get("OPENSUBTITLES_API_KEY") or "").strip()
    subdl_key = (os.environ.get("SUBDL_API_KEY") or "").strip()
    if not os_key and not subdl_key:
        _EXTERNAL_SUB_CACHE[cache_key] = (now, [])
        return []

    results: list[dict] = []
    try:
        async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
            if os_key:
                params: dict = {"imdb_id": imdb_clean.lstrip("tt")}
                if norm_type == "tv" and s_num is not None and e_num is not None:
                    params["season_number"] = s_num
                    params["episode_number"] = e_num
                resp = await client.get(
                    "https://api.opensubtitles.com/api/v1/subtitles",
                    params=params,
                    headers={"Api-Key": os_key, "User-Agent": "TelegramStremio v2.1.3"},
                )
                if resp.status_code == 200:
                    payload = resp.json() or {}
                    for idx, item in enumerate((payload.get("data") or [])[:15]):
                        attrs = item.get("attributes") or {}
                        files = attrs.get("files") or []
                        url = attrs.get("url") or (files[0].get("file_name") if files else None)
                        if not url:
                            continue
                        lang = str(attrs.get("language") or "und")
                        results.append({
                            "id": f"os-{item.get('id') or idx}",
                            "url": str(url),
                            "lang": lang,
                            "source": "opensubtitles",
                        })

            if not results and subdl_key:
                params = {"api_key": subdl_key, "imdb_id": imdb_clean}
                if norm_type == "tv" and s_num is not None and e_num is not None:
                    params["season_number"] = s_num
                    params["episode_number"] = e_num
                resp = await client.get("https://api.subdl.com/api/v1/subtitles", params=params)
                if resp.status_code == 200:
                    payload = resp.json() or {}
                    for idx, item in enumerate((payload.get("subtitles") or [])[:15]):
                        url = item.get("url")
                        if not url:
                            continue
                        full_url = url if str(url).startswith("http") else f"https://dl.subdl.com{url}"
                        results.append({
                            "id": f"subdl-{idx}",
                            "url": full_url,
                            "lang": str(item.get("language") or item.get("lang") or "und"),
                            "source": "subdl",
                        })
    except Exception as exc:
        LOGGER.debug("[SUBTITLE] External subtitle fallback failed for %s: %s", imdb_clean, exc)
        return []

    _EXTERNAL_SUB_CACHE[cache_key] = (now, results)
    return list(results)


def stremio_subtitle_entries(subtitles: list[dict], token: str, base_url: str) -> list[dict]:
    lang_counts = {}
    for sub in subtitles:
        key = sub.get("lang_label") or sub.get("lang_code") or "Unknown"
        lang_counts[key] = lang_counts.get(key, 0) + 1

    seen = {}
    entries = []
    for item in subtitles:
        ext = subtitle_ext(item.get("name"))
        encoded = item.get("encoded")
        if not encoded:
            continue
        base_label = item.get("lang_label") or item.get("lang_code") or "Unknown"
        if lang_counts.get(base_label, 0) > 1:
            seen[base_label] = seen.get(base_label, 0) + 1
            lang = f"{base_label} ({seen[base_label]})"
        else:
            lang = base_label
        entries.append(
            {
                "id": f"tg-{item.get('msg_id')}",
                "url": f"{base_url.rstrip('/')}/sub/{token}/{encoded}/subtitle{ext}",
                "lang": lang,
            }
        )
    return entries

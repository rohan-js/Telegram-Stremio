import asyncio
import re
import secrets
import time
from collections import OrderedDict
import httpx
from fastapi import APIRouter, HTTPException, Depends, Request, Response
from fastapi.responses import HTMLResponse, RedirectResponse
from Backend.fastapi.routes.template_routes import create_templates
from typing import Optional
from urllib.parse import unquote, quote, urlencode
from Backend.config import Telegram
from Backend import db, __version__
from Backend.helper.database import META_PROJECTION
from Backend.helper.bounded import BoundedDict
from Backend.helper.metadata import (
    format_tmdb_image,
    get_tmdb_logo,
    _tmdb_movie_details,
    _tmdb_tv_details,
)
from Backend.helper.stream_formatter import format_stream
from Backend.fastapi.themes import get_theme, theme_key
import PTN
from datetime import datetime, timezone, timedelta
from Backend.fastapi.security.tokens import verify_token, sign_stream_url
from Backend.helper.encrypt import encode_string
from Backend.helper.analytics import client_ip_from, record_client
from Backend.helper.global_search import global_search, is_global_search_enabled
from Backend.logger import LOGGER
from Backend.helper.torrent_downloads import (
    download_root_dir,
    safe_download_file_path,
    select_completed_torrent_file,
)
from Backend.helper.subtitles import get_subtitles_for, stremio_subtitle_entries
from Backend.helper.fanart import fanart_artwork
from Backend.helper.imdb import get_detail, get_season
from Backend.helper.settings_manager import SettingsManager
from Backend.helper.iptv import (
    IPTV_ALL_CATALOG_ID,
    IPTV_CATALOG_ID,
    IPTV_CATEGORY_CATALOG_PREFIX,
    IPTV_ID_PREFIX,
    build_iptv_streams,
    get_iptv_channel,
    get_iptv_settings,
    iptv_catalog_id_for_category,
    iptv_catalog_name,
    iptv_category_from_catalog_id,
    iptv_meta,
    list_iptv_channels,
)


# --- Configuration ---
BASE_URL = Telegram.BASE_URL
ADDON_NAME = "Telegram"
ADDON_VERSION = __version__
PAGE_SIZE = 15

router = APIRouter(prefix="/stremio", tags=["Stremio Addon"])
templates = create_templates()

# Define available genres
GENRES = [
    "Action", "Adventure", "Animation", "Biography", "Comedy",
    "Crime", "Documentary", "Drama", "Family", "Fantasy",
    "History", "Horror", "Music", "Mystery", "Romance",
    "Sci-Fi", "Sport", "Thriller", "War", "Western"
]


def format_released_date(media):
    year = media.get("release_year")
    if year:
        try:
            return datetime(int(year), 1, 1).isoformat() + "Z"
        except:
            return None

    return None

# --- Helper Functions ---
def _abs_media_url(value) -> str:
    if not value:
        return ""
    value = str(value)
    if value.startswith(("http://", "https://")):
        return value
    base = str(SettingsManager.current().base_url or "").rstrip("/")
    return f"{base}/{value.lstrip('/')}" if base else value


BETTERPOSTER_DEFAULT = "https://btttr.cc/poster/imdb/poster-default/{imdb_id}.jpg"
RPDB_FREE = "https://api.ratingposterdb.com/t0-free-rpdb/imdb/poster-default/{imdb_id}.jpg"


def _poster_url(imdb_id: str, fallback: str) -> str:
    settings = SettingsManager.current()
    if imdb_id:
        if settings.better_poster_enabled:
            template = settings.better_poster or BETTERPOSTER_DEFAULT
            return template.replace("{imdb_id}", str(imdb_id))
        if settings.rpdb_enabled:
            key = settings.rpdb_api_key
            template = (
                f"https://api.ratingposterdb.com/{key}/imdb/poster-default/{{imdb_id}}.jpg"
                if key else RPDB_FREE
            )
            return template.replace("{imdb_id}", str(imdb_id))
    return _abs_media_url(fallback)


async def _apply_fanart(meta: dict, item: dict) -> None:
    if not SettingsManager.current().fanart_enabled:
        return
    try:
        art = await fanart_artwork(item.get("imdb_id"), item.get("tmdb_id"), item.get("media_type"))
    except Exception as e:
        LOGGER.warning(f"[FANART] artwork lookup failed for {item.get('imdb_id')}: {e}")
        return
    if art.get("poster"):
        meta["poster"] = art["poster"]
    if art.get("logo"):
        meta["logo"] = art["logo"]
    if art.get("background"):
        meta["background"] = art["background"]


def display_title(item: dict) -> str:
    """Prefer the English/international title when we stored one (TMDb often
    returns the original-language title as `title`), else the original."""
    eng = (item.get("title_english") or "").strip()
    title = (item.get("title") or "").strip()
    return eng or title or "Unknown"


MAINTENANCE_VIDEO_URL = "https://bit.ly/3YZFKT5"


async def _backfill_trailer(media: dict) -> None:
    """One-time background fetch of a title's YouTube trailer key via TMDb;
    stored so every later view serves it from Mongo. All failures swallowed."""
    try:
        if not Telegram.TMDB_API:
            return
        from Backend.helper.metadata import _pick_trailer, tmdb

        media_type = media.get("media_type")
        tmdb_id = int(media.get("tmdb_id"))
        if media_type == "tv":
            videos = await tmdb.tv(tmdb_id).videos()
        else:
            videos = await tmdb.movie(tmdb_id).videos()
        key = _pick_trailer(videos)
        if key:
            await db.update_document(media_type, tmdb_id, media.get("db_index"), {"trailer_youtube_id": key})
    except Exception as e:
        LOGGER.debug(f"Trailer backfill failed for {media.get('imdb_id')}: {e}")


def _maintenance_block(token_data: dict) -> bool:
    """Maintenance mode hides the addon from everyone except admin/owner
    tokens, so the operator can work (re-index, dead-link runs) without
    viewers hitting a half-broken library."""
    if not SettingsManager.current().maintenance_mode:
        return False
    return not bool(token_data.get("is_admin"))


def _synthetic_media_id(item: dict) -> Optional[str]:
    """Fallback catalog id for docs whose identity repair has not run yet.

    Follows the manual-add convention (``tg<abs(tmdb_id)>``, see
    api_routes media manual-add) so the id resolves through the same
    imdb_id field once the reconciliation backfills it. Without this the
    catalog emitted ``id: null`` for imdb-less docs and the item was
    unclickable (2026-10-17 Machante incident).
    """
    tmdb = item.get("tmdb_id")
    try:
        if tmdb is None or tmdb == "":
            return None
        return f"tg{abs(int(tmdb))}"
    except (TypeError, ValueError):
        return None


def convert_to_stremio_meta(item: dict) -> dict:
    media_type = "series" if item.get("media_type") == "tv" else "movie"

    meta = {
        "id": item.get('imdb_id') or _synthetic_media_id(item),
        "type": media_type,
        "name": display_title(item),
        "poster": _poster_url(item.get("imdb_id"), item.get("poster")),
        "logo": item.get("logo") or "",
        "year": item.get("release_year"),
        "releaseInfo": str(item.get("release_year", "")),
        "imdb_id": item.get("imdb_id", ""),
        "moviedb_id": item.get("tmdb_id", ""),
        "background": _abs_media_url(item.get("backdrop")),
        "genres": item.get("genres") or [],
        "imdbRating": str(item.get("rating") or ""),
        "description": item.get("description") or "",
        "cast": item.get("cast") or [],
        "runtime": item.get("runtime") or "",
    }

    return meta


LANG_CODE_MAP = {
    "malayalam": "mal",
    "hindi": "hin",
    "tamil": "tam",
    "telugu": "tel",
    "kannada": "kan",
    "english": "eng",
    "multi": "multi",
    "dual": "dual",
}


def _extract_language_codes(value) -> str:
    if not value:
        return ""

    parts = value if isinstance(value, list) else [value]
    found = []

    for part in parts:
        token_blob = str(part).lower()
        for sep in ["/", "&", "+", "|", "-", "_", "(", ")", "[", "]", ".", ","]:
            token_blob = token_blob.replace(sep, " ")
        for token in token_blob.split():
            cleaned = token.strip(".# ")
            code = LANG_CODE_MAP.get(cleaned)
            if code and code not in found:
                found.append(code)

    return "/".join(found[:3])


def format_stream_details(filename: str, quality: str, size: str) -> tuple[str, str]:
    try:
        parsed = PTN.parse(filename)
    except Exception:
        return (f"Telegram {quality}", f"📁 {filename}\n💾 {size}")

    codec_parts = []
    if parsed.get("codec"):
        codec_parts.append(f"🎥 {parsed.get('codec')}")
    if parsed.get("bitDepth"):
        codec_parts.append(f"🌈 {parsed.get('bitDepth')}bit")
    if parsed.get("audio"):
        codec_parts.append(f"🔊 {parsed.get('audio')}")
    if parsed.get("encoder"):
        codec_parts.append(f"👤 {parsed.get('encoder')}")

    codec_info = " ".join(codec_parts) if codec_parts else ""

    resolution = parsed.get("resolution") or quality
    quality_type = parsed.get("quality", "")

    stream_name_parts = ["Telegram", str(resolution)]
    if quality_type:
        stream_name_parts.append(str(quality_type))

    language_codes = _extract_language_codes(parsed.get("language"))
    if not language_codes:
        language_codes = _extract_language_codes(filename)
    if language_codes:
        stream_name_parts.append(f"[{language_codes}]")

    stream_name = " ".join(part for part in stream_name_parts if part).strip()

    stream_title_parts = [
        f"📁 {filename}",
        f"💾 {size}",
    ]
    if codec_info:
        stream_title_parts.append(codec_info)

    stream_title = "\n".join(stream_title_parts)
    return (stream_name, stream_title)


def _format_torrent_stats_line(torrent_stats: Optional[dict]) -> str:
    if not torrent_stats or torrent_stats.get("status") != "ok":
        return ""
    seeders = torrent_stats.get("seeders")
    peers = torrent_stats.get("peers")
    if seeders is None and peers is None:
        return ""
    try:
        seeders_text = str(max(0, int(seeders or 0)))
    except (TypeError, ValueError):
        seeders_text = "0"
    try:
        peers_text = str(max(0, int(peers or 0)))
    except (TypeError, ValueError):
        peers_text = "0"
    return f"Seeds: {seeders_text} | Peers: {peers_text}"


def build_torrent_stream(
    quality: dict,
    stream_name: str,
    stream_title: str,
    torrent_stats: Optional[dict] = None,
    binge_group: Optional[str] = None,
) -> Optional[dict]:
    info_hash = quality.get("info_hash")
    if not info_hash:
        return None

    torrent_name = stream_name.replace("Telegram", "Torrent", 1)
    title_parts = [stream_title]
    stats_line = _format_torrent_stats_line(torrent_stats)
    if stats_line:
        title_parts.append(stats_line)
    title_parts.extend(["🧲 Torrent stream", "Speed depends on seeders/peers."])
    stream = {
        "name": torrent_name,
        "title": "\n".join(title_parts),
        "infoHash": str(info_hash).lower(),
    }

    file_idx = quality.get("file_idx")
    if file_idx is not None:
        try:
            stream["fileIdx"] = int(file_idx)
        except (TypeError, ValueError):
            pass

    sources = quality.get("sources") or []
    if sources:
        stream["sources"] = [str(source) for source in sources if source]

    behavior_hints = {}
    filename = quality.get("filename") or quality.get("name")
    if filename:
        behavior_hints["filename"] = filename
    video_size = quality.get("video_size")
    if video_size:
        try:
            behavior_hints["videoSize"] = int(video_size)
        except (TypeError, ValueError):
            pass
    if binge_group:
        behavior_hints["bingeGroup"] = binge_group
    if behavior_hints:
        stream["behaviorHints"] = behavior_hints

    return stream


def build_youtube_stream(
    quality: dict,
    stream_name: str,
    stream_title: str,
    binge_group: Optional[str] = None,
) -> Optional[dict]:
    """Client-side YouTube playback (Stremio's built-in player via ytId).

    The VPS never fetches or proxies video bytes — same zero-bandwidth class
    as native torrent streams. Quality/captions are handled by Stremio's
    YouTube player (Auto default + manual picker + YouTube caption tracks);
    embedding-disabled or age-restricted videos will not play (YouTube-side).
    """
    youtube_id = str(quality.get("youtube_id") or "").strip()
    if not youtube_id:
        return None

    youtube_name = stream_name.replace("Telegram", "YouTube", 1)
    title_parts = [stream_title]
    title_parts.extend(["▶ YouTube stream", "Plays via YouTube. Quality Auto + captions in player."])
    stream = {
        "name": youtube_name,
        "title": "\n".join(title_parts),
        "ytId": youtube_id,
    }

    behavior_hints = {}
    if binge_group:
        behavior_hints["bingeGroup"] = binge_group
    if behavior_hints:
        stream["behaviorHints"] = behavior_hints

    return stream


async def build_downloaded_torrent_stream(
    token: str,
    quality: dict,
    stream_name: str,
    download_job: Optional[dict],
    season_number: Optional[int] = None,
    episode_number: Optional[int] = None,
    binge_group: Optional[str] = None,
) -> Optional[dict]:
    if not download_job or download_job.get("status") != "completed":
        return None

    selected = select_completed_torrent_file(
        download_job.get("files") or [],
        quality,
        season_number=season_number,
        episode_number=episode_number,
    )
    if not selected:
        return None

    rel_path = selected.get("rel_path")
    if not rel_path:
        return None

    payload = {
        "source_type": "downloaded_torrent",
        "info_hash": str(quality.get("info_hash") or "").lower(),
        "rel_path": rel_path,
        "name": selected.get("name") or selected.get("rel_path") or quality.get("filename") or "video.mkv",
        "size": int(selected.get("size") or 0),
    }
    encoded = await encode_string(payload)
    filename = selected.get("name") or selected.get("rel_path") or quality.get("filename") or "video.mkv"
    size_text = selected.get("size_text") or quality.get("size") or ""

    downloaded_name = stream_name.replace("Telegram", "Downloaded", 1)
    if downloaded_name == stream_name:
        downloaded_name = f"Downloaded {stream_name}".strip()

    downloaded_stream = {
        "name": downloaded_name,
        "title": "\n".join(
            part for part in [
                f"📁 {filename}",
                f"💾 {size_text}" if size_text else "",
                "✅ Downloaded to VPS",
            ]
            if part
        ),
        "url": f"{BASE_URL}/downloaded/{token}/{encoded}/video.mkv",
    }
    if binge_group:
        downloaded_stream["behaviorHints"] = {"bingeGroup": binge_group}
    return downloaded_stream


async def build_local_vps_stream(token: str, quality: dict, stream_name: str, binge_group: Optional[str] = None) -> Optional[dict]:
    rel_path = str(quality.get("local_rel_path") or "").replace("\\", "/").lstrip("/")
    if not rel_path:
        return None
    try:
        file_path = safe_download_file_path(download_root_dir(), rel_path)
    except ValueError:
        LOGGER.warning("Ignoring local VPS quality with invalid path")
        return None
    if not file_path.is_file():
        LOGGER.warning(f"Ignoring missing local VPS file: {rel_path}")
        return None

    file_size = file_path.stat().st_size
    filename = str(quality.get("filename") or file_path.name)
    payload = {
        "source_type": "local_vps",
        "rel_path": rel_path,
        "name": filename,
        "size": file_size,
    }
    encoded = await encode_string(payload)
    local_name = stream_name.replace("Telegram", "VPS Local", 1)
    if local_name == stream_name:
        local_name = f"VPS Local {stream_name}".strip()
    size_text = quality.get("size") or f"{file_size / (1024 ** 3):.2f} GB"
    local_hints = {
        "filename": filename,
        "videoSize": file_size,
    }
    if binge_group:
        local_hints["bingeGroup"] = binge_group
    return {
        "name": local_name,
        "title": f"📁 {filename}\n💾 {size_text}\n✅ Stored on VPS",
        "url": f"{BASE_URL}/downloaded/{token}/{encoded}/video.mkv",
        "behaviorHints": local_hints,
    }


def get_resolution_priority(stream_name: str) -> int:
    resolution_map = {
        "2160p": 2160, "4k": 2160, "uhd": 2160,
        "1080p": 1080, "fhd": 1080,
        "720p": 720, "hd": 720,
        "480p": 480, "sd": 480,
        "360p": 360,
    }
    for res_key, res_value in resolution_map.items():
        if res_key in stream_name.lower():
            return res_value
    return 1


def parse_size_to_bytes(size_str: str) -> int:
    if not size_str:
        return 0
    match = re.match(r"([\d.]+)\s*([A-Za-z]+)", size_str.strip())
    if not match:
        return 0
    value, unit = float(match.group(1)), match.group(2).upper()
    multipliers = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4}
    return int(value * multipliers.get(unit, 1))


#----- Canonical quality label used by per-token quality filtering
def stream_res_label(stream_name: str) -> str:
    return {2160: "4K", 1080: "1080p", 720: "720p", 480: "480p", 360: "360p"}.get(
        get_resolution_priority(stream_name), "other"
    )


def apply_stremio_no_cache(response: Response) -> None:
    # Encourage clients/proxies to fetch fresh addon data after new uploads.
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0, s-maxage=0"
    response.headers["Pragma"] = "no-cache"
    response.headers["Expires"] = "0"
    response.headers["Surrogate-Control"] = "no-store"


_CERT_RANK = {
    "TV-Y": 0, "G": 0, "TV-G": 0,
    "TV-Y7": 1, "PG": 1, "TV-PG": 1,
    "PG-13": 2, "TV-14": 2,
    "R": 3, "TV-MA": 3,
    "NC-17": 4,
}


def _is_personal_token(token_data: dict | None) -> bool:
    if not token_data or token_data.get("shared"):
        return False
    tok = token_data.get("token") or ""
    default_tok = getattr(Telegram, "DEFAULT_ADDON_TOKEN", "") or ""
    if default_tok and tok == default_tok:
        return False
    return token_data.get("user_id") is not None


def _media_passes_parental(media: dict | None, token_data: dict | None) -> bool:
    if not media:
        return False
    cfg = (token_data or {}).get("config") or {}
    kids_only = bool(cfg.get("kids_only"))
    exclude_genres = {str(g).strip().lower() for g in (cfg.get("exclude_genres") or []) if str(g).strip()}
    max_cert = str(cfg.get("max_certification") or "").strip().upper()
    if not kids_only and not exclude_genres and not max_cert:
        return True

    genres = {str(g).strip().lower() for g in (media.get("genres") or []) if str(g).strip()}
    if exclude_genres and (genres & exclude_genres):
        return False

    media_cert = str(media.get("certification") or media.get("rating_mpaa") or "").strip().upper()
    if kids_only:
        if genres & {"horror", "erotic", "adult"}:
            return False
        if not (genres & {"family", "animation", "kids"}) and media_cert not in {"G", "TV-Y", "TV-Y7", "TV-G", "PG", "TV-PG"}:
            return False
        if media_cert and media_cert in _CERT_RANK and _CERT_RANK[media_cert] > _CERT_RANK["PG"]:
            return False

    if max_cert and max_cert in _CERT_RANK and media_cert and media_cert in _CERT_RANK:
        if _CERT_RANK[media_cert] > _CERT_RANK[max_cert]:
            return False

    return True


def _maybe_sign_url(url: str, kind: str, token: str, item_id: str) -> str:
    settings = SettingsManager.current()
    if not getattr(settings, "signed_urls_enabled", False):
        return url
    secret = settings.session_secret or getattr(Telegram, "SESSION_SECRET", "") or ""
    ttl = max(60, int(getattr(settings, "signed_urls_ttl_sec", 21600) or 21600))
    exp = int(time.time()) + ttl
    sig = sign_stream_url(kind, token, item_id, exp, secret)
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}exp={exp}&sig={sig}"


def _token_can_view(mode: str | None, allowed_tokens: list | None, token_data: dict) -> bool:
    mode = mode or "public"
    if mode == "public":
        return True
    if mode == "tokens":
        return (token_data or {}).get("token") in (allowed_tokens or [])
    return False


def _media_visible_to_token(
    media: dict | None,
    token_data: dict,
    *,
    allow_searchable_exclusive: bool = False,
    catalog_id: str | None = None,
) -> bool:
    if not media:
        return False
    if not _media_passes_parental(media, token_data):
        return False
    exclusive_catalog_id = str(media.get("exclusive_catalog_id") or "")
    inside_exclusive_catalog = bool(catalog_id and exclusive_catalog_id == str(catalog_id))
    if exclusive_catalog_id and not inside_exclusive_catalog and not (
        allow_searchable_exclusive and media.get("exclusive_searchable")
    ):
        return False
    return _token_can_view(media.get("visibility") or "public", media.get("allowed_tokens") or [], token_data)


def _filter_visible_media(items: list[dict], token_data: dict, *, allow_searchable_exclusive: bool = False) -> list[dict]:
    return [item for item in items if _media_visible_to_token(item, token_data, allow_searchable_exclusive=allow_searchable_exclusive)]

# --- Routes ---
@router.get("/{token}/manifest.json")
async def get_manifest(request: Request, token: str, response: Response, token_data: dict = Depends(verify_token)):
    apply_stremio_no_cache(response)
    asyncio.create_task(record_client(
        token,
        token_data.get("name") or "Unknown",
        client_ip_from(request),
        request.headers.get("user-agent"),
    ))
    if Telegram.HIDE_CATALOG:
        resources = ["stream", "subtitles"]
        catalogs = []
    else:
        resources = ["catalog", "meta", "stream", "subtitles"]
        catalogs = [
            {
                "type": "movie",
                "id": "latest_movies",
                "name": "Latest Movies",
                "extra": [
                    {"name": "genre", "isRequired": False, "options": GENRES},
                    {"name": "skip"}
                ],
                "extraSupported": ["genre", "skip"]
            },
            {
                "type": "series",
                "id": "latest_series",
                "name": "Latest Series",
                "extra": [
                    {"name": "genre", "isRequired": False, "options": GENRES},
                    {"name": "skip"}
                ],
                "extraSupported": ["genre", "skip"]
            },
            {
                "type": "movie",
                "id": "top_movies",
                "name": "Popular Movies",
                "extra": [
                    {"name": "genre", "isRequired": False, "options": GENRES},
                    {"name": "skip"},
                    {"name": "search", "isRequired": False}
                ],
                "extraSupported": ["genre", "skip", "search"]
            },
            {
                "type": "series",
                "id": "top_series",
                "name": "Popular Series",
                "extra": [
                    {"name": "genre", "isRequired": False, "options": GENRES},
                    {"name": "skip"},
                    {"name": "search", "isRequired": False}
                ],
                "extraSupported": ["genre", "skip", "search"]
            }
        ]
        if _is_personal_token(token_data):
            catalogs.insert(0, {
                "type": "series",
                "id": "continue_watching",
                "name": "Continue Watching",
                "extra": [{"name": "skip"}],
                "extraSupported": ["skip"],
            })
            catalogs.insert(0, {
                "type": "movie",
                "id": "continue_watching",
                "name": "Continue Watching",
                "extra": [{"name": "skip"}],
                "extraSupported": ["skip"],
            })
        for smart_id, smart_name in (
            ("smart_4k", "4K Ultra HD"),
            ("smart_high_rated", "Top Rated"),
            ("smart_kids", "Kids & Family"),
        ):
            catalogs.append({
                "type": "movie",
                "id": smart_id,
                "name": smart_name,
                "extra": [{"name": "genre", "isRequired": False, "options": GENRES}, {"name": "skip"}],
                "extraSupported": ["genre", "skip"],
            })
            catalogs.append({
                "type": "series",
                "id": smart_id,
                "name": f"{smart_name} Series",
                "extra": [{"name": "genre", "isRequired": False, "options": GENRES}, {"name": "skip"}],
                "extraSupported": ["genre", "skip"],
            })

        try:
            custom_catalogs = await db.get_custom_catalogs(visible_only=True)
            for catalog in custom_catalogs:
                if not _token_can_view(catalog.get("visibility") or "public", catalog.get("allowed_tokens") or [], token_data):
                    continue
                catalog_id = str(catalog.get("_id"))
                catalog_name = catalog.get("name") or "Custom Catalog"
                catalogs.append({
                    "type": "movie",
                    "id": f"custom_{catalog_id}",
                    "name": catalog_name,
                    "extra": [{"name": "skip"}, {"name": "search", "isRequired": False}],
                    "extraSupported": ["skip", "search"],
                })
                catalogs.append({
                    "type": "series",
                    "id": f"custom_{catalog_id}",
                    "name": catalog_name,
                    "extra": [{"name": "skip"}, {"name": "search", "isRequired": False}],
                    "extraSupported": ["skip", "search"],
                })
        except Exception:
            pass

        try:
            iptv_settings = await get_iptv_settings(db)
            if iptv_settings.get("enabled"):
                iptv_category_ids = await db.dbs["tracking"]["iptv_channels"].distinct(
                    "category_ids",
                    {"hidden": {"$ne": True}},
                )
                catalogs.append({
                    "type": "tv",
                    "id": IPTV_ALL_CATALOG_ID,
                    "name": "Live TV - All",
                    "extra": [
                        {"name": "skip"},
                        {"name": "search", "isRequired": False},
                    ],
                    "extraSupported": ["skip", "search"],
                })
                for category_id in sorted(str(item).lower() for item in iptv_category_ids if item and str(item).lower() != "xxx"):
                    catalogs.append({
                        "type": "tv",
                        "id": iptv_catalog_id_for_category(category_id),
                        "name": iptv_catalog_name(category_id),
                        "extra": [
                            {"name": "skip"},
                            {"name": "search", "isRequired": False},
                        ],
                        "extraSupported": ["skip", "search"],
                    })
        except Exception:
            pass

    #----- Catalog visibility + order (upstream v5.3.4): admin-global hidden
    #----- merges with per-token config; a token's own order replaces the
    #----- global one. Rank keys are id::type with bare-id fallback.
    _token_config = token_data.get("config") or {}
    _hidden_catalogs = set(_token_config.get("hidden_catalogs") or [])
    _catalog_order = _token_config.get("catalog_order") or []
    try:
        _hidden_catalogs |= set(await db.get_hidden_catalogs())
    except Exception:
        pass
    if _hidden_catalogs:
        catalogs = [
            c for c in catalogs
            if c["id"] not in _hidden_catalogs and f"{c['id']}::{c['type']}" not in _hidden_catalogs
        ]
    try:
        _effective_order = _catalog_order or await db.get_catalog_order()
    except Exception:
        _effective_order = _catalog_order
    if _effective_order:
        rank = {k: i for i, k in enumerate(_effective_order)}
        catalogs.sort(key=lambda c: rank.get(f"{c['id']}::{c['type']}", rank.get(c["id"], len(_effective_order) + 1)))

    # Build dynamic name/description/version with subscription info
    addon_name = ADDON_NAME
    addon_desc = "Streams movies, series, torrents, and live TV."
    addon_version = ADDON_VERSION
    expiry_obj = None

    if Telegram.SUBSCRIPTION:
        user_id = token_data.get("user_id")
        if user_id:
            from Backend import db as _db
            try:
                user = await _db.get_user(int(user_id))
                if user and user.get("subscription_status") == "active":
                    expiry_obj = user.get("subscription_expiry")
                    if expiry_obj:
                        expiry_str = expiry_obj.strftime("%d %b %Y").lstrip("0")
                        addon_name = f"{ADDON_NAME} — Expires {expiry_str}"
                        addon_desc = (
                            f"📅 Subscription active until {expiry_str}.\n"
                            f"Streams movies, series, torrents, and live TV."
                        )
                        # Encode expiry epoch (low 16 bits, hex) into version so
                        # Stremio detects a change when subscription is updated.
                        epoch_tag = format(int(expiry_obj.timestamp()) & 0xFFFF, "x")
                        addon_version = f"{ADDON_VERSION}-{epoch_tag}"
                    else:
                        addon_name = f"{ADDON_NAME} — Active"
                        addon_desc = "✅ Subscription active.\nStreams movies, series, torrents, and live TV."
            except Exception:
                pass  # Fallback to defaults on error

    # Configure URL — opening this reinstalls the addon with latest manifest
    configure_url = f"{Telegram.BASE_URL}/stremio/{token}/configure"

    return {
        "id": f"telegram.media.{token[:8]}",   # per-user ID so each token is independent
        "version": addon_version,
        "name": addon_name,
        "logo": "https://i.postimg.cc/XqWnmDXr/Picsart-25-10-09-08-09-45-867.png",
        "description": addon_desc,
        "types": ["movie", "series", "tv"],
        "resources": resources,
        "catalogs": catalogs,
        "idPrefixes": ["tt", IPTV_ID_PREFIX],
        "behaviorHints": {
            "configurable": True,
            "configurationRequired": False
        },
        "config": [
            {
                "key": "manifest_url",
                "title": "Your Addon URL (copy to reinstall)",
                "type": "text",
                "default": f"{Telegram.BASE_URL}/stremio/{token}/manifest.json"
            }
        ]
    }


@router.head("/{token}/manifest.json")
async def get_manifest_head(token: str, token_data: dict = Depends(verify_token)):
    response = Response(status_code=200)
    apply_stremio_no_cache(response)
    return response


@router.get("/{token}/configure")
async def configure_addon(request: Request, token: str):
    """
    Configure/update page for the Stremio addon.
    Uses the correct stremio://addon_install?manifest= deep-link so Stremio
    actually shows the Install/Update dialog when the button is clicked.
    """
    from Backend import db as _db

    manifest_url = f"{Telegram.BASE_URL}/stremio/{token}/manifest.json"
    # Universal Stremio web install — works on desktop and mobile
    install_page_url = f"{Telegram.BASE_URL}/stremio/{token}/install"

    # Fetch user info for display
    token_doc = await _db.get_api_token(token)
    user_name = "Unknown"
    expiry_str = "N/A"
    status_kind = "danger"
    status_text = "Unknown"

    if token_doc:
        status_text = "Active"
        status_kind = "success"
        if token_doc.get("revoked"):
            status_text = "Revoked"
            status_kind = "danger"
        elif token_doc.get("subscription_exempt") or token_doc.get("is_admin"):
            status_text = "Lifetime"
            status_kind = "success"
            expiry_str = "Lifetime"
        elif token_doc.get("expires_at"):
            token_expiry = token_doc.get("expires_at")
            if isinstance(token_expiry, str):
                try:
                    token_expiry = datetime.fromisoformat(token_expiry.replace("Z", "+00:00"))
                except ValueError:
                    token_expiry = None
            if token_expiry:
                expiry_str = token_expiry.strftime("%d %b %Y").lstrip("0")
                compare_now = datetime.now(timezone.utc) if token_expiry.tzinfo else datetime.utcnow()
                if token_expiry <= compare_now:
                    status_text = "Expired"
                    status_kind = "danger"
        uid = token_doc.get("user_id")
        if uid:
            try:
                user = await _db.get_user(int(uid))
                if user:
                    user_name = user.get("first_name") or user.get("username") or f"User {uid}"
                    sub_status = user.get("subscription_status", "")
                    expiry = user.get("subscription_expiry")
                    if expiry:
                        if expiry_str == "N/A":
                            expiry_str = expiry.strftime("%d %b %Y").lstrip("0")
                    if not token_doc.get("subscription_exempt") and not token_doc.get("is_admin") and not token_doc.get("expires_at"):
                        if sub_status == "active":
                            status_text = "Active"
                            status_kind = "success"
                        elif Telegram.SUBSCRIPTION:
                            status_text = "Expired"
                            status_kind = "danger"
            except Exception:
                pass
    return templates.TemplateResponse(request=request, name="stremio_configure.html", context={
        "manifest_url": manifest_url,
        "install_page_url": install_page_url,
        "web_install_url": install_page_url,
        "user_name": user_name,
        "expiry_str": expiry_str,
        "status_kind": status_kind,
        "status_color": "var(--ok)" if status_kind == "success" else ("var(--danger)" if status_kind == "danger" else "var(--text-sec)"),
        "status_text": status_text,
        "token": token,
        "theme": get_theme(theme_key(request)),
    })


#----- Per-token addon configuration (quality filter/sort, hidden catalogs, catalog order)
#----- Catalogs this token can see, in effective (token or admin-global)
#----- order, minus admin-hidden entries (upstream v5.3.4).
async def _addon_catalogs_for_token(token_data: dict) -> list:
    catalogs = [
        {"id": "latest_movies", "name": "Latest Movies", "type": "movie"},
        {"id": "latest_series", "name": "Latest Series", "type": "series"},
        {"id": "top_movies", "name": "Popular Movies", "type": "movie"},
        {"id": "top_series", "name": "Popular Series", "type": "series"},
        {"id": "smart_4k", "name": "4K Ultra HD", "type": "movie"},
        {"id": "smart_4k", "name": "4K Ultra HD Series", "type": "series"},
        {"id": "smart_high_rated", "name": "Top Rated", "type": "movie"},
        {"id": "smart_high_rated", "name": "Top Rated Series", "type": "series"},
        {"id": "smart_kids", "name": "Kids & Family", "type": "movie"},
        {"id": "smart_kids", "name": "Kids & Family Series", "type": "series"},
    ]
    if _is_personal_token(token_data):
        catalogs.insert(0, {"id": "continue_watching", "name": "Continue Watching", "type": "series"})
        catalogs.insert(0, {"id": "continue_watching", "name": "Continue Watching", "type": "movie"})
    try:
        for catalog in await db.get_custom_catalogs(visible_only=True):
            if not _token_can_view(catalog.get("visibility") or "public", catalog.get("allowed_tokens") or [], token_data):
                continue
            cid = str(catalog.get("_id"))
            cname = catalog.get("name") or "Custom Catalog"
            catalogs.append({"id": f"custom_{cid}", "name": f"{cname} (Movies)", "type": "movie"})
            catalogs.append({"id": f"custom_{cid}", "name": f"{cname} (Series)", "type": "series"})
    except Exception:
        pass
    try:
        iptv_settings = await get_iptv_settings(db)
        if iptv_settings.get("enabled"):
            catalogs.append({"id": IPTV_ALL_CATALOG_ID, "name": "Live TV - All", "type": "tv"})
    except Exception:
        pass
    try:
        admin_hidden = set(await db.get_hidden_catalogs())
        catalogs = [
            c for c in catalogs
            if c["id"] not in admin_hidden and f"{c['id']}::{c['type']}" not in admin_hidden
        ]
        token_order = (token_data.get("config") or {}).get("catalog_order") or []
        effective = token_order or await db.get_catalog_order()
        if effective:
            rank = {k: i for i, k in enumerate(effective)}
            catalogs.sort(key=lambda c: rank.get(f"{c['id']}::{c['type']}", rank.get(c["id"], len(effective) + 1)))
    except Exception:
        pass
    return catalogs


@router.get("/{token}/addon-config")
async def get_addon_config(token: str, token_data: dict = Depends(verify_token)):
    config = await db.get_token_config(token)
    return {
        "config": config,
        "catalogs": await _addon_catalogs_for_token(token_data),
        "quality_options": ["4K", "1080p", "720p", "480p", "360p", "other"],
    }


@router.post("/{token}/addon-config")
async def save_addon_config(token: str, payload: dict, token_data: dict = Depends(verify_token)):
    allowed_keys = {
        "quality_filter",
        "quality_sort",
        "hidden_catalogs",
        "catalog_order",
        "max_certification",
        "exclude_genres",
        "kids_only",
    }
    config = {k: payload.get(k) for k in allowed_keys if k in payload}
    if "quality_filter" in config:
        qf = config["quality_filter"]
        config["quality_filter"] = [str(x) for x in (qf if isinstance(qf, list) else [qf])]
    if "quality_sort" in config and config["quality_sort"] not in ("asc", "desc"):
        raise HTTPException(status_code=400, detail="quality_sort must be 'asc' or 'desc'")
    for key in ("hidden_catalogs", "catalog_order", "exclude_genres"):
        if key in config:
            val = config[key]
            config[key] = [str(x).strip() for x in (val if isinstance(val, list) else [val]) if str(x).strip()]
    if "max_certification" in config:
        config["max_certification"] = str(config["max_certification"] or "").strip().upper()
    if "kids_only" in config:
        config["kids_only"] = bool(config["kids_only"])
    await db.set_token_config(token, config)
    return {"ok": True, "config": config}




@router.api_route("/{token}/catalog/{media_type}/{id}/{extra:path}.json", methods=["GET", "HEAD"])
@router.api_route("/{token}/catalog/{media_type}/{id}.json", methods=["GET", "HEAD"])
async def get_catalog(token: str, media_type: str, id: str, response: Response, extra: Optional[str] = None, token_data: dict = Depends(verify_token)):
    apply_stremio_no_cache(response)
    if Telegram.HIDE_CATALOG:
        raise HTTPException(status_code=404, detail="Catalog disabled")

    if _maintenance_block(token_data):
        return {"metas": [], "cacheMaxAge": 0, "staleRevalidate": 0, "staleError": 0}

    if media_type not in ["movie", "series", "tv"]:
        raise HTTPException(status_code=404, detail="Invalid catalog type")

    #----- Per-token config: hidden catalogs are served as empty
    _token_config = token_data.get("config") or {}
    if id in set(_token_config.get("hidden_catalogs") or []):
        return {
            "metas": [],
            "cacheMaxAge": 0,
            "staleRevalidate": 0,
            "staleError": 0,
        }

    genre_filter = None
    search_query = None
    stremio_skip = 0

    if extra:
        params = extra.replace("&", "/").split("/")
        for param in params:
            if param.startswith("genre="):
                genre_filter = unquote(param.removeprefix("genre="))
            elif param.startswith("search="):
                search_query = unquote(param.removeprefix("search="))
            elif param.startswith("skip="):
                try:
                    stremio_skip = int(param.removeprefix("skip="))
                except ValueError:
                    stremio_skip = 0

    page = (stremio_skip // PAGE_SIZE) + 1

    #----- Admin-hidden catalogs (upstream v5.3.4) serve nothing
    try:
        if {id, f"{id}::{media_type}"} & set(await db.get_hidden_catalogs()):
            return {
                "metas": [],
                "cacheMaxAge": 0,
                "staleRevalidate": 0,
                "staleError": 0,
            }
    except Exception:
        pass

    if media_type == "tv":
        if id in {IPTV_CATALOG_ID, IPTV_ALL_CATALOG_ID}:
            iptv_category = ""
        elif id.startswith(IPTV_CATEGORY_CATALOG_PREFIX):
            iptv_category = iptv_category_from_catalog_id(id)
        else:
            raise HTTPException(status_code=404, detail="Unknown live TV catalog")
        settings = await get_iptv_settings(db)
        if not settings.get("enabled"):
            return {
                "metas": [],
                "cacheMaxAge": 300,
                "staleRevalidate": 300,
                "staleError": 3600,
            }
        data = await list_iptv_channels(
            db,
            search=search_query or "",
            category=iptv_category or genre_filter or "",
            hidden=False,
            page=(stremio_skip // int(Telegram.IPTV_PAGE_SIZE)) + 1,
            page_size=int(Telegram.IPTV_PAGE_SIZE),
        )
        return {
            "metas": [iptv_meta(item) for item in data.get("channels", [])],
            "cacheMaxAge": 300,
            "staleRevalidate": 300,
            "staleError": 3600,
        }

    try:
        if id == "continue_watching":
            if not _is_personal_token(token_data):
                return {
                    "metas": [],
                    "cacheMaxAge": 0,
                    "staleRevalidate": 0,
                    "staleError": 0,
                }
            cw_items = await db.get_continue_watching(token, media_type=media_type, limit=30)
            visible_cw = _filter_visible_media(cw_items, token_data)
            items = visible_cw[stremio_skip : stremio_skip + PAGE_SIZE]
        elif id.startswith("custom_"):
            catalog_id = id.removeprefix("custom_")
            catalog = await db.get_custom_catalog(catalog_id)
            if (
                not catalog
                or not catalog.get("visible", True)
                or not _token_can_view(catalog.get("visibility") or "public", catalog.get("allowed_tokens") or [], token_data)
            ):
                return {
                    "metas": [],
                    "cacheMaxAge": 0,
                    "staleRevalidate": 0,
                    "staleError": 0,
                }

            db_media_type = "tv" if media_type == "series" else "movie"
            data = await db.get_custom_catalog_items(
                catalog_id=catalog_id,
                media_type=db_media_type,
                page=page,
                page_size=PAGE_SIZE,
                search=search_query,
            )
            items = [
                media_doc
                for media_doc in data.get("items", [])
                if _media_visible_to_token(media_doc, token_data, catalog_id=catalog_id)
            ]
        elif search_query:
            db_media_type = "tv" if media_type == "series" else "movie"
            search_results = await db.search_documents(
                query=search_query, page=page, page_size=PAGE_SIZE, media_type=db_media_type
            )
            all_items = search_results.get("results", [])
            items = _filter_visible_media(
                [item for item in all_items if item.get("media_type") == db_media_type],
                token_data,
                allow_searchable_exclusive=True,
            )
        else:
            extra_filter = None
            if id == "smart_4k":
                if media_type == "movie":
                    extra_filter = {"telegram.quality": {"$regex": "2160p|4k|uhd", "$options": "i"}}
                else:
                    extra_filter = {"seasons.episodes.telegram.quality": {"$regex": "2160p|4k|uhd", "$options": "i"}}
                sort_params = [("updated_on", "desc")]
            elif id == "smart_high_rated":
                extra_filter = {"rating": {"$gte": 7.5}}
                sort_params = [("rating", "desc")]
            elif id == "smart_kids":
                extra_filter = {"genres": {"$in": ["Family", "Animation", "Kids"]}}
                sort_params = [("rating", "desc")]
            elif "latest" in id:
                # Immutable Telegram message numbers: upload order survives
                # wipe/re-index (updated_on is rewritten by every re-scan,
                # which permanently scrambled the Latest shelf).
                if media_type == "movie":
                    sort_params = [("telegram.origin_msg_id", "desc")]
                else:
                    sort_params = [("seasons.episodes.telegram.origin_msg_id", "desc")]
            elif "top" in id:
                sort_params = [("rating", "desc")]
            else:
                sort_params = [("updated_on", "desc")]

            if media_type == "movie":
                data = await db.sort_movies(
                    sort_params, page, PAGE_SIZE, genre_filter=genre_filter, projection=META_PROJECTION, extra_filter=extra_filter
                )
                items = _filter_visible_media(data.get("movies", []), token_data)
            else:
                data = await db.sort_tv_shows(
                    sort_params, page, PAGE_SIZE, genre_filter=genre_filter, projection=META_PROJECTION, extra_filter=extra_filter
                )
                items = _filter_visible_media(data.get("tv_shows", []), token_data)
    except Exception as e:
        return {
            "metas": [],
            "cacheMaxAge": 0,
            "staleRevalidate": 0,
            "staleError": 0,
        }

    metas = [convert_to_stremio_meta(item) for item in items]
    # Fanart across catalog rows (same pattern as upstream): fanart.py's
    # cache (6h), single-flight, semaphore(10) and error cache make the
    # gather cheap after the first hit per title.
    if SettingsManager.current().fanart_enabled and metas:
        try:
            await asyncio.gather(*(_apply_fanart(m, it) for m, it in zip(metas, items)))
        except Exception:
            pass
    return {
        "metas": metas,
        "cacheMaxAge": 0,
        "staleRevalidate": 0,
        "staleError": 0,
    }


#----- Stremio ids beyond tt-imdb (upstream 9f0d68a): tmdb:movie:<id>,
#----- tmdb:tv:<id>, tmdb:<id>[:s[:e]] — Nuvio TMDB-source folders play
#----- through these. Kitsu ids are not part of this fork.
def _parse_stremio_id(id: str) -> dict:
    parts = id.split(":")
    prefix = parts[0].lower() if parts else ""
    is_tmdb = prefix == "tmdb"
    imdb_id = None
    tmdb_id = None
    tmdb_media_type = None
    season_num = None
    episode_num = None

    if is_tmdb:
        id_index = 1
        if len(parts) > 2 and parts[1].lower() in ("movie", "tv", "series"):
            tmdb_media_type = "movie" if parts[1].lower() == "movie" else "tv"
            id_index = 2
        try:
            tmdb_id = int(parts[id_index]) if len(parts) > id_index else None
        except (TypeError, ValueError):
            tmdb_id = None
        trailing = parts[id_index + 1:]
        if len(trailing) >= 2:
            try:
                season_num = int(trailing[0]) if trailing[0] not in ("", "null", "None") else None
            except (TypeError, ValueError):
                season_num = None
            try:
                episode_num = int(trailing[1]) if trailing[1] not in ("", "null", "None") else None
            except (TypeError, ValueError):
                episode_num = None
        elif len(trailing) == 1:
            try:
                episode_num = int(trailing[0])
            except (TypeError, ValueError):
                episode_num = None
    else:
        imdb_id = parts[0] if parts else id
        try:
            season_num = int(parts[1]) if len(parts) > 1 and parts[1] not in ("", "null", "None") else None
        except (TypeError, ValueError):
            season_num = None
        try:
            episode_num = int(parts[2]) if len(parts) > 2 and parts[2] not in ("", "null", "None") else None
        except (TypeError, ValueError):
            episode_num = None

    return {
        "imdb_id": imdb_id,
        "tmdb_id": tmdb_id,
        "tmdb_media_type": tmdb_media_type,
        "season_num": season_num,
        "episode_num": episode_num,
        "is_tmdb": is_tmdb,
    }


_EXTERNAL_META_CACHE = BoundedDict(500)
_EXTERNAL_META_TTL = 6 * 3600


async def _external_meta_for_id(id: str, parsed: dict, media_type: str) -> Optional[dict]:
    """Resolve meta from TMDB/Cinemeta when the library lacks the title, so
    Nuvio/Stremio never shows 'Could not load details' on tmdb ids."""
    try:
        tmdb_id = parsed.get("tmdb_id")
        if tmdb_id is not None:
            is_movie = media_type == "movie" or parsed.get("tmdb_media_type") == "movie"
            item = await _tmdb_movie_details(tmdb_id) if is_movie else await _tmdb_tv_details(tmdb_id)
            if not item:
                return None

            name = getattr(item, "title", None) if is_movie else getattr(item, "name", None)
            name = name or getattr(item, "original_title", None) or getattr(item, "original_name", None) or ""

            rel_date = getattr(item, "release_date", None) if is_movie else getattr(item, "first_air_date", None)
            year_str = str(rel_date.year) if (rel_date and getattr(rel_date, "year", None)) else ""

            ext_ids = getattr(item, "external_ids", None)
            external_imdb = getattr(ext_ids, "imdb_id", None) if ext_ids else None

            logo_url = get_tmdb_logo(getattr(item, "images", None))

            genres = [getattr(g, "name", "") for g in (getattr(item, "genres", None) or []) if getattr(g, "name", None)]
            runtime = getattr(item, "runtime", "") if is_movie else ""
            if not runtime and not is_movie:
                r_list = getattr(item, "episode_run_time", None) or []
                runtime = str(r_list[0]) if r_list else ""

            credits_data = getattr(item, "credits", None)
            cast_list = []
            if credits_data and getattr(credits_data, "cast", None):
                cast_list = [getattr(c, "name", "") for c in credits_data.cast[:10] if getattr(c, "name", None)]

            meta_id = id
            videos = []
            if not is_movie:
                seasons = getattr(item, "seasons", None) or []
                last = getattr(item, "last_episode_to_air", None)
                last_aired = (
                    (getattr(last, "season_number", 0) or 0, getattr(last, "episode_number", 0) or 0)
                    if last else None
                )
                for s in seasons:
                    s_num = getattr(s, "season_number", 0)
                    if s_num == 0:
                        continue
                    air = getattr(s, "air_date", None)
                    released = f"{str(air)[:10]}T00:00:00.000Z" if air else None
                    ep_count = getattr(s, "episode_count", 0) or 0
                    for ep in range(1, ep_count + 1):
                        if last_aired and (s_num, ep) > last_aired:
                            break
                        video = {
                            "id": f"{meta_id}:{s_num}:{ep}",
                            "title": f"Episode {ep}",
                            "season": s_num,
                            "episode": ep,
                        }
                        if released:
                            video["released"] = released
                        videos.append(video)

            return {
                "id": meta_id,
                "type": "movie" if is_movie else "series",
                "name": name,
                "description": getattr(item, "overview", "") or "",
                "year": year_str,
                "releaseInfo": year_str,
                "poster": format_tmdb_image(getattr(item, "poster_path", None), "w500"),
                "background": format_tmdb_image(getattr(item, "backdrop_path", None), "original"),
                "logo": logo_url,
                "genres": genres,
                "imdbRating": str(round(getattr(item, "vote_average", 0), 1)) if getattr(item, "vote_average", None) else "",
                "imdb_id": external_imdb or "",
                "moviedb_id": tmdb_id,
                "cast": cast_list,
                "runtime": str(runtime) if runtime else "",
                "videos": videos,
            }

        imdb_id = parsed.get("imdb_id")
        if imdb_id and imdb_id.startswith("tt"):
            external = await get_detail(imdb_id, "movie" if media_type == "movie" else "series")
            if external and external.get("title"):
                release = external.get("releaseDetailed") or {}
                year = release.get("year") or ""
                return {
                    "id": imdb_id,
                    "type": "movie" if media_type == "movie" else "series",
                    "name": external.get("title") or "",
                    "description": external.get("plot") or "",
                    "year": str(year) if year else "",
                    "releaseInfo": str(year) if year else "",
                    "poster": external.get("poster") or "",
                    "background": external.get("background") or "",
                    "logo": external.get("logo") or "",
                    "genres": external.get("genre") or [],
                    "imdbRating": str((external.get("rating") or {}).get("star") or ""),
                    "imdb_id": imdb_id,
                    "moviedb_id": external.get("moviedb_id") or "",
                    "cast": external.get("cast") or [],
                    "runtime": external.get("runtime") or "",
                    "videos": external.get("videos") or [],
                }
    except Exception as exc:
        LOGGER.warning(f"[EXTERNAL META] Failed to resolve fallback meta for {id}: {exc}")
    return None


async def _cached_external_meta(id: str, parsed: dict, media_type: str) -> Optional[dict]:
    key = (id, media_type)
    hit = _EXTERNAL_META_CACHE.get(key)
    if hit and time.time() - hit[0] < _EXTERNAL_META_TTL:
        return hit[1]
    meta = await _external_meta_for_id(id, parsed, media_type)
    if meta:
        _EXTERNAL_META_CACHE[key] = (time.time(), meta)
    return meta


async def _get_media_details_readthrough(
    *,
    imdb_id: Optional[str] = None,
    tmdb_id: Optional[int] = None,
    media_type: Optional[str] = None,
    season_number: Optional[int] = None,
    episode_number: Optional[int] = None,
):
    """Optional SQLite projection read-through lookup with MongoDB fallback."""
    try:
        from Backend.helper.db.sqlite_proj import get_default_projection, is_sqlite_proj_enabled

        if is_sqlite_proj_enabled() and season_number is None and episode_number is None:
            proj = get_default_projection()
            if proj is not None:
                media_id = imdb_id or (str(tmdb_id) if tmdb_id is not None else None)
                if media_id:
                    cached = proj.get_media(media_id)
                    if cached is not None:
                        if not media_type or not cached.get("media_type"):
                            return cached
                        req_type = "tv" if media_type in ("series", "tv") else media_type
                        cached_type = "tv" if cached.get("media_type") in ("series", "tv") else cached.get("media_type")
                        if req_type == cached_type:
                            return cached
    except Exception as e:
        LOGGER.debug("SQLite read-through skipped: %s", e)
    return await db.get_media_details(
        imdb_id=imdb_id,
        season_number=season_number,
        episode_number=episode_number,
        tmdb_id=tmdb_id,
        media_type=media_type,
    )


@router.api_route("/{token}/meta/{media_type}/{id}.json", methods=["GET", "HEAD"])
async def get_meta(token: str, media_type: str, id: str, response: Response, token_data: dict = Depends(verify_token)):
    apply_stremio_no_cache(response)
    if Telegram.HIDE_CATALOG:
        raise HTTPException(status_code=404, detail="Catalog disabled")

    if _maintenance_block(token_data):
        return {"meta": {}, "cacheMaxAge": 0, "staleRevalidate": 0, "staleError": 0}

    if media_type == "tv" and id.startswith(IPTV_ID_PREFIX):
        channel_id = id.removeprefix(IPTV_ID_PREFIX)
        channel = await get_iptv_channel(db, channel_id)
        return {
            "meta": iptv_meta(channel) if channel else {},
            "cacheMaxAge": 300,
            "staleRevalidate": 300,
            "staleError": 3600,
        }

    parsed = _parse_stremio_id(id)
    imdb_id = None if parsed["is_tmdb"] else parsed["imdb_id"]
    tmdb_id = parsed.get("tmdb_id")

    media = await _get_media_details_readthrough(imdb_id=imdb_id, tmdb_id=tmdb_id, media_type=media_type)
    if not media:
        if parsed["is_tmdb"]:
            # tmdb-sourced catalog ids (Nuvio Franchises/Discover folders):
            # fall back to TMDB details so the client never shows an empty meta.
            fallback = await _cached_external_meta(id, parsed, media_type)
            return {
                "meta": fallback or {},
                "cacheMaxAge": 300,
                "staleRevalidate": 300,
                "staleError": 3600,
            }
        return {
            "meta": {},
            "cacheMaxAge": 0,
            "staleRevalidate": 0,
            "staleError": 0,
        }
    # Lazy trailer backfill: older titles predate the field — fetch once,
    # in the background, then serve from Mongo on every later view.
    if not media.get("trailer_youtube_id") and media.get("tmdb_id") and media.get("db_index") is not None:
        try:
            asyncio.create_task(_backfill_trailer(media))
        except Exception:
            pass
    if not _media_visible_to_token(media, token_data, allow_searchable_exclusive=True):
        return {
            "meta": {},
            "cacheMaxAge": 0,
            "staleRevalidate": 0,
            "staleError": 0,
        }

    meta_obj = {
        "id": id,
        "type": "series" if media.get("media_type") == "tv" else "movie",
        "name": display_title(media),
        "description": media.get("description", ""),
        "year": str(media.get("release_year", "")),
        "imdbRating": str(media.get("rating", "")),
        "genres": media.get("genres", []),
        "poster": _poster_url(media.get("imdb_id") or id, media.get("poster")),
        "logo": media.get("logo", ""),
        "background": _abs_media_url(media.get("backdrop")),
        "imdb_id": media.get("imdb_id", ""),
        "releaseInfo": str(media.get("release_year", "")),
        "moviedb_id": media.get("tmdb_id", ""),
        "cast": media.get("cast") or [],
        "runtime": media.get("runtime") or "",
    }
    trailer_key = (media.get("trailer_youtube_id") or "").strip()
    if trailer_key:
        # Legacy {source, type} shape + new Stream-Object shape (ytId plays
        # in the built-in player) — clients render whichever they support.
        meta_obj["trailers"] = [
            {"source": trailer_key, "type": "Trailer"},
            {"title": "Official Trailer", "ytId": trailer_key},
        ]
    await _apply_fanart(meta_obj, media)

    if media.get("media_type") == "movie":
        released_date = format_released_date(media)
        if released_date:
            meta_obj["released"] = released_date

    # --- Add Episodes ---
    if media_type == "series" and "seasons" in media:

        yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()

        videos = []

        for season in sorted(media.get("seasons", []), key=lambda s: s.get("season_number")):
            for episode in sorted(season.get("episodes", []), key=lambda e: e.get("episode_number")):

                episode_id = f"{id}:{season['season_number']}:{episode['episode_number']}"

                videos.append({
                    "id": episode_id,
                    "title": episode.get("title", f"Episode {episode['episode_number']}"),
                    "season": season.get("season_number"),
                    "episode": episode.get("episode_number"),
                    "overview": episode.get("overview") or "No description available for this episode yet.",
                    "released": episode.get("released") or yesterday,
                    "thumbnail": episode.get("episode_backdrop") or "https://raw.githubusercontent.com/weebzone/Colab-Tools/refs/heads/main/no_episode_backdrop.png",
                    "imdb_id": episode.get("imdb_id") or media.get("imdb_id"),
                })

        meta_obj["videos"] = videos
    return {
        "meta": meta_obj,
        "cacheMaxAge": 0,
        "staleRevalidate": 0,
        "staleError": 0,
    }


@router.get("/{token}/subtitles/{media_type}/{id}/{extra:path}.json")
@router.get("/{token}/subtitles/{media_type}/{id}.json")
async def get_subtitles(
    token: str,
    media_type: str,
    id: str,
    extra: Optional[str] = None,
    token_data: dict = Depends(verify_token),
):
    try:
        parts = id.split(":")
        imdb_id = parts[0]
        season_num = int(parts[1]) if len(parts) > 1 else None
        episode_num = int(parts[2]) if len(parts) > 2 else None
    except Exception:
        return {"subtitles": []}

    db_media_type = "tv" if media_type in ("series", "tv") else "movie"
    media = await db.get_media_details(
        imdb_id=imdb_id,
        season_number=season_num,
        episode_number=episode_num,
    )
    if not _media_visible_to_token(media, token_data, allow_searchable_exclusive=True):
        return {"subtitles": []}
    subtitles = await get_subtitles_for(imdb_id, db_media_type, season_num, episode_num)
    entries = stremio_subtitle_entries(subtitles, token, BASE_URL)
    if getattr(SettingsManager.current(), "signed_urls_enabled", False):
        prefix = f"/sub/{token}/"
        for entry in entries:
            u = str(entry.get("url") or "")
            if prefix in u:
                item_id = u.split(prefix, 1)[1].split("/", 1)[0]
                entry["url"] = _maybe_sign_url(u, "sub", token, item_id)
    return {"subtitles": entries}

#----- Collect Global Search streams for a title/episode via IMDb lookup
async def _global_streams_for(token: str, imdb_id: str, media_type: str, season_num: Optional[int], episode_num: Optional[int]) -> list:
    imdb_media_type = "tvSeries" if media_type == "series" else "movie"

    detail = await get_detail(imdb_id=imdb_id, media_type=imdb_media_type)
    if not detail or not detail.get("title"):
        return []

    expected_title = detail["title"]
    year = (detail.get("releaseDetailed") or {}).get("year") or None

    if season_num is not None and episode_num is not None:
        try:
            await get_season(imdb_id=imdb_id, season_id=season_num, episode_id=episode_num)
        except Exception:
            pass

    try:
        global_results = await global_search(
            expected_title,
            Telegram.AUTH_CHANNEL,
            year=year,
            season=season_num,
            episode=episode_num,
        )
    except Exception as e:
        LOGGER.error(f"[GLOBAL SEARCH] search failed for '{expected_title}': {e}")
        return []

    streams = []
    global_group = (
        f"telegram-stremio-{imdb_id}"
        if media_type == "series" and season_num is not None and episode_num is not None
        else None
    )
    for r in global_results:
        is_split = bool(r.get("is_split"))
        quality = r.get("quality") or "HD"
        filename = r.get("title") or "video.mkv"
        title_parts = [
            f"📁 {filename}",
            f"💾 {r.get('size')}" if r.get("size") else "",
            f"📡 {r.get('source_chat')}" if r.get("source_chat") else "📡 Global Search",
        ]
        if is_split:
            kind = "zip parts" if r.get("is_zip") else "parts"
            title_parts.append(f"📦 {r.get('part_count', 0)} {kind}")
        global_stream = {
            "name": f"🌐 GLOBAL {quality}",
            "title": "\n".join(part for part in title_parts if part),
            "url": _maybe_sign_url(
                f"{BASE_URL}/dl/{token}/{r.get('token')}/video.mkv",
                "dl",
                token,
                str(r.get("token")),
            ),
            "size_bytes": parse_size_to_bytes(r.get("size", "")),
            "_recommended": False,
        }
        # AIOStreams formatter override for global-search rows too
        # (upstream: addon_name="🌐 Global", parts + channel fields).
        if SettingsManager.current().stream_formatter != "default":
            custom = format_stream(
                SettingsManager.current(),
                filename,
                global_stream["size_bytes"],
                addon_name="🌐 Global",
                is_split=is_split,
                parts=int(r.get("part_count", 0) or 0),
                channel=r.get("source_chat"),
            )
            if custom:
                global_stream["name"], global_stream["title"] = custom
        if global_group:
            global_stream["behaviorHints"] = {"bingeGroup": global_group}
        streams.append(global_stream)
    return streams


@router.api_route("/{token}/stream/{media_type}/{id}.json", methods=["GET", "HEAD"])
async def get_streams(
    request: Request,
    token: str,
    media_type: str,
    id: str,
    response: Response,
    token_data: dict = Depends(verify_token)
):
    apply_stremio_no_cache(response)
    asyncio.create_task(record_client(
        token,
        token_data.get("name") or "Unknown",
        client_ip_from(request),
        request.headers.get("user-agent"),
    ))

    if token_data.get("subscription_expired"):
        from Backend.config import Telegram as _TG
        return {
            "streams": [
                {
                    "name": "🚫 Subscription Expired",
                    "title": "Your subscription has expired.\nRenew via the bot to continue watching.",
                    "url": _TG.SUBSCRIPTION_URL
                }
            ],
            "cacheMaxAge": 0,
            "staleRevalidate": 0,
            "staleError": 0,
        }

    if token_data.get("limit_exceeded"):
        limit_type = token_data["limit_exceeded"]

        if limit_type == "daily":
            title = "🚫 Daily Limit Reached - Upgrade Required"
        elif limit_type == "monthly":
            title = "🚫 Monthly Limit Reached - Upgrade Required"
        elif limit_type == "active_streams":
            title = "🚫 Active Stream Limit Reached\nClose another stream and try again."
        else:
            title = "🚫 Server Stream Limit Reached\nPlease try again shortly."

        return {
            "streams": [
                {
                    "name": "Limit Reached",
                    "title": title,
                    "url": token_data["limit_video"]
                }
            ],
            "cacheMaxAge": 0,
            "staleRevalidate": 0,
            "staleError": 0,
        }

    if _maintenance_block(token_data):
        return {
            "streams": [
                {
                    "name": "🛠 Under Maintenance",
                    "title": "The server is temporarily under maintenance.\nPlease check back a little later.",
                    "url": MAINTENANCE_VIDEO_URL,
                }
            ],
            "cacheMaxAge": 0,
            "staleRevalidate": 0,
            "staleError": 0,
        }

    if media_type == "tv" and id.startswith(IPTV_ID_PREFIX):
        settings = await get_iptv_settings(db)
        if not settings.get("enabled"):
            return {
                "streams": [],
                "cacheMaxAge": 300,
                "staleRevalidate": 300,
                "staleError": 3600,
            }
        channel_id = id.removeprefix(IPTV_ID_PREFIX)
        channel = await get_iptv_channel(db, channel_id)
        return {
            "streams": build_iptv_streams(channel, token) if channel else [],
            "cacheMaxAge": 120,
            "staleRevalidate": 120,
            "staleError": 600,
        }

    try:
        parsed = _parse_stremio_id(id)
        imdb_id = None if parsed["is_tmdb"] else parsed["imdb_id"]
        tmdb_id = parsed.get("tmdb_id")
        season_num = parsed["season_num"]
        episode_num = parsed["episode_num"]
    except (ValueError, IndexError):
        raise HTTPException(status_code=400, detail="Invalid Stremio ID format")

    # ------------------------------------------------------------------
    # Stream-list micro-cache: repeat picker opens for the same
    # (token, media_type, id) within the TTL skip the DB fetch + stream
    # building + sorting entirely. Key includes the token because stream
    # URLs embed it and quality_filter/quality_sort are per-token config.
    # ------------------------------------------------------------------
    _settings = SettingsManager.current()
    _sl_cache_key = (str(token), str(media_type), str(id))
    _signed_urls = getattr(_settings, "signed_urls_enabled", False)
    if not _signed_urls and bool(getattr(Telegram, "STREAM_LIST_CACHE_ENABLED", True)):
        try:
            cached_payload = _stream_list_cache_get(_sl_cache_key)
            if cached_payload is not None:
                try:
                    cached_streams = cached_payload.get("streams") or []
                    if bool(getattr(Telegram, "STREAM_PICKER_PREBUFFER_ENABLED", True)) and cached_streams:
                        max_candidates = max(
                            1,
                            int(getattr(Telegram, "STREAM_PICKER_PREBUFFER_CANDIDATES", 2) or 2),
                        )
                        for qid in _extract_top_dl_quality_ids(cached_streams, max_candidates):
                            asyncio.create_task(_warm_tgstream_for_quality_id(qid))
                except Exception as e:
                    LOGGER.debug("Stream list cache hit warm hint error: %s", e)
                return cached_payload
        except Exception:
            pass

    media_details = await db.get_media_details(
        imdb_id=imdb_id,
        season_number=season_num,
        episode_number=episode_num,
        tmdb_id=tmdb_id,
        media_type=media_type,
    )

    streams = []
    if media_details:
        if not _media_visible_to_token(media_details, token_data, allow_searchable_exclusive=True):
            return {
                "streams": [],
                "cacheMaxAge": 0,
                "staleRevalidate": 0,
                "staleError": 0,
            }
        # AIOStreams formatter metadata (upstream v5.2.0): the formatter's
        # {metadata.*} fields read title/year/season/episode from here.
        fmt_meta = {
            "queryType": media_type,
            "type": media_type,
            "isAnime": bool(media_details.get("is_anime")),
            "title": media_details.get("title"),
            "year": media_details.get("release_year"),
            "season": season_num,
            "episode": episode_num,
        }
        _stream_formatter = _settings.stream_formatter
        for quality in media_details.get("telegram", []):
            # Dead-link checker verdicts are honored here: flagged-dead files
            # must not render in the picker (an admin purge removes them later).
            if quality.get("hidden_from_stremio") or quality.get("is_dead"):
                continue
            source_type = quality.get("source_type") or "telegram"
            if source_type == "telegram" and not quality.get("id"):
                continue
            filename = quality.get("name", "")
            quality_str = quality.get("quality", "HD")
            size = quality.get("size", "")
            size_bytes = parse_size_to_bytes(size)

            # behaviorHints: bingeGroup ties episodes for Stremio auto-advance
            # (pairs with the 90% binge prewarm); videoSize is the standard
            # size field several players read.
            episode_group = (
                f"telegram-stremio-{imdb_id}"
                if media_type == "series" and season_num is not None and episode_num is not None
                else None
            )
            stream_hints = {}
            if episode_group:
                stream_hints["bingeGroup"] = episode_group
            video_size_hint = quality.get("video_size") or size_bytes
            try:
                if video_size_hint and int(video_size_hint) > 0:
                    stream_hints["videoSize"] = int(video_size_hint)
            except (TypeError, ValueError):
                if size_bytes > 0:
                    stream_hints["videoSize"] = size_bytes
            hint_filename = quality.get("filename") or filename
            if hint_filename:
                stream_hints["filename"] = str(hint_filename)
            video_hash = quality.get("video_hash")
            if video_hash:
                stream_hints["videoHash"] = str(video_hash).lower()
            episode_hints = stream_hints or None

            # AIOStreams formatter override (upstream v5.2.0): when a preset or
            # custom template is active its output replaces the built-in name,
            # and the fork's badge prefix stays default-only (the formatter
            # renders its own annotations). Skip PTN.parse when formatter != default.
            if _stream_formatter != "default":
                custom = format_stream(
                    _settings,
                    filename,
                    size_bytes,
                    addon_name=ADDON_NAME,
                    is_split=bool(quality.get("group_key") or quality.get("parts")),
                    meta=fmt_meta,
                )
                if custom:
                    stream_name, stream_title = custom
                else:
                    stream_name, stream_title = format_stream_details(
                        filename, quality_str, size
                    )
            else:
                stream_name, stream_title = format_stream_details(
                    filename, quality_str, size
                )
                badges = []
                if quality.get("recommended"):
                    badges.append("Recommended")
                if quality.get("parts"):
                    badges.append("Split")
                if quality.get("flagged_duplicate"):
                    badges.append("Duplicate")
                if quality.get("quality_note"):
                    badges.append(str(quality.get("quality_note"))[:40])
                if badges:
                    stream_name = f"{' | '.join(badges)} | {stream_name}"

            if source_type == "local_vps":
                local_stream = await build_local_vps_stream(token, quality, stream_name, binge_group=episode_group)
                if local_stream:
                    local_stream["_recommended"] = bool(quality.get("recommended"))
                    streams.append(local_stream)
                continue

            if source_type == "torrent":
                info_hash = quality.get("info_hash")
                if info_hash:
                    torrent_stats, download_job = await asyncio.gather(
                        db.get_torrent_stats(info_hash),
                        db.get_torrent_download(info_hash),
                    )
                else:
                    torrent_stats, download_job = None, None
                db.queue_torrent_stats_refresh(
                    info_hash,
                    quality.get("sources") or [],
                    torrent_private=bool(quality.get("torrent_private", False)),
                )
                torrent_stream = build_torrent_stream(quality, stream_name, stream_title, torrent_stats, binge_group=episode_group)
                if torrent_stream:
                    torrent_stream["_recommended"] = bool(quality.get("recommended"))
                    streams.append(torrent_stream)
                downloaded_stream = await build_downloaded_torrent_stream(
                    token,
                    quality,
                    stream_name,
                    download_job,
                    season_number=season_num,
                    episode_number=episode_num,
                    binge_group=episode_group,
                )
                if downloaded_stream:
                    downloaded_stream["_recommended"] = bool(quality.get("recommended"))
                    streams.append(downloaded_stream)
                continue

            if source_type == "youtube":
                youtube_stream = build_youtube_stream(quality, stream_name, stream_title, binge_group=episode_group)
                if youtube_stream:
                    youtube_stream["_recommended"] = bool(quality.get("recommended"))
                    streams.append(youtube_stream)
                continue

            original_url = _maybe_sign_url(
                f"{BASE_URL}/dl/{token}/{quality.get('id')}/video.mkv",
                "dl",
                token,
                str(quality.get("id")),
            )
            proxy_url = f"{Telegram.HTTP_PROXY_URL}{original_url}" if Telegram.PROXY and Telegram.HTTP_PROXY_URL else None

            if Telegram.SHOW_PROXY_AND_NON_PROXY_BOTH and proxy_url:
                streams.append({
                    "name": f"{stream_name} (Proxy)",
                    "title": stream_title,
                    "url": proxy_url,
                    "size_bytes": size_bytes,
                    "_recommended": bool(quality.get("recommended")),
                    **({"behaviorHints": dict(episode_hints)} if episode_hints else {}),
                })
                streams.append({
                    "name": f"{stream_name} (Direct)",
                    "title": stream_title,
                    "url": original_url,
                    "size_bytes": size_bytes,
                    "_recommended": bool(quality.get("recommended")),
                    **({"behaviorHints": dict(episode_hints)} if episode_hints else {}),
                })
            elif proxy_url:
                streams.append({
                    "name": stream_name,
                    "title": stream_title,
                    "url": proxy_url,
                    "size_bytes": size_bytes,
                    "_recommended": bool(quality.get("recommended")),
                    **({"behaviorHints": episode_hints} if episode_hints else {}),
                })
            else:
                streams.append({
                    "name": stream_name,
                    "title": stream_title,
                    "url": original_url,
                    "size_bytes": size_bytes,
                    "_recommended": bool(quality.get("recommended")),
                    **({"behaviorHints": episode_hints} if episode_hints else {}),
                })

    #----- Global Search fallback when the library has no streams for this title/episode
    if not streams and is_global_search_enabled():
        try:
            streams.extend(
                await _global_streams_for(token, imdb_id, media_type, season_num, episode_num)
            )
        except Exception as e:
            LOGGER.error(f"[GLOBAL SEARCH] stream search failed for {imdb_id}: {e}")

    #----- Per-token quality filter (fall back to all if it would hide everything)
    config = token_data.get("config") or {}
    quality_filter = set(config.get("quality_filter") or [])
    if quality_filter and streams:
        filtered = [s for s in streams if stream_res_label(s.get("name", "")) in quality_filter]
        if filtered:
            streams = filtered

    #----- Recommended tie-breaker within quality sort (per-token asc/desc, size as tie-breaker)
    _sort_sign = -1 if config.get("quality_sort") != "asc" else 1
    streams.sort(
        key=lambda s: (
            _sort_sign * get_resolution_priority(s.get("name", "")),
            _sort_sign * (s.get("size_bytes") or 0),
            0 if s.get("_recommended") else 1,
        )
    )
    for s in streams:
        s.pop("_recommended", None)

    # Deduplicate stream names — Stremio collapses streams with identical names,
    # so when two files share the same caption we append (1), (2) ... to each duplicate.
    name_count: dict = {}
    for s in streams:
        name_count[s["name"]] = name_count.get(s["name"], 0) + 1

    seen: dict = {}
    # Duplicate-name suffixing stays default-only: formatter presets already
    # disambiguate rows (upstream v5.2.0).
    if _settings.stream_formatter == "default":
        for s in streams:
            if name_count[s["name"]] > 1:
                seen[s["name"]] = seen.get(s["name"], 0) + 1
                s["name"] = f"{s['name']} ({seen[s['name']]})"

    # ------------------------------------------------------------------
    # Stream Picker Pre-Buffering ("The YouTube 0ms Click")
    # Pre-buffers Chunk 0 (256 KB) of the top-ranked stream(s) into HeadCache
    # while the user is browsing the quality picker modal. Also warms the file
    # tail + container index and the MTProto session on the likely route so
    # the actual tap is instant even on a cold boot.
    # ------------------------------------------------------------------
    if bool(getattr(Telegram, "STREAM_PICKER_PREBUFFER_ENABLED", True)) and streams:
        try:
            max_candidates = max(1, int(getattr(Telegram, "STREAM_PICKER_PREBUFFER_CANDIDATES", 2) or 2))
            for quality_id in _extract_top_dl_quality_ids(streams, max_candidates):
                asyncio.create_task(_trigger_picker_prebuffer(quality_id))
        except Exception as e:
            LOGGER.debug("Stream picker pre-buffer dispatch error: %s", e)

    payload = {
        "streams": streams,
        "cacheMaxAge": 0,
        "staleRevalidate": 0,
        "staleError": 0,
    }
    if not _signed_urls and bool(getattr(Telegram, "STREAM_LIST_CACHE_ENABLED", True)):
        try:
            _stream_list_cache_put(_sl_cache_key, payload)
        except Exception:
            pass
    return payload


# ---------------------------------------------------------------------------
# Stream-list micro-cache (bounded LRU + TTL) — mirrors tokens._TOKEN_CACHE
# ---------------------------------------------------------------------------
_STREAM_LIST_CACHE: "OrderedDict[tuple, tuple]" = OrderedDict()


def _stream_list_cache_get(key: tuple):
    ttl = max(1, int(getattr(Telegram, "STREAM_LIST_CACHE_TTL_SEC", 20) or 20))
    entry = _STREAM_LIST_CACHE.get(key)
    if entry is None:
        return None
    payload, ts = entry
    if (time.time() - ts) > ttl:
        _STREAM_LIST_CACHE.pop(key, None)
        return None
    _STREAM_LIST_CACHE.move_to_end(key)
    return payload


def _stream_list_cache_put(key: tuple, payload: dict) -> None:
    max_entries = max(4, int(getattr(Telegram, "STREAM_LIST_CACHE_MAX_ENTRIES", 128) or 128))
    _STREAM_LIST_CACHE[key] = (payload, time.time())
    _STREAM_LIST_CACHE.move_to_end(key)
    while len(_STREAM_LIST_CACHE) > max_entries:
        _STREAM_LIST_CACHE.popitem(last=False)


def _extract_top_dl_quality_ids(streams: list, max_candidates: int = 2) -> list[str]:
    """Return deduplicated quality IDs from the top ``max_candidates`` ``/dl/`` streams."""
    seen_quality_ids = set()
    quality_ids: list[str] = []
    for s in streams[:max_candidates]:
        top_url = str(s.get("url") or "")
        if "/dl/" not in top_url:
            continue
        parts = [p for p in top_url.split("/") if p]
        if "dl" not in parts:
            continue
        dl_idx = parts.index("dl")
        if len(parts) <= dl_idx + 2:
            continue
        quality_id = parts[dl_idx + 2]
        if quality_id in seen_quality_ids:
            continue
        seen_quality_ids.add(quality_id)
        quality_ids.append(quality_id)
    return quality_ids


async def _warm_tgstream_for_quality_id(quality_id: str) -> None:
    """Best-effort advisory warm hint to ``tgstream`` on repeat picker opens."""
    try:
        from Backend.helper.encrypt import decode_string
        from Backend.helper import tgstream_client

        decoded = await decode_string(quality_id)
        if not decoded or decoded.get("parts") or decoded.get("zip"):
            return
        msg_id = decoded.get("msg_id")
        raw_chat_id = decoded.get("chat_id")
        if not msg_id or not raw_chat_id:
            return
        chat_id = int(raw_chat_id) if str(raw_chat_id).startswith("-") else int(f"-100{raw_chat_id}")
        await tgstream_client.warm_hint(chat_id, int(msg_id), quality_id)
    except Exception as e:
        LOGGER.debug("tgstream warm hint dispatch error for %s: %s", quality_id, e)


async def _trigger_picker_prebuffer(quality_id: str) -> None:
    """Asynchronously pre-fetch Chunk 0 of the selected stream while user is on the picker screen."""
    try:
        from Backend.helper.encrypt import decode_string
        from Backend.helper.custom_dl import prefetch_stream_head, ByteStreamer
        from Backend.helper import tgstream_client
        from Backend.pyrofork.bot import StreamBot

        decoded = await decode_string(quality_id)
        if not decoded or decoded.get("parts") or decoded.get("zip"):
            return
        msg_id = decoded.get("msg_id")
        raw_chat_id = decoded.get("chat_id")
        if not msg_id or not raw_chat_id:
            return

        chat_id = int(raw_chat_id) if str(raw_chat_id).startswith("-") else int(f"-100{raw_chat_id}")
        msg_id_int = int(msg_id)
        asyncio.create_task(tgstream_client.warm_hint(chat_id, msg_id_int, quality_id))
        from Backend.fastapi.routes.stream_routes import get_streamer
        streamer = get_streamer(0)
        file_id = await streamer.get_file_properties(chat_id=chat_id, message_id=msg_id_int)
        if file_id:
            LOGGER.info("Picker prebuffer: starting prefetch for (%s, %s)", chat_id, msg_id_int)
            await prefetch_stream_head(file_id, streamer, chat_id=chat_id, message_id=msg_id_int)

            # Tail + container-index pre-warm: Cues/moov parsing needs the file
            # tail, and the index powers exact skip pre-warm + runway math.
            # Reuse the already-warm picker session to avoid FloodWait on auth.
            try:
                from Backend.helper.custom_dl import prefetch_file_tail
                from Backend.helper import media_index
                await prefetch_file_tail(file_id, streamer, chat_id=chat_id, message_id=msg_id_int)
                try:
                    _idx_sess = await streamer._get_media_session(file_id)
                    _idx_loc = await streamer._get_location(file_id)
                except Exception:
                    _idx_sess = None
                    _idx_loc = None
                await media_index.build_media_index(
                    file_id, streamer, chat_id=chat_id, message_id=msg_id_int,
                    media_session=_idx_sess, location=_idx_loc,
                )
            except Exception as e:
                LOGGER.debug("Picker tail/index prewarm failed for (%s, %s): %s", chat_id, msg_id_int, e)

            # MTProto session pre-warm on the likely smart-routed client —
            # hides the cold Auth/ExportAuthorization cost behind picker time.
            if bool(getattr(Telegram, "STREAM_PICKER_SESSION_PREWARM", True)):
                try:
                    from Backend.fastapi.routes.stream_routes import get_streamer, select_best_client
                    dc = int(getattr(file_id, "dc_id", 0) or 0)
                    if dc:
                        best_idx = select_best_client(dc)
                        if best_idx is not None:
                            await get_streamer(best_idx).get_or_create_media_session(dc)
                            LOGGER.debug("Picker session prewarm: client %s media session for DC %s ready", best_idx, dc)
                except Exception as e:
                    LOGGER.debug("Picker session prewarm failed for (%s, %s): %s", chat_id, msg_id_int, e)
    except Exception as e:
        LOGGER.warning("Picker prebuffer failed for quality_id=%s: %s", quality_id, e)

@router.head("/{token}/install")
async def stremio_install_head(token: str, token_data: dict = Depends(verify_token)):
    from fastapi.responses import Response
    return Response(status_code=200)


@router.get("/{token}/install")
async def stremio_install(request: Request, token: str, token_data: dict = Depends(verify_token)):
    from fastapi.responses import HTMLResponse

    scheme = request.headers.get("x-forwarded-proto", request.url.scheme)
    host = request.headers.get("x-forwarded-host", request.headers.get("host", request.url.netloc))
    manifest_url = f"{scheme}://{host}/stremio/{token}/manifest.json"
    stremio_url = f"stremio://{host}/stremio/{token}/manifest.json"

    html_content = f"""
    <!DOCTYPE html>
    <html>
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Installing Stremio Addon...</title>
        <style>
            body {{
                background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
                min-height: 100vh;
                display: flex;
                align-items: center;
                justify-content: center;
                font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
                margin: 0;
                color: white;
            }}
            .container {{
                text-align: center;
                padding: 40px;
                background: rgba(255,255,255,0.1);
                border-radius: 20px;
                backdrop-filter: blur(10px);
                max-width: 420px;
            }}
            h1 {{ margin-bottom: 20px; }}
            .spinner {{
                width: 50px;
                height: 50px;
                border: 4px solid rgba(255,255,255,0.3);
                border-top-color: white;
                border-radius: 50%;
                animation: spin 1s linear infinite;
                margin: 20px auto;
            }}
            @keyframes spin {{ to {{ transform: rotate(360deg); }} }}
            .btn {{
                margin-top: 12px;
                padding: 14px 28px;
                background: white;
                color: #667eea;
                border-radius: 10px;
                text-decoration: none;
                font-weight: bold;
                display: inline-block;
            }}
            .btn-secondary {{
                background: rgba(255,255,255,0.2);
                color: white;
                font-size: 0.9em;
            }}
            .links {{ margin-top: 25px; }}
            #status {{ font-size: 0.85em; opacity: 0.8; margin-top: 15px; }}
        </style>
    </head>
    <body>
        <div class="container">
            <h1>🎬 Installing Addon...</h1>
            <div class="spinner"></div>
            <p id="status">Opening Stremio to install addon...</p>
            <div class="links" style="display:none" id="fallback">
                <p>If Stremio didn't open automatically:</p>
                <a href="{stremio_url}" class="btn">Open in Stremio App</a><br>
                <a href="{manifest_url}" class="btn btn-secondary">Open Manifest URL</a>
            </div>
        </div>
        <script>
            var isAndroid = /android/i.test(navigator.userAgent);
            var manifestUrl = {manifest_url!r};
            var switchedApp = false;

            document.addEventListener('visibilitychange', function() {{
                if (document.hidden) switchedApp = true;
            }});

            function showManualInstallHint() {{
                if (!switchedApp) {{
                    document.getElementById('status').textContent = 'If app did not open, use the button below.';
                }}
            }}

            if (isAndroid) {{
                var intentUrl = "intent://" + manifestUrl.replace('https://', '').replace('http://', '') + "#Intent;scheme=stremio;package=com.stremio.one;end";
                window.location.href = intentUrl;
                setTimeout(showManualInstallHint, 1600);
            }} else {{
                window.location.href = {stremio_url!r};
                setTimeout(showManualInstallHint, 1800);
            }}

            setTimeout(function() {{
                document.getElementById('fallback').style.display = 'block';
                document.getElementById('status').textContent = 'Taking too long?';
            }}, 3000);
        </script>
    </body>
    </html>
    """
    return HTMLResponse(content=html_content)


@router.get("/open/{media_type}/{id}")
async def stremio_open(request: Request, media_type: str, id: str, season: int = None, episode: int = None):
    from fastapi.responses import HTMLResponse

    if media_type in ("series", "tv"):
        if season and episode:
            detail_path = f"detail/series/{id}/{id}:{season}:{episode}"
        else:
            detail_path = f"detail/series/{id}"
    else:
        detail_path = f"detail/movie/{id}/{id}"

    stremio_url = f"stremio:///{detail_path}"
    web_url = f"https://web.stremio.com/#/{detail_path}"

    html_content = f"""
    <!DOCTYPE html>
    <html>
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Opening Stremio...</title>
        <style>
            body {{
                background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
                min-height: 100vh;
                display: flex;
                align-items: center;
                justify-content: center;
                font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
                margin: 0;
                color: white;
            }}
            .container {{
                text-align: center;
                padding: 40px;
                background: rgba(255,255,255,0.1);
                border-radius: 20px;
                backdrop-filter: blur(10px);
                max-width: 420px;
            }}
            h1 {{ margin-bottom: 20px; }}
            .spinner {{
                width: 50px;
                height: 50px;
                border: 4px solid rgba(255,255,255,0.3);
                border-top-color: white;
                border-radius: 50%;
                animation: spin 1s linear infinite;
                margin: 20px auto;
            }}
            @keyframes spin {{ to {{ transform: rotate(360deg); }} }}
            .btn {{
                margin-top: 12px;
                padding: 14px 28px;
                background: white;
                color: #667eea;
                border-radius: 10px;
                text-decoration: none;
                font-weight: bold;
                display: inline-block;
            }}
            .btn-secondary {{
                background: rgba(255,255,255,0.2);
                color: white;
                font-size: 0.9em;
            }}
            .links {{ margin-top: 25px; }}
            #status {{ font-size: 0.85em; opacity: 0.8; margin-top: 15px; }}
        </style>
    </head>
    <body>
        <div class="container">
            <h1>🎬 Opening Stremio...</h1>
            <div class="spinner"></div>
            <p id="status">Launching Stremio app...</p>
            <div class="links" style="display:none" id="fallback">
                <p>If Stremio didn't open automatically:</p>
                <a href="{stremio_url}" class="btn">Open in Stremio</a><br>
                <a href="{web_url}" class="btn btn-secondary">Open in Web Player</a>
            </div>
        </div>
        <script>
            var isAndroid = /android/i.test(navigator.userAgent);
            if (isAndroid) {{
                window.location.href = "intent://{detail_path}#Intent;scheme=stremio;package=com.stremio.one;end";
            }} else {{
                window.location.href = {stremio_url!r};
            }}
            setTimeout(function() {{
                document.getElementById('fallback').style.display = 'block';
                document.getElementById('status').textContent = 'Taking too long?';
            }}, 3000);
        </script>
    </body>
    </html>
    """
    return HTMLResponse(content=html_content)


@router.get("/invite/{code}")
async def invite_claim_page(code: str):
    """Self-serve invite landing page for minting a new personal token."""
    clean_code = "".join(ch for ch in str(code or "") if ch.isalnum())[:32]
    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Claim Invite - Telegram Stremio</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0f0f13; color: #f4f4f5; display: flex; justify-content: center; align-items: center; min-height: 100vh; margin: 0; padding: 16px; }}
        .card {{ background: #18181f; border: 1px solid #2a2a35; border-radius: 14px; padding: 28px; max-width: 440px; width: 100%; }}
        h1 {{ font-size: 1.35rem; margin: 0 0 8px; }}
        p {{ color: #a1a1aa; font-size: 0.92rem; margin: 0 0 18px; }}
        input {{ width: 100%; box-sizing: border-box; padding: 10px 12px; border-radius: 8px; border: 1px solid #333342; background: #0f0f13; color: #fff; margin-bottom: 12px; font-size: 0.95rem; }}
        button {{ width: 100%; padding: 11px; border-radius: 8px; border: 0; background: #6366f1; color: #fff; font-weight: 600; cursor: pointer; font-size: 0.95rem; }}
        .result {{ margin-top: 16px; padding: 12px; border-radius: 8px; background: #121218; border: 1px solid #2e2e3d; word-break: break-all; display: none; }}
    </style>
</head>
<body>
    <div class="card">
        <h1>Claim Your Personal Addon</h1>
        <p>Enter your name below to activate invite code <strong>{clean_code}</strong>.</p>
        <input id="viewerName" type="text" placeholder="Your name (e.g. Alex)" maxlength="60" />
        <button id="claimBtn" onclick="claimInvite()">Activate Invite</button>
        <div id="result" class="result"></div>
    </div>
    <script>
        async function claimInvite() {{
            const btn = document.getElementById('claimBtn');
            const out = document.getElementById('result');
            const name = document.getElementById('viewerName').value.trim();
            btn.disabled = true;
            out.style.display = 'block';
            out.textContent = 'Activating...';
            try {{
                const res = await fetch('/stremio/api/invite/claim', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify({{ code: {clean_code!r}, name: name }})
                }});
                const data = await res.json();
                if (!res.ok) {{
                    out.textContent = data.detail || 'Could not claim invite.';
                    btn.disabled = false;
                    return;
                }}
                out.innerHTML = '<strong>Manifest URL:</strong><br>' + data.manifest_url;
            }} catch (e) {{
                out.textContent = 'Request failed.';
                btn.disabled = false;
            }}
        }}
    </script>
</body>
</html>"""
    return HTMLResponse(content=html)


@router.post("/api/invite/claim")
async def claim_invite_api(payload: dict):
    """Self-serve endpoint to claim an invite code and mint a new personal token."""
    code = str((payload or {}).get("code") or "").strip()
    name = str((payload or {}).get("name") or "").strip()
    if not code:
        raise HTTPException(status_code=400, detail="Invite code is required")
    claimed = await db.claim_invite_code(code, viewer_name=name)
    if not claimed:
        raise HTTPException(status_code=404, detail="Invalid, expired, or exhausted invite code")
    token_doc = claimed["token"]
    tok = token_doc["token"]
    return {
        "ok": True,
        "token": tok,
        "name": token_doc.get("name") or "",
        "manifest_url": f"{BASE_URL}/stremio/{tok}/manifest.json",
    }


# ---------------------------------------------------------------------------
# Optional Trakt OAuth & Scrobble
# ---------------------------------------------------------------------------
_TRAKT_OAUTH_STATES: BoundedDict = BoundedDict(256)
_TRAKT_STATE_TTL_SEC = 600


def _trakt_redirect_uri() -> str:
    configured = (getattr(Telegram, "TRAKT_REDIRECT_URI", "") or "").strip()
    if configured:
        return configured
    base = (BASE_URL or getattr(Telegram, "BASE_URL", "") or "").rstrip("/")
    return f"{base}/stremio/trakt/callback" if base else "/stremio/trakt/callback"


@router.get("/{token}/trakt/auth")
async def trakt_auth_start(token: str, token_data: dict = Depends(verify_token)):
    client_id = (getattr(Telegram, "TRAKT_CLIENT_ID", "") or "").strip()
    if not client_id:
        raise HTTPException(status_code=503, detail="Trakt OAuth is not configured")
    state = secrets.token_urlsafe(24)
    _TRAKT_OAUTH_STATES[state] = (token, time.time())
    params = urlencode({
        "response_type": "code",
        "client_id": client_id,
        "redirect_uri": _trakt_redirect_uri(),
        "state": state,
    })
    return RedirectResponse(url=f"https://trakt.tv/oauth/authorize?{params}", status_code=302)


@router.get("/trakt/callback")
async def trakt_auth_callback(
    code: Optional[str] = None,
    state: Optional[str] = None,
    error: Optional[str] = None,
):
    if error:
        raise HTTPException(status_code=400, detail=f"Trakt authorization error: {error}")
    client_id = (getattr(Telegram, "TRAKT_CLIENT_ID", "") or "").strip()
    client_secret = (getattr(Telegram, "TRAKT_CLIENT_SECRET", "") or "").strip()
    if not client_id or not client_secret:
        raise HTTPException(status_code=503, detail="Trakt OAuth is not configured")
    if not code or not state:
        raise HTTPException(status_code=400, detail="Missing Trakt authorization code or state")

    entry = _TRAKT_OAUTH_STATES.pop(state, None)
    if not entry:
        raise HTTPException(status_code=400, detail="Invalid or expired Trakt OAuth state")
    token, created_ts = entry
    if (time.time() - created_ts) > _TRAKT_STATE_TTL_SEC:
        raise HTTPException(status_code=400, detail="Expired Trakt OAuth state")

    payload = {
        "code": code,
        "client_id": client_id,
        "client_secret": client_secret,
        "redirect_uri": _trakt_redirect_uri(),
        "grant_type": "authorization_code",
    }
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post("https://api.trakt.tv/oauth/token", json=payload)
    except Exception as exc:
        LOGGER.warning("Trakt OAuth token exchange failed: %s", exc)
        raise HTTPException(status_code=502, detail="Trakt token exchange failed")

    if resp.status_code != 200:
        raise HTTPException(status_code=400, detail="Trakt rejected authorization code")

    data = resp.json() or {}
    if not data.get("access_token"):
        raise HTTPException(status_code=400, detail="Trakt response missing access_token")

    trakt_record = {
        "access_token": data.get("access_token"),
        "refresh_token": data.get("refresh_token"),
        "token_type": data.get("token_type", "bearer"),
        "expires_in": data.get("expires_in"),
        "created_at": data.get("created_at") or int(time.time()),
        "scope": data.get("scope", "public"),
        "linked_at": datetime.now(timezone.utc).isoformat(),
    }
    await db.set_token_trakt(token, trakt_record)
    return HTMLResponse(
        content="<!DOCTYPE html><html><body style='font-family:sans-serif;background:#0f0f13;color:#f4f4f5;display:flex;justify-content:center;align-items:center;min-height:100vh'><div><h2>Trakt Linked</h2><p>Your Trakt account is now connected for automatic scrobbling. You can close this tab.</p></div></body></html>"
    )


async def scrobble_to_trakt_if_linked(token: str, media: dict, completion: float) -> bool:
    """Scrobble a completed (>= 0.80) movie or episode to Trakt if the token has linked OAuth."""
    try:
        if not token or not isinstance(media, dict) or completion is None or float(completion) < 0.80:
            return False
        client_id = (getattr(Telegram, "TRAKT_CLIENT_ID", "") or "").strip()
        if not client_id:
            return False
        trakt = await db.get_token_trakt(token)
        if not trakt or not trakt.get("access_token"):
            return False

        ids = {}
        if media.get("imdb_id"):
            ids["imdb"] = str(media["imdb_id"])
        if media.get("tmdb_id") is not None:
            try:
                ids["tmdb"] = int(media["tmdb_id"])
            except (TypeError, ValueError):
                pass
        if not ids:
            return False

        progress = round(min(100.0, max(0.0, float(completion) * 100.0)), 2)
        media_type = str(media.get("media_type") or "").lower()
        if media_type in {"tv", "series"} and media.get("season") is not None and media.get("episode") is not None:
            body = {
                "show": {"ids": ids},
                "episode": {"season": int(media["season"]), "number": int(media["episode"])},
                "progress": progress,
            }
        else:
            body = {
                "movie": {"ids": ids},
                "progress": progress,
            }

        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {trakt['access_token']}",
            "trakt-api-version": "2",
            "trakt-api-key": client_id,
        }
        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.post("https://api.trakt.tv/scrobble/stop", json=body, headers=headers)
        return resp.status_code in (200, 201)
    except Exception as exc:
        LOGGER.debug("Trakt scrobble skipped/failed: %s", exc)
        return False

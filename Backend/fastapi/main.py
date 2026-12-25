from urllib.parse import urlparse
from fastapi import FastAPI, Request, Form, Depends, Query, Body
from fastapi.responses import HTMLResponse, RedirectResponse, Response, JSONResponse
try:
    import orjson  # noqa: F401
    from fastapi.responses import ORJSONResponse as _DefaultJSONResponse
except ImportError:
    _DefaultJSONResponse = JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from starlette.middleware.sessions import SessionMiddleware
from typing import Optional
from Backend import __version__
from Backend.fastapi.themes import get_theme, theme_key
from Backend.config import Telegram
from Backend.fastapi.security.credentials import require_auth
from Backend.fastapi.routes.stream_routes import router as stream_router, decay_client_failures
from Backend.fastapi.routes.stremio_routes import router as stremio_router
from Backend.fastapi.routes.iptv_routes import router as iptv_router
from Backend.fastapi.routes.nuvio_routes import router as nuvio_router
from Backend.fastapi.routes.nuvio_collections import router as nuvio_collections_router
from Backend.fastapi.routes.template_routes import (
    login_page, login_post, logout, set_theme, dashboard_page,
    media_management_page, edit_media_page,
    admin_dashboard_page, admin_subscriptions_page, admin_access_page, vlc_redirect,
    custom_catalogs_page, watch_requests_page, live_tv_page, settings_page, tools_page,
    launch_readiness_page, policy_page, admin_requests_page, public_request_page,
    wrapped_page, insights_page
)
from Backend.fastapi.routes.api_routes import (
    list_media_api, delete_media_api, update_media_api,
    delete_movie_quality_api, delete_tv_quality_api,
    delete_tv_episode_api, delete_tv_season_api,
    create_token_api, revoke_token_api, update_token_limits_api,
    set_token_lifetime_api, set_token_expiry_api, subscription_preflight_api,
    grant_lifetime_api, backfill_token_names_api,
    speed_test_api, speed_test_stream_api,
    get_admin_stats_api, clear_cache_api, get_dead_links_api,
    get_stream_analytics_api, clear_stream_analytics_api, get_user_activity_api,
    get_subscription_plans_api, add_subscription_plan_api,
    update_subscription_plan_api, delete_subscription_plan_api,
    get_all_subscribers_api, manage_subscriber_api,
    get_all_tokens_api, assign_plan_api, link_token_user_api,
    search_media_rescan_api, apply_media_rescan_api,
    resolve_telegram_api, manual_add_media_api,
    search_manual_add_metadata_api, resolve_manual_add_metadata_api, get_manual_add_catalogs_api,
    list_custom_catalogs_api, create_custom_catalog_api, update_custom_catalog_api,
    get_catalog_order_api, update_catalog_order_api,
    get_db_stats_api, setup_status_api, tag_media_api,
    delete_custom_catalog_api, get_custom_catalog_items_api, search_catalog_media_api,
    add_custom_catalog_item_api, remove_custom_catalog_item_api,
    get_media_visibility_api, set_media_visibility_api,
    auto_sync_custom_catalogs_api, auto_catalog_sync_status_api,
    get_auto_catalog_settings_api, update_auto_catalog_settings_api,
    get_duplicate_media_api,
    update_quality_flags_api, clear_quality_flags_api,
    get_iptv_status_api, sync_iptv_api, list_iptv_channels_api,
    update_iptv_channel_api, get_iptv_settings_api, update_iptv_settings_api,
    get_settings_api, update_settings_api,
    session_send_code_api, session_verify_code_api, session_verify_password_api,
    session_status_api, session_disconnect_api, session_reconnect_api, session_remove_api,
    get_tools_channels_api, start_tools_scan_api, cancel_tools_scan_api,
    get_tools_scan_status_api, start_tools_dbcheck_api, cancel_tools_dbcheck_api,
    get_tools_dbcheck_status_api, purge_tools_dead_links_api,
    start_duplicate_check_api, cancel_duplicate_check_api,
    duplicate_check_status_api, purge_duplicates_api,
    bot_admin_scan_api, bot_admin_apply_api, bot_admin_apply_status_api,
    get_manual_session_api, search_manual_session_api,
    set_manual_session_api, clear_manual_session_api,
    get_warp_status_api, apply_warp_api,
    get_launch_readiness_api, run_backup_api, admin_takedown_api,
    request_search_api, request_popular_api, request_submit_api,
    get_requests_api, update_request_api, delete_request_api, fulfill_request_api,
    get_admin_invites_api, create_admin_invite_api, revoke_admin_invite_api,
    get_health_api, get_admin_logs_api, download_admin_logs_api,
    get_insights_overview_api, get_insights_title_api, get_insights_viewer_api,
    get_insights_export_api, get_token_activity_api, get_media_viewers_api,
    export_config_api, import_config_api, restart_app_api,
    resolve_subtitle_api, list_subtitle_languages_api, list_subtitles_api,
    add_subtitles_api, remove_subtitle_api,
    get_movie_nfo_api, get_tv_nfo_api, get_wrapped_api,
)

app = FastAPI(
    title="Telegram Stremio Media Server",
    description="A powerful, self-hosted Telegram Stremio Media Server built with FastAPI, MongoDB, and PyroFork seamlessly integrated with Stremio for automated media streaming and discovery.",
    version=__version__,
    default_response_class=_DefaultJSONResponse,
)

# --- Middleware Setup ---
_CSRF_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
_CSRF_EXACT_OR_SUBPATH = ("/api/admin", "/api/media", "/api/iptv")
_CSRF_PREFIXES = ("/api/custom-catalogs", "/api/tokens")


def _is_csrf_protected_path(path: str) -> bool:
    for prefix in _CSRF_EXACT_OR_SUBPATH:
        if path == prefix or path.startswith(prefix + "/"):
            return True
    return any(path.startswith(prefix) for prefix in _CSRF_PREFIXES)


@app.middleware("http")
async def csrf_origin_check(request: Request, call_next):
    if request.method in _CSRF_METHODS and _is_csrf_protected_path(request.url.path):
        has_auth_header = bool(request.headers.get("authorization"))
        has_cookie = bool(request.cookies.get("session") or request.headers.get("cookie"))
        if not has_auth_header and has_cookie:
            allowed_hosts = set()
            host = (request.headers.get("host") or "").strip().lower()
            if host:
                allowed_hosts.add(host)
            base_netloc = urlparse(str(Telegram.BASE_URL or "")).netloc.strip().lower()
            if base_netloc:
                allowed_hosts.add(base_netloc)

            origin = (request.headers.get("origin") or "").strip()
            referer = (request.headers.get("referer") or "").strip()
            sec_fetch_site = (request.headers.get("sec-fetch-site") or "").strip().lower()

            if origin:
                origin_netloc = urlparse(origin).netloc.strip().lower()
                if not origin_netloc or origin_netloc not in allowed_hosts:
                    return JSONResponse({"detail": "Cross-origin request forbidden"}, status_code=403)
            elif referer:
                referer_netloc = urlparse(referer).netloc.strip().lower()
                if not referer_netloc or referer_netloc not in allowed_hosts:
                    return JSONResponse({"detail": "Cross-origin request forbidden"}, status_code=403)
            elif sec_fetch_site == "cross-site":
                return JSONResponse({"detail": "Cross-origin request forbidden"}, status_code=403)
    return await call_next(request)


app.add_middleware(
    SessionMiddleware,
    secret_key=Telegram.SESSION_SECRET,
    same_site="lax",
    https_only=str(Telegram.BASE_URL or "").lower().startswith("https://"),
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://web.stremio.com",
        "https://stremio.com",
        "https://app.strem.io",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

try:
    app.mount("/static", StaticFiles(directory="Backend/fastapi/static"), name="static")
except Exception:
    pass

@app.on_event("startup")
async def _startup():
    import asyncio
    asyncio.create_task(decay_client_failures())

# --- Include existing API routers ---
app.include_router(stream_router)
app.include_router(stremio_router)
app.include_router(iptv_router)
app.include_router(nuvio_router)
app.include_router(nuvio_collections_router)

# --- Public Routes (No Authentication Required) ---
@app.get("/login", response_class=HTMLResponse)
async def login_get(request: Request):
    return await login_page(request)

@app.post("/login", response_class=HTMLResponse)
async def login_post_route(request: Request, username: str = Form(...), password: str = Form(...)):
    return await login_post(request, username, password)

@app.get("/logout")
async def logout_route(request: Request):
    return await logout(request)

@app.post("/set-theme")
async def set_theme_route(request: Request, theme: str = Form(None)):
    return await set_theme(request, theme)

@app.get("/vlc/{token}/{id}", response_class=HTMLResponse)
async def vlc(request: Request, token: str, id: str):
    return await vlc_redirect(request, token, id)

@app.get("/terms", response_class=HTMLResponse)
async def terms(request: Request):
    return await policy_page(request, "terms")

@app.get("/privacy", response_class=HTMLResponse)
async def privacy(request: Request):
    return await policy_page(request, "privacy")

@app.get("/acceptable-use", response_class=HTMLResponse)
async def acceptable_use(request: Request):
    return await policy_page(request, "acceptable-use")

@app.get("/takedown", response_class=HTMLResponse)
async def takedown(request: Request):
    return await policy_page(request, "takedown")

@app.get("/request", response_class=HTMLResponse)
async def public_request(request: Request):
    return await public_request_page(request)

@app.get("/wrapped/{token}", response_class=HTMLResponse)
async def wrapped_view(request: Request, token: str):
    return await wrapped_page(request, token)

@app.get("/api/request/search")
async def request_search(q: str = Query("", max_length=120)):
    return await request_search_api(q)

@app.get("/api/request/popular")
async def request_popular():
    return await request_popular_api()

@app.post("/api/request/submit")
async def request_submit(request: Request):
    payload = await request.json()
    client_ip = request.headers.get("x-forwarded-for", "").split(",", 1)[0].strip()
    client_ip = client_ip or (request.client.host if request.client else "unknown")
    return await request_submit_api(payload, client_ip)

# --- Protected Routes (Authentication Required) ---
@app.get("/", response_class=HTMLResponse)
async def root(request: Request, _: bool = Depends(require_auth)):
    return await dashboard_page(request, _)

@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard(request: Request, _: bool = Depends(require_auth)):
    return await dashboard_page(request, _)

@app.get("/admin/dashboard", response_class=HTMLResponse)
async def admin_dashboard(request: Request, _: bool = Depends(require_auth)):
    return await admin_dashboard_page(request, _)

@app.get("/media/manage", response_class=HTMLResponse)
async def media_management(request: Request, media_type: str = "movie", custom: str | None = None, _: bool = Depends(require_auth)):
    return await media_management_page(request, media_type, custom, _)

@app.get("/catalogs", response_class=HTMLResponse)
async def custom_catalogs(request: Request, _: bool = Depends(require_auth)):
    return await custom_catalogs_page(request, _)

@app.get("/watch-requests", response_class=HTMLResponse)
async def watch_requests(request: Request, _: bool = Depends(require_auth)):
    return await watch_requests_page(request, _)

@app.get("/live-tv", response_class=HTMLResponse)
async def live_tv(request: Request, _: bool = Depends(require_auth)):
    return await live_tv_page(request, _)

@app.get("/admin/settings", response_class=HTMLResponse)
async def admin_settings(request: Request, _: bool = Depends(require_auth)):
    return await settings_page(request, _)

@app.get("/admin/tools", response_class=HTMLResponse)
async def admin_tools(request: Request, _: bool = Depends(require_auth)):
    return await tools_page(request, _)

@app.get("/api/admin/tools/manual-session")
async def get_manual_session(_: bool = Depends(require_auth)):
    return await get_manual_session_api()

@app.get("/api/admin/tools/manual-session/search")
async def search_manual_session(query: str = Query("", max_length=160), _: bool = Depends(require_auth)):
    return await search_manual_session_api(query)

@app.post("/api/admin/tools/manual-session")
async def set_manual_session(payload: dict, _: bool = Depends(require_auth)):
    return await set_manual_session_api(payload)

@app.delete("/api/admin/tools/manual-session")
async def clear_manual_session(_: bool = Depends(require_auth)):
    return await clear_manual_session_api()

@app.get("/admin/launch-readiness", response_class=HTMLResponse)
async def admin_launch_readiness(request: Request, _: bool = Depends(require_auth)):
    return await launch_readiness_page(request, _)

@app.get("/admin/requests", response_class=HTMLResponse)
async def admin_requests(request: Request, _: bool = Depends(require_auth)):
    return await admin_requests_page(request, _)

@app.get("/media/edit", response_class=HTMLResponse)
async def edit_media(request: Request, tmdb_id: int, db_index: int, media_type: str, _: bool = Depends(require_auth)):
    return await edit_media_page(request, tmdb_id, db_index, media_type, _)

@app.get("/api/media/list")
async def list_media(
    media_type: str = Query("movie", regex="^(movie|tv)$"),
    page: int = Query(1, ge=1),
    page_size: int = Query(24, ge=1, le=100),
    search: str = Query("", max_length=100),
    _: bool = Depends(require_auth)
):
    return await list_media_api(media_type, page, page_size, search)

@app.delete("/api/media/delete")
async def delete_media(tmdb_id: int, db_index: int, media_type: str, _: bool = Depends(require_auth)):
    return await delete_media_api(tmdb_id, db_index, media_type)

@app.put("/api/media/update")
async def update_media(request: Request, tmdb_id: int, db_index: int, media_type: str, _: bool = Depends(require_auth)):
    return await update_media_api(request, tmdb_id, db_index, media_type)

@app.get("/api/media/rescan/search")
async def search_media_rescan(
    media_type: str = Query(..., regex="^(movie|tv)$"),
    query: str = Query(..., min_length=1, max_length=120),
    year: int | None = Query(None),
    _: bool = Depends(require_auth),
):
    return await search_media_rescan_api(media_type, query, year)

@app.post("/api/media/rescan/apply")
async def apply_media_rescan(
    request: Request,
    tmdb_id: int,
    db_index: int,
    media_type: str = Query(..., regex="^(movie|tv)$"),
    _: bool = Depends(require_auth),
):
    return await apply_media_rescan_api(request, tmdb_id, db_index, media_type)

@app.post("/api/media/resolve-telegram")
async def resolve_telegram_message_route(payload: dict, _: bool = Depends(require_auth)):
    return await resolve_telegram_api(payload)

@app.post("/api/media/manual-add")
async def manual_add_media_route(payload: dict, _: bool = Depends(require_auth)):
    return await manual_add_media_api(payload)

@app.get("/api/media/manual-add/search")
async def search_manual_add_metadata(
    media_type: str = Query(..., regex="^(movie|tv)$"),
    query: str = Query(..., min_length=1, max_length=160),
    year: int | None = Query(None),
    _: bool = Depends(require_auth),
):
    return await search_manual_add_metadata_api(media_type, query, year)

@app.get("/api/media/manual-add/metadata")
async def resolve_manual_add_metadata(
    media_type: str = Query(..., regex="^(movie|tv)$"),
    selected_id: str = Query(..., min_length=1, max_length=80),
    _: bool = Depends(require_auth),
):
    return await resolve_manual_add_metadata_api(media_type, selected_id)

@app.get("/api/media/manual-add/catalogs")
async def get_manual_add_catalogs(_: bool = Depends(require_auth)):
    return await get_manual_add_catalogs_api()

@app.delete("/api/media/delete-quality")
async def delete_movie_quality(tmdb_id: int, db_index: int, id: str, _: bool = Depends(require_auth)):
    return await delete_movie_quality_api(tmdb_id, db_index, id)

@app.delete("/api/media/delete-tv-quality")
async def delete_tv_quality(tmdb_id: int, db_index: int, season: int, episode: int, id: str, _: bool = Depends(require_auth)):
    return await delete_tv_quality_api(tmdb_id, db_index, season, episode, id)

@app.delete("/api/media/delete-tv-episode")
async def delete_tv_episode(tmdb_id: int, db_index: int, season: int, episode: int, _: bool = Depends(require_auth)):
    return await delete_tv_episode_api(tmdb_id, db_index, season, episode)

@app.delete("/api/media/delete-tv-season")
async def delete_tv_season(tmdb_id: int, db_index: int, season: int, _: bool = Depends(require_auth)):
    return await delete_tv_season_api(tmdb_id, db_index, season)

@app.get("/api/media/duplicates")
async def get_media_duplicates(_: bool = Depends(require_auth)):
    return await get_duplicate_media_api()

@app.get("/api/admin/user-activity")
async def user_activity(page: int = 1, per_page: int = 12, _: bool = Depends(require_auth)):
    return await get_user_activity_api(page, per_page)


#----- Manual subtitle management
@app.get("/api/media/subtitles/languages")
async def subtitle_languages(_: bool = Depends(require_auth)):
    return list_subtitle_languages_api()


@app.get("/api/media/subtitles")
async def list_subtitles(media_type: str, tmdb_id: int, db_index: int, _: bool = Depends(require_auth)):
    return await list_subtitles_api(media_type, tmdb_id, db_index)


@app.post("/api/media/subtitles/resolve")
async def resolve_subtitle(payload: dict, _: bool = Depends(require_auth)):
    return await resolve_subtitle_api(payload)


@app.post("/api/media/subtitles/add")
async def add_subtitles(payload: dict, _: bool = Depends(require_auth)):
    return await add_subtitles_api(payload)


@app.post("/api/media/subtitles/remove")
async def remove_subtitle_route(payload: dict, _: bool = Depends(require_auth)):
    return await remove_subtitle_api(payload)

@app.post("/api/media/quality-flags")
async def update_quality_flags(payload: dict, _: bool = Depends(require_auth)):
    return await update_quality_flags_api(payload)

@app.post("/api/media/quality-flags/clear")
async def clear_quality_flags(payload: dict, _: bool = Depends(require_auth)):
    return await clear_quality_flags_api(payload)

@app.get("/api/iptv/status")
async def get_iptv_status(_: bool = Depends(require_auth)):
    return await get_iptv_status_api()

@app.post("/api/iptv/sync")
async def sync_iptv(force: bool = True, _: bool = Depends(require_auth)):
    return await sync_iptv_api(force)

@app.get("/api/iptv/channels")
async def get_iptv_channels(
    search: str = "",
    category: str = "",
    country: str = "",
    hidden: bool | None = None,
    page: int = 1,
    page_size: int = 50,
    _: bool = Depends(require_auth),
):
    return await list_iptv_channels_api(search, category, country, hidden, page, page_size)

@app.patch("/api/iptv/channels/{channel_id}")
async def update_iptv_channel(
    channel_id: str,
    payload: dict,
    _: bool = Depends(require_auth),
):
    return await update_iptv_channel_api(channel_id, payload)

@app.get("/api/iptv/settings")
async def get_iptv_settings_route(_: bool = Depends(require_auth)):
    return await get_iptv_settings_api()

@app.put("/api/iptv/settings")
async def update_iptv_settings_route(payload: dict, _: bool = Depends(require_auth)):
    return await update_iptv_settings_api(payload)

@app.get("/api/admin/settings")
async def get_settings(_: bool = Depends(require_auth)):
    return await get_settings_api()

@app.get("/api/admin/backup/library")
async def admin_backup_library(_: bool = Depends(require_auth)):
    from fastapi.responses import StreamingResponse
    from Backend.helper.backup import export_library
    return StreamingResponse(
        export_library(), media_type="application/gzip",
        headers={"Content-Disposition": 'attachment; filename="telestremio-catalog.json.gz"'},
    )

@app.put("/api/admin/settings")
async def update_settings(payload: dict, _: bool = Depends(require_auth)):
    return await update_settings_api(payload)

@app.post("/api/admin/settings/formatter-preview")
async def formatter_preview(payload: dict, _: bool = Depends(require_auth)):
    #----- Live preview for the AIOStreams-compatible formatter settings card.
    from Backend.helper.stream_formatter import PRESETS, build_parse_value, render
    tpl = PRESETS.get(payload.get("preset")) or {
        "name": str(payload.get("name") or ""),
        "description": str(payload.get("description") or ""),
    }
    pv = build_parse_value(
        str(payload.get("filename") or "video.mkv"),
        2_500_000_000,
        channel="My Channel",
        meta={"queryType": "movie", "type": "movie"},
    )
    return {"name": render(tpl["name"], pv), "description": render(tpl["description"], pv)}


@app.get("/api/wrapped/{token}")
async def wrapped_api(token: str):
    return await get_wrapped_api(token)


@app.get("/api/admin/nfo/movie/{imdb_id}")
async def get_movie_nfo(imdb_id: str, _: bool = Depends(require_auth)):
    return await get_movie_nfo_api(imdb_id)


@app.get("/api/admin/nfo/tv/{imdb_id}")
async def get_tv_nfo(
    imdb_id: str,
    season: Optional[int] = None,
    episode: Optional[int] = None,
    _: bool = Depends(require_auth),
):
    return await get_tv_nfo_api(imdb_id, season=season, episode=episode)


#----- Telegram user session login (replaces manual USER_SESSION_STRING)
@app.get("/api/admin/settings/session")
async def session_status(_: bool = Depends(require_auth)):
    return await session_status_api()

@app.post("/api/admin/settings/session/send-code")
async def session_send_code(payload: dict, _: bool = Depends(require_auth)):
    return await session_send_code_api(payload)

@app.post("/api/admin/settings/session/verify-code")
async def session_verify_code(payload: dict, _: bool = Depends(require_auth)):
    return await session_verify_code_api(payload)

@app.post("/api/admin/settings/session/verify-password")
async def session_verify_password(payload: dict, _: bool = Depends(require_auth)):
    return await session_verify_password_api(payload)

@app.post("/api/admin/settings/session/disconnect")
async def session_disconnect(_: bool = Depends(require_auth)):
    return await session_disconnect_api()

@app.post("/api/admin/settings/session/reconnect")
async def session_reconnect(_: bool = Depends(require_auth)):
    return await session_reconnect_api()

@app.delete("/api/admin/settings/session")
async def session_remove(_: bool = Depends(require_auth)):
    return await session_remove_api()

@app.get("/api/admin/tools/channels")
async def admin_tools_channels(_: bool = Depends(require_auth)):
    return await get_tools_channels_api()

@app.post("/api/admin/tools/scan/start")
async def admin_tools_scan_start(payload: dict, _: bool = Depends(require_auth)):
    return await start_tools_scan_api(payload)

@app.post("/api/admin/tools/scan/cancel")
async def admin_tools_scan_cancel(_: bool = Depends(require_auth)):
    return await cancel_tools_scan_api()

@app.get("/api/admin/tools/scan/status")
async def admin_tools_scan_status(_: bool = Depends(require_auth)):
    return await get_tools_scan_status_api()

@app.post("/api/admin/tools/dbcheck/start")
async def admin_tools_dbcheck_start(_: bool = Depends(require_auth)):
    return await start_tools_dbcheck_api()

@app.post("/api/admin/tools/dbcheck/cancel")
async def admin_tools_dbcheck_cancel(_: bool = Depends(require_auth)):
    return await cancel_tools_dbcheck_api()

@app.get("/api/admin/tools/dbcheck/status")
async def admin_tools_dbcheck_status(_: bool = Depends(require_auth)):
    return await get_tools_dbcheck_status_api()

@app.post("/api/admin/tools/dead-links/purge")
async def admin_tools_dead_links_purge(payload: dict, _: bool = Depends(require_auth)):
    return await purge_tools_dead_links_api(payload)

@app.post("/api/admin/tools/duplicates/start")
async def tools_duplicates_start(_: bool = Depends(require_auth)):
    return await start_duplicate_check_api()

@app.post("/api/admin/tools/duplicates/cancel")
async def tools_duplicates_cancel(_: bool = Depends(require_auth)):
    return await cancel_duplicate_check_api()

@app.get("/api/admin/tools/duplicates/status")
async def tools_duplicates_status(_: bool = Depends(require_auth)):
    return await duplicate_check_status_api()

@app.post("/api/admin/tools/duplicates/purge")
async def tools_duplicates_purge(payload: dict | None = None, _: bool = Depends(require_auth)):
    return await purge_duplicates_api(payload)

@app.get("/api/admin/tools/bot-admin/scan")
async def tools_bot_admin_scan(_: bool = Depends(require_auth)):
    return await bot_admin_scan_api()

@app.post("/api/admin/tools/bot-admin/apply")
async def tools_bot_admin_apply(payload: dict, _: bool = Depends(require_auth)):
    return await bot_admin_apply_api(payload)

@app.get("/api/admin/tools/bot-admin/apply/status")
async def tools_bot_admin_apply_status(_: bool = Depends(require_auth)):
    return await bot_admin_apply_status_api()

@app.get("/api/admin/warp/status")
async def admin_warp_status(_: bool = Depends(require_auth)):
    return await get_warp_status_api()

@app.post("/api/admin/warp/apply")
async def admin_warp_apply(payload: dict, _: bool = Depends(require_auth)):
    return await apply_warp_api(payload)

@app.get("/api/admin/launch-readiness")
async def admin_launch_readiness_api(_: bool = Depends(require_auth)):
    return await get_launch_readiness_api()

@app.post("/api/admin/backup/run")
async def admin_backup_run(payload: dict | None = None, _: bool = Depends(require_auth)):
    return await run_backup_api(payload)

@app.get("/api/admin/backup/export")
async def admin_backup_export(_: bool = Depends(require_auth)):
    return await export_config_api()

@app.post("/api/admin/backup/import")
async def admin_backup_import(payload: dict, _: bool = Depends(require_auth)):
    return await import_config_api(payload)

@app.get("/api/admin/health")
async def admin_health(force: bool = False, _: bool = Depends(require_auth)):
    return await get_health_api(force)

@app.post("/api/admin/restart")
async def admin_restart(_: bool = Depends(require_auth)):
    return await restart_app_api()

@app.get("/api/admin/spill")
async def admin_spill_list(_: bool = Depends(require_auth)):
    from Backend.helper.spill_cache import get_spill_file_list

    return await get_spill_file_list()


@app.delete("/api/admin/spill/{chat_id}/{msg_id}")
async def admin_spill_delete(chat_id: int, msg_id: int, _: bool = Depends(require_auth)):
    from Backend.helper.spill_cache import evict_spill_file

    return await evict_spill_file(int(chat_id), int(msg_id))


@app.get("/api/admin/logs")
async def admin_logs(max_bytes: int = 200000, _: bool = Depends(require_auth)):
    return await get_admin_logs_api(max_bytes)

@app.get("/api/admin/identity-audit")
async def admin_identity_audit(limit: int = 200, _: bool = Depends(require_auth)):
    from Backend.helper.identity_repair import list_imdb_less_docs

    return await list_imdb_less_docs(limit=max(1, min(int(limit), 500)))

@app.get("/admin/insights", response_class=HTMLResponse)
async def admin_insights(request: Request, _: bool = Depends(require_auth)):
    return await insights_page(request, _)

@app.get("/api/admin/insights/overview")
async def admin_insights_overview(days: int = 30, _: bool = Depends(require_auth)):
    return await get_insights_overview_api(days)

@app.get("/api/admin/insights/title")
async def admin_insights_title(
    days: int = 90,
    imdb_id: str = None,
    tmdb_id: int = None,
    db_index: int = None,
    media_type: str = None,
    title: str = None,
    _: bool = Depends(require_auth),
):
    return await get_insights_title_api(days, imdb_id, tmdb_id, db_index, media_type, title)

@app.get("/api/admin/insights/viewer")
async def admin_insights_viewer(
    days: int = 90,
    viewer_key: str = None,
    token: str = None,
    _: bool = Depends(require_auth),
):
    return await get_insights_viewer_api(days, viewer_key, token)

@app.get("/api/admin/insights/export")
async def admin_insights_export(scope: str = "plays", days: int = 90, _: bool = Depends(require_auth)):
    return await get_insights_export_api(scope, days)

@app.get("/api/admin/access/tokens/{token}/activity")
async def admin_token_activity(token: str, days: int = 90, _: bool = Depends(require_auth)):
    return await get_token_activity_api(token, days)

@app.get("/api/media/{media_type}/{tmdb_id}/viewers")
async def media_viewers(
    media_type: str,
    tmdb_id: int,
    db_index: int = None,
    days: int = 90,
    _: bool = Depends(require_auth),
):
    return await get_media_viewers_api(media_type, tmdb_id, db_index, days)

@app.get("/api/admin/logs/download")
async def admin_logs_download(max_bytes: int = 500000, _: bool = Depends(require_auth)):
    return await download_admin_logs_api(max_bytes)

@app.get("/api/admin/requests")
async def admin_requests_list(_: bool = Depends(require_auth)):
    return await get_requests_api()

@app.patch("/api/admin/requests/{request_id}")
async def admin_request_update(request_id: str, payload: dict, _: bool = Depends(require_auth)):
    return await update_request_api(request_id, payload)

@app.delete("/api/admin/requests/{request_id}")
async def admin_request_delete(request_id: str, _: bool = Depends(require_auth)):
    return await delete_request_api(request_id)

@app.post("/api/admin/requests/{request_id}/fulfill")
async def admin_request_fulfill(request_id: str, payload: Optional[dict] = Body(default=None), _: bool = Depends(require_auth)):
    return await fulfill_request_api(request_id, payload)

@app.post("/api/admin/takedown")
async def admin_takedown(payload: dict, _: bool = Depends(require_auth)):
    return await admin_takedown_api(payload)

@app.get("/api/system/workloads")
async def get_workloads(_: bool = Depends(require_auth)):
    try:
        from Backend.pyrofork.bot import work_loads
        return {
            "loads": {
                f"bot{c + 1}": l
                for c, (_, l) in enumerate(
                    sorted(work_loads.items(), key=lambda x: x[1], reverse=True)
                )
            } if work_loads else {}
        }
    except Exception as e:
        return {"loads": {}}

@app.post("/api/tokens")
async def create_token(payload: dict, _: bool = Depends(require_auth)):
    return await create_token_api(payload)

@app.put("/api/tokens/{token}")
async def update_token(token: str, payload: dict, _: bool = Depends(require_auth)):
    return await update_token_limits_api(token, payload)

@app.delete("/api/tokens/{token}")
async def revoke_token(token: str, _: bool = Depends(require_auth)):
    return await revoke_token_api(token)

@app.get("/api/system/stats")
async def get_system_stats(_: bool = Depends(require_auth)):
    from Backend.fastapi.routes.api_routes import get_system_stats_api
    return await get_system_stats_api()

@app.get("/api/admin/system-stats")
async def admin_system_stats(_: bool = Depends(require_auth)):
    return await get_admin_stats_api()

@app.post("/api/admin/clear-cache")
async def clear_cache(_: bool = Depends(require_auth)):
    return await clear_cache_api()

@app.get("/api/admin/dead-links")
async def get_dead_links(_: bool = Depends(require_auth)):
    return await get_dead_links_api()

@app.get("/api/admin/stream-analytics")
async def get_stream_analytics(_: bool = Depends(require_auth)):
    return await get_stream_analytics_api()

@app.post("/api/admin/clear-analytics")
async def clear_analytics(_: bool = Depends(require_auth)):
    return await clear_stream_analytics_api()

@app.get("/admin/subscriptions", response_class=HTMLResponse)
async def admin_subscriptions(request: Request, _: bool = Depends(require_auth)):
    return await admin_subscriptions_page(request, _)

@app.get("/api/admin/subscriptions/plans")
async def get_subscription_plans(_: bool = Depends(require_auth)):
    return await get_subscription_plans_api()

@app.post("/api/admin/subscriptions/plans")
async def add_subscription_plan(payload: dict, _: bool = Depends(require_auth)):
    return await add_subscription_plan_api(payload)

@app.put("/api/admin/subscriptions/plans/{plan_id}")
async def update_subscription_plan(plan_id: str, payload: dict, _: bool = Depends(require_auth)):
    return await update_subscription_plan_api(plan_id, payload)

@app.delete("/api/admin/subscriptions/plans/{plan_id}")
async def delete_subscription_plan(plan_id: str, _: bool = Depends(require_auth)):
    return await delete_subscription_plan_api(plan_id)

@app.get("/api/admin/subscriptions/users")
async def get_subscribers(_: bool = Depends(require_auth)):
    return await get_all_subscribers_api()

@app.post("/api/admin/subscriptions/users/{user_id}/manage")
async def manage_subscriber(user_id: int, payload: dict, _: bool = Depends(require_auth)):
    return await manage_subscriber_api(user_id, payload)

# --- Access Management ---
@app.get("/admin/access", response_class=HTMLResponse)
async def admin_access(request: Request, _: bool = Depends(require_auth)):
    return await admin_access_page(request, _)

@app.get("/api/admin/access/tokens")
async def get_access_tokens(_: bool = Depends(require_auth)):
    return await get_all_tokens_api()

@app.delete("/api/admin/access/tokens/{token}")
async def delete_access_token(token: str, _: bool = Depends(require_auth)):
    from Backend.fastapi.routes.api_routes import revoke_token_api as _revoke_token_api
    return await _revoke_token_api(token)

@app.get("/api/admin/invites")
async def list_admin_invites(_: bool = Depends(require_auth)):
    return await get_admin_invites_api()

@app.post("/api/admin/invites")
async def create_admin_invite(payload: dict, _: bool = Depends(require_auth)):
    return await create_admin_invite_api(payload)

@app.delete("/api/admin/invites/{code}")
async def revoke_admin_invite(code: str, _: bool = Depends(require_auth)):
    return await revoke_admin_invite_api(code)

@app.post("/api/admin/access/users/{user_id}/assign-plan")
async def assign_access_plan(user_id: int, payload: dict, _: bool = Depends(require_auth)):
    days = int(payload.get("days", 0))
    return await assign_plan_api(user_id, days)

@app.patch("/api/admin/access/tokens/{token}/link-user")
async def link_token_to_user(token: str, payload: dict, _: bool = Depends(require_auth)):
    user_id = int(payload.get("user_id", 0))
    if not user_id:
        from fastapi import HTTPException
        raise HTTPException(status_code=400, detail="user_id is required.")
    return await link_token_user_api(token, user_id)

@app.patch("/api/admin/access/tokens/{token}/lifetime")
async def set_access_token_lifetime(token: str, payload: dict, _: bool = Depends(require_auth)):
    return await set_token_lifetime_api(token, payload)

@app.post("/api/admin/access/tokens/{token}/expiry")
async def set_access_token_expiry(token: str, payload: dict, _: bool = Depends(require_auth)):
    return await set_token_expiry_api(token, payload)

@app.get("/api/admin/subscriptions/preflight")
async def subscription_preflight(_: bool = Depends(require_auth)):
    return await subscription_preflight_api()

@app.post("/api/admin/access/grant-lifetime")
async def grant_unlinked_lifetime(_: bool = Depends(require_auth)):
    return await grant_lifetime_api()

@app.post("/api/admin/access/backfill-names")
async def backfill_access_names(_: bool = Depends(require_auth)):
    return await backfill_token_names_api()

@app.get("/api/custom-catalogs")
async def list_custom_catalogs(
    tmdb_id: int | None = None,
    db_index: int | None = None,
    media_type: str | None = None,
    _: bool = Depends(require_auth),
):
    return await list_custom_catalogs_api(tmdb_id, db_index, media_type)

@app.get("/api/custom-catalogs-order")
async def get_catalog_order_route(_: bool = Depends(require_auth)):
    return await get_catalog_order_api()

@app.put("/api/custom-catalogs-order")
async def update_catalog_order_route(payload: dict, _: bool = Depends(require_auth)):
    return await update_catalog_order_api(payload)

@app.post("/api/custom-catalogs")
async def create_custom_catalog(payload: dict, _: bool = Depends(require_auth)):
    return await create_custom_catalog_api(payload)

@app.get("/api/custom-catalogs/media-visibility")
async def get_media_visibility(
    tmdb_id: int,
    db_index: int,
    media_type: str,
    _: bool = Depends(require_auth),
):
    return await get_media_visibility_api(tmdb_id, db_index, media_type)

@app.post("/api/custom-catalogs/media-visibility")
async def set_media_visibility(payload: dict, _: bool = Depends(require_auth)):
    return await set_media_visibility_api(payload)

@app.put("/api/custom-catalogs/{catalog_id}")
async def update_custom_catalog(catalog_id: str, payload: dict, _: bool = Depends(require_auth)):
    return await update_custom_catalog_api(catalog_id, payload)

@app.delete("/api/custom-catalogs/{catalog_id}")
async def delete_custom_catalog(catalog_id: str, _: bool = Depends(require_auth)):
    return await delete_custom_catalog_api(catalog_id)

@app.get("/api/custom-catalogs/search-media")
async def search_catalog_media(
    query: str,
    media_type: str = "movie",
    page: int = 1,
    page_size: int = 12,
    _: bool = Depends(require_auth),
):
    return await search_catalog_media_api(query, media_type, page, page_size)

@app.post("/api/custom-catalogs/auto-sync")
async def auto_sync_custom_catalogs(
    full_rebuild: bool = False,
    _: bool = Depends(require_auth),
):
    return await auto_sync_custom_catalogs_api(full_rebuild)

@app.get("/api/custom-catalogs/auto-sync/status")
async def auto_catalog_sync_status(_: bool = Depends(require_auth)):
    return await auto_catalog_sync_status_api()

@app.get("/api/custom-catalogs/auto-sync/settings")
async def get_auto_catalog_settings_route(_: bool = Depends(require_auth)):
    return await get_auto_catalog_settings_api()

@app.put("/api/custom-catalogs/auto-sync/settings")
async def update_auto_catalog_settings_route(payload: dict, _: bool = Depends(require_auth)):
    return await update_auto_catalog_settings_api(payload)

@app.get("/api/custom-catalogs/{catalog_id}/items")
async def get_custom_catalog_items(
    catalog_id: str,
    media_type: str | None = None,
    page: int = 1,
    page_size: int = 24,
    _: bool = Depends(require_auth),
):
    return await get_custom_catalog_items_api(catalog_id, media_type, page, page_size)

@app.post("/api/custom-catalogs/{catalog_id}/items")
async def add_custom_catalog_item(catalog_id: str, payload: dict, _: bool = Depends(require_auth)):
    return await add_custom_catalog_item_api(catalog_id, payload)

@app.delete("/api/custom-catalogs/{catalog_id}/items")
async def remove_custom_catalog_item(
    catalog_id: str,
    tmdb_id: int,
    db_index: int,
    media_type: str,
    _: bool = Depends(require_auth),
):
    return await remove_custom_catalog_item_api(catalog_id, tmdb_id, db_index, media_type)

@app.get("/api/system/speedtest")
async def speed_test(
    quality_id: str = Query(...),
    tmdb_id: int = Query(...),
    db_index: int = Query(...),
    media_type: str = Query(...),
    _: bool = Depends(require_auth)
):
    return await speed_test_api(quality_id, tmdb_id, db_index, media_type)

@app.get("/api/system/speedtest/stream")
async def speed_test_stream(
    quality_id: str = Query(...),
    tmdb_id: int = Query(...),
    db_index: int = Query(...),
    media_type: str = Query(...),
    _: bool = Depends(require_auth)
):
    return await speed_test_stream_api(quality_id, tmdb_id, db_index, media_type)

@app.exception_handler(401)
async def auth_exception_handler(request: Request, exc):
    # API consumers (command palette, fetches, Stremio/Nuvio endpoints) need a
    # JSON 401, not a login redirect (upstream v5.3.3).
    path = request.url.path
    if any(path.startswith(p) for p in ("/api/", "/dl/", "/sub/", "/stremio/", "/thumb/", "/webdav")):
        return JSONResponse({"detail": "Authentication required"}, status_code=401)
    return RedirectResponse(url="/login", status_code=302)


@app.post("/api/media/tag")
async def tag_media(tmdb_id: int, db_index: int, media_type: str, _: bool = Depends(require_auth)):
    return await tag_media_api(tmdb_id, db_index, media_type)


@app.get("/api/admin/stats")
async def admin_db_stats(_: bool = Depends(require_auth)):
    return await get_db_stats_api()


@app.get("/api/admin/setup-status")
async def admin_setup_status(_: bool = Depends(require_auth)):
    return await setup_status_api()


#----- PWA (upstream v5.3.3): manifest + dynamically themed icon + passthrough SW
@app.get("/manifest.webmanifest")
async def pwa_manifest(request: Request):
    theme = get_theme(theme_key(request))
    return JSONResponse(
        {
            "name": "Telegram Stremio",
            "short_name": "TG Stremio",
            "start_url": "/",
            "display": "standalone",
            "background_color": theme["colors"]["background"],
            "theme_color": theme["colors"]["primary"],
            "icons": [
                {"src": "/pwa-icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any"},
                {"src": "/pwa-icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "maskable"},
            ],
        }
    )


@app.get("/pwa-icon.svg")
async def pwa_icon(request: Request):
    theme = get_theme(theme_key(request))
    primary = theme["colors"]["primary"]
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">'
        f'<rect width="512" height="512" rx="96" fill="{primary}"/>'
        f'<path d="M200 152l176 104-176 104z" fill="{theme["colors"]["on_primary"]}"/>'
        f'</svg>'
    )
    return Response(
        content=svg,
        media_type="image/svg+xml",
        headers={"Cache-Control": "public, max-age=86400"},
    )


@app.get("/sw.js")
async def service_worker():
    # Minimal passthrough worker (upstream ships the same): no offline cache,
    # just registers the scope so install prompts work.
    js = "self.addEventListener('fetch', () => {});\n"
    return Response(
        content=js,
        media_type="application/javascript",
        headers={"Service-Worker-Allowed": "/", "Cache-Control": "no-store"},
    )

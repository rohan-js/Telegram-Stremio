import asyncio
import math
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from pymongo import DESCENDING

from Backend.config import Telegram
from Backend.helper.db.media import _next_episode_quality_from_doc
from Backend.logger import LOGGER


class AnalyticsMixin:
    async def flag_dead_link(self, media_type: str, tmdb_id: int, db_index: int, quality_id: str) -> bool:
        """
        Flags a specific telegram quality entry as 'is_dead: True'.
        """
        db_key = f"storage_{db_index}"
        
        if media_type == "movie":
            # Direct update in the telegram array for movies
            result = await self.dbs[db_key]["movie"].update_one(
                {"tmdb_id": tmdb_id, "telegram.id": quality_id},
                {"$set": {"telegram.$.is_dead": True, "updated_on": datetime.utcnow()}}
            )
            return result.modified_count > 0
            
        elif media_type == "tv":
            # Nested update for TV (arrayFilters needed since we don't know the exact indices)
            # Find the TV show docs
            tv = await self.dbs[db_key]["tv"].find_one({"tmdb_id": tmdb_id})
            if not tv or "seasons" not in tv:
                return False
                
            found = False
            for s_idx, season in enumerate(tv["seasons"]):
                for e_idx, episode in enumerate(season.get("episodes", [])):
                    for q_idx, quality in enumerate(episode.get("telegram", [])):
                        if quality.get("id") == quality_id:
                            tv["seasons"][s_idx]["episodes"][e_idx]["telegram"][q_idx]["is_dead"] = True
                            found = True
                            break
                    if found: break
                if found: break
                
            if found:
                tv["updated_on"] = datetime.utcnow()
                result = await self.dbs[db_key]["tv"].replace_one({"tmdb_id": tmdb_id}, tv)
                return result.modified_count > 0
                
        return False

    async def get_all_dead_links(self) -> List[dict]:
        """
        Scans all active storage databases for both movies and TV shows, returning a
        flattened list of dead links with their metadata for the Admin UI.
        """
        dead_links = []
        
        for i in range(1, self.current_db_index + 1):
            db_key = f"storage_{i}"
            db = self.dbs[db_key]
            
            # --- Scan Movies ---
            # Match any movie where at least one telegram entry has is_dead=True
            movie_cursor = db["movie"].find({"telegram.is_dead": True})
            async for movie in movie_cursor:
                for quality in movie.get("telegram", []):
                    if quality.get("is_dead"):
                        dead_links.append({
                            "type": "movie",
                            "tmdb_id": movie.get("tmdb_id"),
                            "db_index": movie.get("db_index", i),
                            "title": movie.get("title"),
                            "year": movie.get("year"),
                            "poster": movie.get("poster"),
                            "quality_id": quality.get("id"),
                            "quality": quality.get("quality"),
                            "size": quality.get("size"),
                            "date_added": quality.get("date_added")
                        })
                        
            # --- Scan TV Shows ---
            # Match any TV where seasons.episodes.telegram.is_dead=True
            tv_cursor = db["tv"].find({"seasons.episodes.telegram.is_dead": True})
            async for tv in tv_cursor:
                title = tv.get("title")
                year = tv.get("year")
                poster = tv.get("poster")
                for season in tv.get("seasons", []):
                    s_num = season.get("season_number")
                    for ep in season.get("episodes", []):
                        e_num = ep.get("episode_number")
                        for quality in ep.get("telegram", []):
                            if quality.get("is_dead"):
                                dead_links.append({
                                    "type": "tv",
                                    "tmdb_id": tv.get("tmdb_id"),
                                    "db_index": tv.get("db_index", i),
                                    "title": f"{title} (S{s_num:02d}E{e_num:02d})",
                                    "year": year,
                                    "poster": poster,
                                    "season": s_num,
                                    "episode": e_num,
                                    "quality_id": quality.get("id"),
                                    "quality": quality.get("quality"),
                                    "size": quality.get("size"),
                                    "date_added": quality.get("date_added")
                                })
                                
        return dead_links

    # -------------------------------
    # Stream Analytics
    # -------------------------------

    async def log_stream_stats(self, stats: dict) -> None:
        """Persist a finished-stream record to the tracking DB for analytics."""
        try:
            meta = stats.get("meta", {}) or {}
            try:
                file_size = int(stats.get("file_size") or meta.get("file_size") or 0)
            except (TypeError, ValueError):
                file_size = 0
            try:
                watched_offset = int(stats.get("file_offset") or 0)
            except (TypeError, ValueError):
                watched_offset = 0
            # Range-served paths (disk/nginx) carry no chunk loop; fall back to
            # the request's end offset so completion still works for them.
            if watched_offset <= 0:
                try:
                    watched_offset = int(meta.get("request_end") or 0) + 1
                except (TypeError, ValueError):
                    watched_offset = 0
            completion = None
            if file_size > 0 and watched_offset > 0:
                completion = round(min(1.0, watched_offset / file_size), 4)
            record = {
                "stream_id":   stats.get("stream_id"),
                "msg_id":      stats.get("msg_id"),
                "chat_id":     stats.get("chat_id"),
                "dc_id":       stats.get("dc_id"),
                "title":       meta.get("title"),
                "filename":    meta.get("filename"),
                "source_type": meta.get("source_type", "telegram"),
                "user_name":   meta.get("user_name"),
                "token_user_id": meta.get("token_user_id"),
                "client_host": meta.get("client_host"),
                "client_ip":   meta.get("client_ip"),
                "app":         meta.get("app"),
                "device":      meta.get("device"),
                "user_agent":  meta.get("user_agent"),
                "media":       meta.get("media"),
                "playback_id": meta.get("playback_id"),
                "file_size":   file_size or None,
                "watched_offset": watched_offset or None,
                "completion":  completion,
                "request_path": meta.get("request_path"),
                "request_range": meta.get("request_range"),
                "client_index": stats.get("client_index"),
                "total_bytes": stats.get("total_bytes", 0),
                "ttfb_sec":    stats.get("ttfb_sec"),
                "duration_sec": round(stats.get("duration", 0.0), 2),
                "avg_mbps":    round(stats.get("avg_mbps", 0.0), 3),
                "peak_mbps":   round(stats.get("peak_mbps", 0.0), 3),
                "status":      stats.get("status", "finished"),
                "parallelism": stats.get("parallelism"),
                "chunk_size":  stats.get("chunk_size"),
                "cached":      stats.get("cached", False),
                "served_via":  stats.get("served_via", "telegram"),
                "chunk_timeouts": stats.get("chunk_timeouts", 0),
                "chunk_errors":   stats.get("chunk_errors", 0),
                "fallback_chunks": stats.get("fallback_chunks", 0),
                "zero_pad_chunks": stats.get("zero_pad_chunks", 0),
                "buffering_events": stats.get("buffering_events", 0),
                "buffering_rate": stats.get("buffering_rate", 0.0),
                "error_reason": stats.get("error_reason"),
                "adaptive_prefetch": meta.get("adaptive_prefetch"),
                "smart_routing": meta.get("smart_routing"),
                "route_attempts": stats.get("route_attempts", [])[-10:],
                "logged_at":   datetime.utcnow(),
                "token":       meta.get("token"),
            }
            # Per-view geo (city-level, admin-only, 90-day raw retention).
            # lookup_ip is cached 6h and returns Local for private IPs.
            client_ip = record.get("client_ip")
            if client_ip:
                try:
                    from Backend.helper.analytics import lookup_ip

                    geo = await lookup_ip(str(client_ip))
                    if geo and (geo.get("country") or geo.get("city") or geo.get("isp")):
                        record["geo"] = {
                            "country": geo.get("country"),
                            "country_code": geo.get("country_code"),
                            "city": geo.get("city"),
                            "isp": geo.get("isp"),
                            "proxy": bool(geo.get("proxy")),
                        }
                except Exception:
                    pass
            await self.dbs["tracking"]["stream_analytics"].insert_one(record)
            token = meta.get("token")
            if token:
                upd = {"last_active": datetime.utcnow(), "last_play_active": datetime.utcnow()}
                if record.get("title"):
                    upd["last_title"] = record["title"]
                if record.get("user_name"):
                    upd["name"] = record["user_name"]
                await self.dbs["tracking"]["user_activity"].update_one(
                    {"_id": token}, {"$set": upd, "$inc": {"streams": 1}}, upsert=True
                )
            if token and completion is not None and completion >= 0.80:
                try:
                    from Backend.fastapi.routes.stremio_routes import scrobble_to_trakt_if_linked

                    asyncio.create_task(
                        scrobble_to_trakt_if_linked(token, record.get("media") or {}, completion)
                    )
                except Exception:
                    pass
        except Exception as e:
            LOGGER.warning(f"Stream analytics log failed: {e}")

    async def get_stream_analytics(self, limit: int = 200) -> dict:
        """Return summary stats + recent stream records from the tracking DB."""
        try:
            col = self.dbs["tracking"]["stream_analytics"]

            # Aggregate totals
            pipeline = [
                {"$group": {
                    "_id": None,
                    "total_streams":     {"$sum": 1},
                    "cached_streams":    {"$sum": {"$cond": [{"$eq": ["$cached", True]}, 1, 0]}},
                    "error_streams":     {"$sum": {"$cond": [{"$eq": ["$status", "error"]}, 1, 0]}},
                    "cancelled_streams": {"$sum": {"$cond": [{"$eq": ["$status", "cancelled"]}, 1, 0]}},
                    "non_finished_streams": {"$sum": {"$cond": [{"$ne": ["$status", "finished"]}, 1, 0]}},
                    "total_bytes":       {"$sum": "$total_bytes"},
                    "avg_speed":         {"$avg": "$avg_mbps"},
                    "peak_speed":        {"$max": "$peak_mbps"},
                    "avg_duration":      {"$avg": "$duration_sec"},
                    "avg_ttfb_sec":      {"$avg": "$ttfb_sec"},
                    "avg_buffering_rate": {"$avg": "$buffering_rate"},
                    "buffering_streams": {"$sum": {"$cond": [{"$gt": ["$buffering_events", 0]}, 1, 0]}},
                }},
            ]
            agg = await (await col.aggregate(pipeline)).to_list(1)
            summary = agg[0] if agg else {}
            summary.pop("_id", None)

            # Per-client breakdown
            per_client_pipeline = [
                {"$group": {
                    "_id":          "$client_index",
                    "streams":      {"$sum": 1},
                    "cached_streams": {"$sum": {"$cond": [{"$eq": ["$cached", True]}, 1, 0]}},
                    "error_streams": {"$sum": {"$cond": [{"$eq": ["$status", "error"]}, 1, 0]}},
                    "cancelled_streams": {"$sum": {"$cond": [{"$eq": ["$status", "cancelled"]}, 1, 0]}},
                    "non_finished_streams": {"$sum": {"$cond": [{"$ne": ["$status", "finished"]}, 1, 0]}},
                    "avg_mbps":     {"$avg": "$avg_mbps"},
                    "peak_mbps":    {"$max": "$peak_mbps"},
                    "total_bytes":  {"$sum": "$total_bytes"},
                    "avg_ttfb_sec": {"$avg": "$ttfb_sec"},
                    "avg_buffering_rate": {"$avg": "$buffering_rate"},
                    "buffering_streams": {"$sum": {"$cond": [{"$gt": ["$buffering_events", 0]}, 1, 0]}},
                }},
                {"$sort": {"_id": 1}},
            ]
            per_client = await (await col.aggregate(per_client_pipeline)).to_list(None)
            for row in per_client:
                row["client_index"] = row.pop("_id")
                row["avg_mbps"]     = round(row.get("avg_mbps", 0), 3)
                row["peak_mbps"]    = round(row.get("peak_mbps", 0), 3)
                row["avg_ttfb_sec"]  = round(row.get("avg_ttfb_sec", 0) or 0, 3)
                row["avg_buffering_rate"] = round(row.get("avg_buffering_rate", 0) or 0, 4)

            # Recent records (newest first)
            recent_cursor = col.find(
                {},
                {"_id": 0, "stream_id": 1, "client_index": 1, "dc_id": 1,
                 "total_bytes": 1, "duration_sec": 1, "avg_mbps": 1,
                 "peak_mbps": 1, "status": 1, "logged_at": 1, "title": 1,
                  "filename": 1, "source_type": 1, "user_name": 1, "client_host": 1,
                  "user_agent": 1, "request_range": 1, "error_reason": 1,
                  "adaptive_prefetch": 1, "smart_routing": 1, "route_attempts": 1,
                  "cached": 1, "served_via": 1,
                 "ttfb_sec": 1, "chunk_timeouts": 1, "chunk_errors": 1,
                  "fallback_chunks": 1, "zero_pad_chunks": 1,
                  "buffering_events": 1, "buffering_rate": 1}
            ).sort("logged_at", DESCENDING).limit(limit)
            recent = await recent_cursor.to_list(None)
            for r in recent:
                if "logged_at" in r:
                    r["logged_at"] = r["logged_at"].isoformat()

            # Best-effort percentiles computed over the returned window.
            ttfb_vals = sorted([v for v in (r.get("ttfb_sec") for r in recent) if isinstance(v, (int, float))])
            if ttfb_vals:
                def pct(p: float) -> float:
                    if len(ttfb_vals) == 1:
                        return float(ttfb_vals[0])
                    k = (len(ttfb_vals) - 1) * p
                    f = int(math.floor(k))
                    c = int(math.ceil(k))
                    if f == c:
                        return float(ttfb_vals[int(k)])
                    return float(ttfb_vals[f] * (c - k) + ttfb_vals[c] * (k - f))

                summary["ttfb_p50_sec"] = round(pct(0.50), 3)
                summary["ttfb_p95_sec"] = round(pct(0.95), 3)
            else:
                summary["ttfb_p50_sec"] = None
                summary["ttfb_p95_sec"] = None

            if summary.get("total_streams"):
                summary["cache_hit_rate"] = round((summary.get("cached_streams", 0) / summary["total_streams"]) * 100, 2)
                summary["error_rate"] = round((summary.get("error_streams", 0) / summary["total_streams"]) * 100, 2)
                summary["cancel_rate"] = round((summary.get("cancelled_streams", 0) / summary["total_streams"]) * 100, 2)
                summary["non_finished_rate"] = round((summary.get("non_finished_streams", 0) / summary["total_streams"]) * 100, 2)
                summary["buffering_stream_rate"] = round((summary.get("buffering_streams", 0) / summary["total_streams"]) * 100, 2)
                summary["avg_buffering_rate"] = round(summary.get("avg_buffering_rate", 0) or 0, 4)
            else:
                summary["cache_hit_rate"] = 0
                summary["error_rate"] = 0
                summary["cancel_rate"] = 0
                summary["non_finished_rate"] = 0
                summary["buffering_stream_rate"] = 0
                summary["avg_buffering_rate"] = 0

            #----- Most-streamed titles
            top_titles = await (await col.aggregate([
                {"$match": {"title": {"$nin": [None, ""]}}},
                {"$group": {"_id": "$title", "streams": {"$sum": 1}, "total_bytes": {"$sum": "$total_bytes"}}},
                {"$sort": {"streams": -1}},
                {"$limit": 8},
            ])).to_list(None)
            for r in top_titles:
                r["title"] = r.pop("_id")

            #----- Heaviest viewers (by data transferred)
            top_users = await (await col.aggregate([
                {"$match": {"user_name": {"$nin": [None, ""]}}},
                {"$group": {"_id": "$user_name", "streams": {"$sum": 1}, "total_bytes": {"$sum": "$total_bytes"}}},
                {"$sort": {"total_bytes": -1}},
                {"$limit": 8},
            ])).to_list(None)
            for r in top_users:
                r["user"] = r.pop("_id")

            #----- Streams & data per day (last 14 days, chronological)
            per_day = await (await col.aggregate([
                {"$group": {
                    "_id": {"$dateToString": {"format": "%Y-%m-%d", "date": "$logged_at"}},
                    "streams": {"$sum": 1},
                    "total_bytes": {"$sum": "$total_bytes"},
                }},
                {"$sort": {"_id": -1}},
                {"$limit": 14},
            ])).to_list(None)
            for r in per_day:
                r["date"] = r.pop("_id")
            per_day.reverse()

            distinct_users = await col.distinct("user_name")
            summary["active_users"] = len([u for u in distinct_users if u and u != "Unknown"])

            return {
                "summary":    summary,
                "per_client": per_client,
                "top_titles": top_titles,
                "top_users":  top_users,
                "per_day":    per_day,
                "recent":     recent,
            }
        except Exception as e:
            LOGGER.error(f"get_stream_analytics error: {e}")
            return {"summary": {}, "per_client": [], "top_titles": [], "top_users": [], "per_day": [], "recent": []}

    async def fetch_insight_records(self, days: int = 30, limit: int = 8000, *, since=None, until=None) -> list:
        """Raw stream records for the Insights aggregations (newest first).

        Window defaults to the last ``days``; pass ``since``/``until``
        datetimes for an exact range (the daily digest uses yesterday only).
        """
        try:
            days = max(1, min(int(days or 30), 90))
        except (TypeError, ValueError):
            days = 30
        try:
            limit = max(200, min(int(limit or 8000), 20000))
        except (TypeError, ValueError):
            limit = 8000
        query: dict = {}
        if since is not None or until is not None:
            window: dict = {}
            if since is not None:
                window["$gte"] = since
            if until is not None:
                window["$lt"] = until
            query["logged_at"] = window
        else:
            query["logged_at"] = {"$gte": datetime.utcnow() - timedelta(days=days)}
        projection = {
            "title": 1, "filename": 1, "source_type": 1,
            "user_name": 1, "token": 1, "token_user_id": 1, "client_ip": 1,
            "device": 1, "app": 1, "media": 1, "playback_id": 1, "geo": 1,
            "completion": 1, "watched_offset": 1, "file_size": 1, "total_bytes": 1,
            "duration_sec": 1, "chat_id": 1, "msg_id": 1, "logged_at": 1,
            "status": 1, "cached": 1, "served_via": 1,
        }
        cursor = (
            self.dbs["tracking"]["stream_analytics"]
            .find(query, projection)
            .sort("logged_at", DESCENDING)
            .limit(limit)
        )
        return await cursor.to_list(None)

    async def get_token_user_map(self) -> dict:
        """token -> {user_id, name, full_name, username, is_owner, shared, test}.

        The Insights identity layer: user-mode when token_user_id resolves,
        shared-mode (IP-identified viewers) for the shared/ownerless tokens.
        """
        out: dict = {}
        try:
            tracking = self.dbs["tracking"]
            tokens = await tracking["api_tokens"].find(
                {}, {"token": 1, "name": 1, "user_id": 1}
            ).to_list(None)
            user_ids = [t.get("user_id") for t in tokens if t.get("user_id")]
            users: dict = {}
            if user_ids:
                cursor = tracking["users"].find(
                    {"_id": {"$in": user_ids}},
                    {"first_name": 1, "last_name": 1, "username": 1},
                )
                async for user in cursor:
                    users[user.get("_id")] = user
            default_token = str(getattr(Telegram, "DEFAULT_ADDON_TOKEN", "") or "")
            owner_id = int(getattr(Telegram, "OWNER_ID", 0) or 0)
            for token_doc in tokens:
                token_value = str(token_doc.get("token") or "")
                if not token_value:
                    continue
                user_id = token_doc.get("user_id")
                user = users.get(user_id) or {}
                full_name = " ".join(
                    part for part in (user.get("first_name"), user.get("last_name")) if part
                ).strip()
                name = str(token_doc.get("name") or "").strip() or full_name or "Unknown"
                out[token_value] = {
                    "user_id": int(user_id) if user_id else None,
                    "name": name,
                    "full_name": full_name or name,
                    "username": user.get("username"),
                    "is_owner": bool(user_id and owner_id and int(user_id) == owner_id),
                    "shared": (user_id is None) or (bool(default_token) and token_value == default_token),
                    "test": name.strip().lower() in ("autotest-temp",),
                }
        except Exception as e:
            LOGGER.warning(f"Insights token map failed: {e}")
        return out

    async def get_watch_requests_for_user(self, user_id: int, days: int = 90) -> dict:
        """Watch-button clicks by a Telegram user (requested-vs-watched join)."""
        try:
            user_id = int(user_id)
        except (TypeError, ValueError):
            return {"count": 0, "titles": [], "recent": []}
        since = datetime.utcnow() - timedelta(days=max(1, min(int(days or 90), 365)))
        try:
            cursor = (
                self.dbs["tracking"]["watch_link_requests"]
                .find(
                    {"requester_user_id": user_id, "clicked_at": {"$gte": since}},
                    {"media_title": 1, "media_type": 1, "imdb_id": 1, "clicked_at": 1, "last_platform": 1},
                )
                .sort("clicked_at", DESCENDING)
                .limit(500)
            )
            rows = await cursor.to_list(None)
        except Exception as e:
            LOGGER.warning(f"Insights watch-request join failed: {e}")
            return {"count": 0, "titles": [], "recent": []}
        titles = sorted({str(r.get("media_title") or "") for r in rows if r.get("media_title")})
        recent = [
            {
                "title": r.get("media_title"),
                "when": r["clicked_at"].strftime("%Y-%m-%d %H:%M") if isinstance(r.get("clicked_at"), datetime) else None,
                "platform": r.get("last_platform") or "stremio",
            }
            for r in rows[:50]
        ]
        return {"count": len(rows), "titles": titles, "recent": recent}

    async def get_wrapped_stats(self, token: str) -> Optional[dict]:
        """Family Wrapped numbers for one token: live current-month aggregates
        merged with persisted monthly rollups (raw rows expire after 30d)."""
        tracking = self.dbs.get("tracking")
        if tracking is None or not token:
            return None

        now = datetime.utcnow()
        year = now.year
        month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)

        #----- Live: current month from raw analytics
        live = await (await tracking["stream_analytics"].aggregate([
            {"$match": {"token": token, "logged_at": {"$gte": month_start}}},
            {"$group": {
                "_id": None,
                "plays": {"$sum": 1},
                "bytes": {"$sum": "$total_bytes"},
                "seconds": {"$sum": "$duration_sec"},
                "titles": {"$addToSet": "$title"},
            }},
        ])).to_list(None)
        live = live[0] if live else {}
        top_titles = await (await tracking["stream_analytics"].aggregate([
            {"$match": {"token": token, "logged_at": {"$gte": month_start}, "title": {"$exists": True, "$ne": None}}},
            {"$group": {"_id": "$title", "plays": {"$sum": 1}}},
            {"$sort": {"plays": -1}},
            {"$limit": 5},
        ])).to_list(None)

        #----- Persisted: closed months of this year from wrapped_monthly
        prefix = f"{year}-"
        rollups = await tracking["wrapped_monthly"].find(
            {"token": token, "month": {"$regex": f"^{prefix}"}}
        ).to_list(None)

        months_by_label = {r.get("month"): r for r in rollups if r.get("month")}
        months_by_label[now.strftime("%Y-%m")] = {  # live month overrides rollup
            "month": now.strftime("%Y-%m"),
            "plays": int(live.get("plays") or 0),
            "total_bytes": int(live.get("bytes") or 0),
            "seconds": float(live.get("seconds") or 0),
            "titles": list(live.get("titles") or []),
        }

        months = []
        total_plays = total_bytes = 0.0
        total_seconds = 0.0
        all_titles = set()
        for label in sorted(months_by_label):
            m = months_by_label[label]
            plays = int(m.get("plays") or 0)
            mbytes = int(m.get("total_bytes") or 0)
            seconds = float(m.get("seconds") or 0)
            months.append({"month": label, "plays": plays,
                           "hours": round(seconds / 3600, 1),
                           "gb": round(mbytes / 1024 ** 3, 2)})
            total_plays += plays
            total_bytes += mbytes
            total_seconds += seconds
            for t in (m.get("titles") or []):
                if t:
                    all_titles.add(t)

        activity = await tracking["user_activity"].find_one({"_id": token}) or {}

        return {
            "token": token,
            "name": activity.get("name") or "Viewer",
            "year": year,
            "total_plays": total_plays,
            "hours": round(total_seconds / 3600, 1),
            "gb": round(total_bytes / 1024 ** 3, 2),
            "distinct_titles": len(all_titles),
            "top_titles": [{"title": r["_id"], "plays": r["plays"]} for r in top_titles if r.get("_id")],
            "months": months,
            "favorite_app": activity.get("app") or "",
            "favorite_device": activity.get("device") or "",
            "lifetime_streams": int(activity.get("streams") or 0),
            "generated_at": now.isoformat(),
        }

    async def get_continue_watching(
        self, token: str, media_type: Optional[str] = None, limit: int = 30
    ) -> List[Dict[str, Any]]:
        """Return in-progress titles (and Up-Next TV episodes when >= 0.90) for a personal token."""
        tracking = self.dbs.get("tracking")
        if tracking is None or not token:
            return []
        limit = max(1, min(int(limit or 30), 100))
        db_media_type = None
        if media_type:
            mt = str(media_type).lower()
            db_media_type = "tv" if mt in {"tv", "series"} else "movie"

        match_stage: Dict[str, Any] = {
            "token": token,
            "media.tmdb_id": {"$ne": None},
            "completion": {"$ne": None},
        }
        if db_media_type:
            match_stage["media.media_type"] = db_media_type

        if db_media_type == "movie":
            completion_match: Dict[str, Any] = {"max_completion": {"$gte": 0.02, "$lt": 0.90}}
        elif db_media_type == "tv":
            completion_match = {"max_completion": {"$gte": 0.02}}
        else:
            completion_match = {
                "$or": [
                    {"max_completion": {"$gte": 0.02, "$lt": 0.90}},
                    {"_id.media_type": "tv", "max_completion": {"$gte": 0.02}},
                ]
            }

        pipeline = [
            {"$match": match_stage},
            {"$sort": {"logged_at": -1}},
            {
                "$group": {
                    "_id": {
                        "tmdb_id": "$media.tmdb_id",
                        "db_index": {"$ifNull": ["$media.db_index", 1]},
                        "media_type": {"$ifNull": ["$media.media_type", "movie"]},
                    },
                    "max_completion": {"$max": "$completion"},
                    "last_ts": {"$max": "$logged_at"},
                    "last_chat_id": {"$first": "$chat_id"},
                    "last_msg_id": {"$first": "$msg_id"},
                    "last_completion": {"$first": "$completion"},
                }
            },
            {"$match": completion_match},
            {"$sort": {"last_ts": -1}},
            {"$limit": limit},
        ]
        try:
            rows = await (await tracking["stream_analytics"].aggregate(pipeline)).to_list(limit)
        except Exception as e:
            LOGGER.warning(f"get_continue_watching failed: {e}")
            return []

        refs = []
        for row in rows:
            ident = row.get("_id") or {}
            if ident.get("tmdb_id") is None:
                continue
            refs.append({
                "tmdb_id": ident["tmdb_id"],
                "db_index": ident.get("db_index") or 1,
                "media_type": ident.get("media_type") or "movie",
            })
        if not refs:
            return []

        docs = await self.get_documents(refs)
        by_full: Dict[tuple, dict] = {}
        by_short: Dict[tuple, dict] = {}
        for doc in docs or []:
            tmdb_id = doc.get("tmdb_id")
            db_idx = doc.get("db_index") or 1
            if doc.get("media_type"):
                by_full[(tmdb_id, db_idx, doc["media_type"])] = doc
            by_short[(tmdb_id, db_idx)] = doc

        def _find_season_episode(tv_doc: dict, target_chat: int, target_msg: int) -> tuple:
            short_chat = int(str(target_chat).replace("-100", ""))
            for season in tv_doc.get("seasons", []) or []:
                s_num = season.get("season_number")
                for ep in season.get("episodes", []) or []:
                    for q in ep.get("telegram", []) or []:
                        if q.get("origin_chat_id") == target_chat and q.get("origin_msg_id") == target_msg:
                            return s_num, ep.get("episode_number")
                        parts = q.get("parts") or []
                        if parts:
                            p0 = parts[0] or {}
                            try:
                                if int(p0.get("chat_id", 0)) == short_chat and int(p0.get("msg_id", 0)) == target_msg:
                                    return s_num, ep.get("episode_number")
                            except (TypeError, ValueError):
                                pass
            return None, None

        results: List[Dict[str, Any]] = []
        for row in rows:
            ident = row.get("_id") or {}
            tmdb_id = ident.get("tmdb_id")
            if tmdb_id is None:
                continue
            db_idx = ident.get("db_index") or 1
            mt = ident.get("media_type") or "movie"
            doc = by_full.get((tmdb_id, db_idx, mt)) or by_short.get((tmdb_id, db_idx))
            if not doc:
                continue

            comp = row.get("last_completion")
            if comp is None:
                comp = row.get("max_completion")

            if mt != "tv":
                if comp is not None and float(comp) >= 0.90:
                    continue
                results.append(doc)
                continue

            if comp is not None and float(comp) >= 0.90:
                last_chat = row.get("last_chat_id")
                last_msg = row.get("last_msg_id")
                next_pair = None
                if last_chat is not None and last_msg is not None:
                    try:
                        raw_chat = str(last_chat)
                        full_chat = int(raw_chat if raw_chat.startswith("-100") else f"-100{raw_chat}")
                        msg_id = int(last_msg)
                        next_pair = _next_episode_quality_from_doc(doc, full_chat, msg_id)
                        if next_pair is None and hasattr(self, "find_next_episode_after"):
                            next_pair = await self.find_next_episode_after(full_chat, msg_id)
                    except (TypeError, ValueError):
                        next_pair = None
                if not next_pair:
                    continue
                next_s, next_e = _find_season_episode(doc, next_pair[0], next_pair[1])
                advanced = dict(doc)
                advanced["up_next"] = True
                advanced["next_season"] = next_s
                advanced["next_episode"] = next_e
                results.append(advanced)
            else:
                results.append(doc)
        return results

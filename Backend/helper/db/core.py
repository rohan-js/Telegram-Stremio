import re
import time
from asyncio import create_task
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import motor.motor_asyncio
from bson import ObjectId
from pymongo import ASCENDING, DESCENDING, ReturnDocument

from Backend.config import Telegram
from Backend.helper.bounded import BoundedDict
from Backend.helper.host_outbound import build_vps_outbound_sample
from Backend.helper.torrent_stats import scrape_torrent_trackers
from Backend.logger import LOGGER

#----- Catalog/list queries never need the heavy quality arrays — excluding
#----- them shrinks every row fetched per page (upstream 7f86405/1d2bd1a).
META_PROJECTION = {"telegram": 0, "seasons": 0}
_COUNT_TTL = 60
_count_cache = BoundedDict(500)


def convert_objectid_to_str(document: Dict[str, Any]) -> Dict[str, Any]:
    for key, value in document.items():
        if isinstance(value, ObjectId):
            document[key] = str(value)
        elif isinstance(value, list):
            document[key] = [convert_objectid_to_str(item) if isinstance(item, dict) else item for item in value]
        elif isinstance(value, dict):
            document[key] = convert_objectid_to_str(value)
    return document


class DatabaseCoreMixin:
    def __init__(self, db_name: str = "dbFyvio"):
        self.db_uris = Telegram.DATABASE
        self.db_name = db_name

        if len(self.db_uris) < 2:
            raise ValueError("At least 2 database URIs are required (1 for tracking + 1 for storage).")

        self.clients: Dict[str, motor.motor_asyncio.AsyncIOMotorClient] = {}
        self.dbs: Dict[str, motor.motor_asyncio.AsyncIOMotorDatabase] = {}

        self.current_db_index = 1
        self._torrent_stats_refreshing = set()

    async def connect(self):
        try:
            for index, uri in enumerate(self.db_uris):
                client = motor.motor_asyncio.AsyncIOMotorClient(uri)
                db_key = "tracking" if index == 0 else f"storage_{index}"
                self.clients[db_key] = client
                self.dbs[db_key] = client[self.db_name]
                db_type = "Tracking" if index == 0 else f"Storage {index}"

                masked_uri = re.sub(r"://(.*?):.*?@", r"://\1:*****@", uri)
                masked_uri = masked_uri.split('?')[0]
                
                LOGGER.info(f"{db_type} Database connected successfully: {masked_uri}")

            state = await self.dbs["tracking"]["state"].find_one({"_id": "db_index"})
            if not state:
                await self.dbs["tracking"]["state"].insert_one({"_id": "db_index", "current_index": 1})
                self.current_db_index = 1
            else:
                self.current_db_index = state["current_index"]

            LOGGER.info(f"Active storage DB: storage_{self.current_db_index}")

            await self.ensure_indexes()

        except Exception as e:
            LOGGER.error(f"Database connection error: {e}")

    async def ensure_indexes(self) -> None:
        """Create the indexes used by catalog hydration and visibility checks."""
        tracking = self.dbs.get("tracking")
        if tracking is not None:
            try:
                catalogs = tracking["custom_catalogs"]
                await catalogs.create_index([("updated_at", DESCENDING)])
                await catalogs.create_index([
                    ("items.tmdb_id", ASCENDING),
                    ("items.media_type", ASCENDING),
                    ("items.db_index", ASCENDING),
                ])
            except Exception as e:
                LOGGER.error(f"Failed creating tracking catalog indexes: {e}")

            # Subtitle lookups: ingest upsert keyed (chat_id, msg_id);
            # serving queries by (imdb_id, season, episode).
            try:
                subs = tracking["subtitles"]
                await subs.create_index([("chat_id", ASCENDING), ("msg_id", ASCENDING)], unique=True)
                await subs.create_index([("imdb_id", ASCENDING), ("season", ASCENDING), ("episode", ASCENDING)])
            except Exception as e:
                LOGGER.error(f"Failed creating subtitle indexes: {e}")

            # TTL: stream analytics must not grow forever on the Atlas free
            # tier — STREAM_LOG_RETENTION_DAYS was advisory-only until now.
            # Mongo cannot alter a TTL index in place: when the configured
            # window changes (30 → 90, 2026-10-18) drop and recreate.
            try:
                retention_days = max(1, int(getattr(Telegram, "STREAM_LOG_RETENTION_DAYS", 30) or 30))
                ttl_seconds = retention_days * 86400
                analytics = tracking["stream_analytics"]
                try:
                    await analytics.create_index(
                        [("logged_at", ASCENDING)],
                        expireAfterSeconds=ttl_seconds,
                        name="logged_at_retention_ttl",
                    )
                except Exception as exc:
                    message = str(exc)
                    if "IndexOptionsConflict" in message or "already exists with different options" in message:
                        LOGGER.info(
                            "stream_analytics TTL window changed — recreating index at %s days",
                            retention_days,
                        )
                        await analytics.drop_index("logged_at_retention_ttl")
                        await analytics.create_index(
                            [("logged_at", ASCENDING)],
                            expireAfterSeconds=ttl_seconds,
                            name="logged_at_retention_ttl",
                        )
                    else:
                        raise
            except Exception as e:
                LOGGER.error(f"Failed creating stream_analytics TTL index: {e}")

            # Insights lookups: per-viewer, per-origin-file, per-playback and
            # per-title queries over the TTL'd collection (idempotent).
            try:
                analytics = tracking["stream_analytics"]
                await analytics.create_index(
                    [("token", ASCENDING), ("logged_at", DESCENDING)],
                    name="insights_token_logged_at",
                )
                await analytics.create_index(
                    [("chat_id", ASCENDING), ("msg_id", ASCENDING), ("logged_at", DESCENDING)],
                    name="insights_origin_logged_at",
                )
                await analytics.create_index(
                    [("playback_id", ASCENDING)],
                    name="insights_playback_id",
                    sparse=True,
                )
                await analytics.create_index(
                    [("media.imdb_id", ASCENDING), ("logged_at", DESCENDING)],
                    name="insights_media_imdb_logged_at",
                    sparse=True,
                )
            except Exception as e:
                LOGGER.error(f"Failed creating insights indexes: {e}")

            # Auth + activity lookups ran collection scans before
            # (upstream 7f86405): tokens are checked on every /dl request.
            try:
                await tracking["api_tokens"].create_index([("token", ASCENDING)])
                await tracking["api_tokens"].create_index([("user_id", ASCENDING)])
                await tracking["user_activity"].create_index([("last_active", DESCENDING)])
            except Exception as e:
                LOGGER.error(f"Failed creating api_tokens/user_activity indexes: {e}")

        for db_key in tuple(self.dbs):
            if db_key.startswith("storage_"):
                await self._ensure_storage_indexes(db_key)

    async def _ensure_storage_indexes(self, db_key: str) -> None:
        storage = self.dbs.get(db_key)
        if storage is None:
            return

        for collection_name in ("movie", "tv"):
            # tv episodes carry their telegram subdoc under seasons.episodes.
            prefix = "telegram" if collection_name == "movie" else "seasons.episodes.telegram"
            try:
                collection = storage[collection_name]
                await collection.create_index([("tmdb_id", ASCENDING)])
                await collection.create_index([("imdb_id", ASCENDING)])
                await collection.create_index([
                    ("visibility", ASCENDING),
                    ("exclusive_catalog_id", ASCENDING),
                    ("exclusive_searchable", ASCENDING),
                ])
                # Large-library page/catalog/sort paths (upstream 7f86405 + 1d2bd1a).
                await collection.create_index([("updated_on", DESCENDING)])
                await collection.create_index([("rating", DESCENDING)])
                await collection.create_index([(f"{prefix}.id", ASCENDING)])
                await collection.create_index([(f"{prefix}.parts.msg_id", ASCENDING)])
                for field in ("title", "title_english", "original_title", f"{prefix}.name"):
                    await collection.create_index([(field, ASCENDING)])
            except Exception as e:
                LOGGER.error(f"Failed creating indexes on {db_key}/{collection_name}: {e}")

    async def disconnect(self):
        for client in self.clients.values():
            client.close()
        LOGGER.info("All database connections closed.")

    @staticmethod
    def _backfill_missing_media_metadata(existing: dict, incoming: dict) -> None:
        """Heal partial records without overwriting established/manual metadata."""
        fields = (
            "imdb_id",
            "tmdb_id",
            "release_year",
            "rating",
            "description",
            "poster",
            "trailer_youtube_id",
            "backdrop",
            "logo",
            "genres",
            "cast",
            "runtime",
            "original_language",
            "origin_country",
            "production_countries",
            "watch_providers",
        )
        for field in fields:
            if not existing.get(field) and incoming.get(field):
                existing[field] = incoming[field]

    async def update_current_db_index(self):
        await self.dbs["tracking"]["state"].update_one(
            {"_id": "db_index"},
            {"$set": {"current_index": self.current_db_index}},
            upsert=True
        )

    async def get_settings(self) -> dict:
        try:
            doc = await self.dbs["tracking"]["settings"].find_one({"_id": "app_settings"})
            return doc or {}
        except Exception as e:
            LOGGER.error(f"Database.get_settings error: {e}")
            return {}

    async def save_settings(self, settings: dict) -> bool:
        try:
            clean = {k: v for k, v in (settings or {}).items() if k != "_id"}
            clean["updated_at"] = datetime.utcnow()
            await self.dbs["tracking"]["settings"].update_one(
                {"_id": "app_settings"},
                {"$set": clean},
                upsert=True,
            )
            return True
        except Exception as e:
            LOGGER.error(f"Database.save_settings error: {e}")
            return False

    async def record_vps_outbound_sample(
        self,
        interface: str,
        current_tx_bytes: int,
        monthly_limit_bytes: int,
        force: bool = False,
    ) -> dict:
        now = datetime.now(timezone.utc)
        current_tx_bytes = max(0, int(current_tx_bytes or 0))
        monthly_limit_bytes = max(1, int(monthly_limit_bytes or 1))

        collection = self.dbs["tracking"]["state"]
        existing = await collection.find_one({"_id": "vps_outbound_tx"})
        update = build_vps_outbound_sample(
            existing,
            interface=interface,
            current_tx_bytes=current_tx_bytes,
            monthly_limit_bytes=monthly_limit_bytes,
            now=now,
        )
        await collection.update_one({"_id": "vps_outbound_tx"}, {"$set": update}, upsert=True)
        return {
            "enabled": True,
            "status": "ok",
            "source": "host interface tx",
            **update,
        }

    # -------------------------------
    # Torrent tracker stats cache
    # -------------------------------
    async def get_torrent_stats(self, info_hash: str) -> Optional[dict]:
        if not info_hash:
            return None
        try:
            return await self.dbs["tracking"]["torrent_stats"].find_one({"_id": str(info_hash).lower()})
        except Exception as e:
            LOGGER.debug(f"Torrent stats lookup failed for {info_hash}: {e}")
            return None

    def _torrent_stats_is_fresh(self, stats: Optional[dict]) -> bool:
        if not stats:
            return False
        expires_at = stats.get("expires_at")
        if not expires_at:
            return False
        if expires_at.tzinfo is not None:
            expires_at = expires_at.replace(tzinfo=None)
        return expires_at > datetime.utcnow()

    def queue_torrent_stats_refresh(
        self,
        info_hash: str,
        sources: list,
        torrent_private: bool = False,
        force: bool = False,
    ) -> None:
        if not getattr(Telegram, "TORRENT_STATS_ENABLED", True):
            return
        if torrent_private:
            return
        if not info_hash or not sources:
            return

        info_hash = str(info_hash).lower()
        if info_hash in self._torrent_stats_refreshing:
            return

        async def _refresh_if_needed():
            if not force:
                cached = await self.get_torrent_stats(info_hash)
                if self._torrent_stats_is_fresh(cached):
                    return
            await self.refresh_torrent_stats(info_hash, sources)

        create_task(_refresh_if_needed())

    async def refresh_torrent_stats(self, info_hash: str, sources: list) -> Optional[dict]:
        if not getattr(Telegram, "TORRENT_STATS_ENABLED", True):
            return None
        if not info_hash or not sources:
            return None

        info_hash = str(info_hash).lower()
        if info_hash in self._torrent_stats_refreshing:
            return await self.get_torrent_stats(info_hash)

        self._torrent_stats_refreshing.add(info_hash)
        now = datetime.utcnow()
        try:
            stats = await scrape_torrent_trackers(
                info_hash=info_hash,
                sources=sources,
                max_trackers=max(0, int(getattr(Telegram, "TORRENT_STATS_MAX_TRACKERS", 5) or 5)),
                timeout=max(0.5, float(getattr(Telegram, "TORRENT_STATS_TIMEOUT_SEC", 2.5) or 2.5)),
                concurrency=max(1, int(getattr(Telegram, "TORRENT_STATS_CONCURRENCY", 3) or 3)),
            )
            ok = stats.get("status") == "ok"
            ttl = (
                int(getattr(Telegram, "TORRENT_STATS_TTL_SEC", 21600) or 21600)
                if ok else
                int(getattr(Telegram, "TORRENT_STATS_FAILURE_TTL_SEC", 3600) or 3600)
            )
            doc = {
                "_id": info_hash,
                "info_hash": info_hash,
                "seeders": stats.get("seeders"),
                "peers": stats.get("peers"),
                "completed": stats.get("completed"),
                "checked_at": now,
                "expires_at": now + timedelta(seconds=max(60, ttl)),
                "trackers_checked": int(stats.get("trackers_checked") or 0),
                "trackers_responded": int(stats.get("trackers_responded") or 0),
                "status": stats.get("status") or "unavailable",
                "errors": stats.get("errors") or [],
            }
            await self.dbs["tracking"]["torrent_stats"].update_one(
                {"_id": info_hash},
                {"$set": doc},
                upsert=True,
            )
            return doc
        except Exception as e:
            LOGGER.warning(f"Torrent stats refresh failed for {info_hash}: {e}")
            doc = {
                "_id": info_hash,
                "info_hash": info_hash,
                "seeders": None,
                "peers": None,
                "completed": None,
                "checked_at": now,
                "expires_at": now + timedelta(seconds=max(60, int(getattr(Telegram, "TORRENT_STATS_FAILURE_TTL_SEC", 3600) or 3600))),
                "trackers_checked": 0,
                "trackers_responded": 0,
                "status": "error",
                "errors": [str(e)[:160]],
            }
            try:
                await self.dbs["tracking"]["torrent_stats"].update_one(
                    {"_id": info_hash},
                    {"$set": doc},
                    upsert=True,
                )
            except Exception:
                pass
            return doc
        finally:
            self._torrent_stats_refreshing.discard(info_hash)

    # -------------------------------
    # Torrent download-to-VPS tracking
    # -------------------------------
    async def get_torrent_download(self, info_hash: str) -> Optional[dict]:
        if not info_hash:
            return None
        try:
            return await self.dbs["tracking"]["torrent_downloads"].find_one({"_id": str(info_hash).lower()})
        except Exception as e:
            LOGGER.debug(f"Torrent download lookup failed for {info_hash}: {e}")
            return None

    async def update_torrent_download_job(self, info_hash: str, update_data: dict) -> None:
        if not info_hash:
            return
        update_data = dict(update_data or {})
        update_data.pop("_id", None)
        await self.dbs["tracking"]["torrent_downloads"].update_one(
            {"_id": str(info_hash).lower()},
            {"$set": update_data},
            upsert=True,
        )

    async def get_next_torrent_download_job(self) -> Optional[dict]:
        try:
            now = datetime.utcnow()
            return await self.dbs["tracking"]["torrent_downloads"].find_one_and_update(
                {"status": {"$in": ["queued", "downloading"]}},
                {"$set": {"status": "downloading", "started_at": now, "updated_at": now}},
                sort=[("created_at", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            )
        except Exception as e:
            LOGGER.warning(f"Could not claim torrent download job: {e}")
            return None

    async def upsert_torrent_download_job(self, source: dict) -> dict:
        info_hash = str(source.get("info_hash") or "").lower()
        if not info_hash:
            raise ValueError("Missing torrent info_hash")

        now = datetime.utcnow()
        existing = await self.get_torrent_download(info_hash)

        status_message_fields = {
            "requester_user_id": source.get("requester_user_id"),
            "status_message_chat_id": source.get("status_message_chat_id"),
            "status_message_id": source.get("status_message_id"),
            "stremio_link": source.get("stremio_link"),
        }

        if existing and existing.get("status") in {"queued", "downloading"}:
            await self.dbs["tracking"]["torrent_downloads"].update_one(
                {"_id": info_hash},
                {"$set": {**status_message_fields, "updated_at": now}},
            )
            existing.update(status_message_fields)
            existing["updated_at"] = now
            return existing

        if existing and existing.get("status") == "completed":
            await self.dbs["tracking"]["torrent_downloads"].update_one(
                {"_id": info_hash},
                {"$set": {**status_message_fields, "updated_at": now}},
            )
            existing.update(status_message_fields)
            existing["updated_at"] = now
            return existing

        doc = {
            "_id": info_hash,
            "info_hash": info_hash,
            "status": "queued",
            "qbit_hash": None,
            "name": source.get("name") or source.get("filename") or info_hash,
            "title": source.get("title"),
            "size": int(source.get("video_size") or 0),
            "progress": 0.0,
            "downloaded": 0,
            "dlspeed": 0,
            "eta": 0,
            "save_path": None,
            "content_path": None,
            "files": [],
            "sources": source.get("sources") or [],
            "file_idx": source.get("file_idx"),
            "filename": source.get("filename"),
            "torrent_private": bool(source.get("torrent_private", False)),
            "torrent_source_uri": source.get("torrent_source_uri"),
            "torrent_file_chat_id": source.get("torrent_file_chat_id"),
            "torrent_file_msg_id": source.get("torrent_file_msg_id"),
            "origin_chat_id": source.get("origin_chat_id"),
            "origin_msg_id": source.get("origin_msg_id"),
            "media_type": source.get("media_type"),
            "imdb_id": source.get("imdb_id"),
            "season_number": source.get("season_number"),
            "episode_number": source.get("episode_number"),
            "created_at": existing.get("created_at") if existing else now,
            "updated_at": now,
            "started_at": None,
            "last_progress_at": None,
            "last_status_edit_at": None,
            "completed_at": None,
            "failed_at": None,
            "failed_reason": None,
            **status_message_fields,
        }
        await self.dbs["tracking"]["torrent_downloads"].replace_one({"_id": info_hash}, doc, upsert=True)
        return doc

    def _stremio_open_link(self, media_type: str, imdb_id: str, season_number=None, episode_number=None) -> str:
        base_url = Telegram.BASE_URL.rstrip("/")
        token = Telegram.DEFAULT_ADDON_TOKEN
        if not imdb_id:
            return f"{base_url}/stremio/{token}/configure" if token else f"{base_url}/stremio"
        if media_type == "tv":
            return f"{base_url}/stremio/open/series/{imdb_id}?season={int(season_number or 1)}&episode={int(episode_number or 1)}"
        return f"{base_url}/stremio/open/movie/{imdb_id}"

    async def find_torrent_download_source(self, info_hash: str) -> Optional[dict]:
        info_hash = str(info_hash or "").lower()
        if not info_hash:
            return None

        for i in range(1, self.current_db_index + 1):
            db = self.dbs[f"storage_{i}"]

            movie = await db["movie"].find_one({"telegram.info_hash": info_hash})
            if movie:
                for quality in movie.get("telegram", []):
                    if str(quality.get("info_hash") or "").lower() == info_hash:
                        source = dict(quality)
                        source.update(
                            {
                                "media_type": "movie",
                                "imdb_id": movie.get("imdb_id"),
                                "title": movie.get("title"),
                                "stremio_link": self._stremio_open_link("movie", movie.get("imdb_id")),
                            }
                        )
                        return source

            tv = await db["tv"].find_one({"seasons.episodes.telegram.info_hash": info_hash})
            if tv:
                for season in tv.get("seasons", []):
                    for episode in season.get("episodes", []):
                        for quality in episode.get("telegram", []):
                            if str(quality.get("info_hash") or "").lower() == info_hash:
                                source = dict(quality)
                                season_number = season.get("season_number")
                                episode_number = episode.get("episode_number")
                                source.update(
                                    {
                                        "media_type": "tv",
                                        "imdb_id": tv.get("imdb_id"),
                                        "title": tv.get("title"),
                                        "season_number": season_number,
                                        "episode_number": episode_number,
                                        "stremio_link": self._stremio_open_link(
                                            "tv",
                                            tv.get("imdb_id"),
                                            season_number=season_number,
                                            episode_number=episode_number,
                                        ),
                                    }
                                )
                                return source

        return None


    def _get_sort_dict(self, sort_params: List[Tuple[str, str]]) -> Dict[str, int]:
        if sort_params:
            sort_field, sort_direction = sort_params[0]
            return {sort_field: DESCENDING if sort_direction.lower() == "desc" else ASCENDING}
        return {"updated_on": DESCENDING}

    async def _count(self, db_key: str, collection_name: str, filter_dict: dict) -> int:
        """Count helper (upstream 7f86405): unfiltered counts use the collection
        estimate; filtered counts are cached briefly so paging the same shelf
        doesn't recount every keystroke."""
        if not filter_dict:
            return await self.dbs[db_key][collection_name].estimated_document_count()
        cache_key = (db_key, collection_name, repr(filter_dict))
        cached = _count_cache.get(cache_key)
        now = time.time()
        if cached and now - cached[0] < _COUNT_TTL:
            return cached[1]
        count = await self.dbs[db_key][collection_name].count_documents(filter_dict)
        _count_cache[cache_key] = (now, count)
        return count

    async def _move_document(
        self, collection_name: str, document: dict, old_db_index: int
    ) -> bool:
        current_db_key = f"storage_{self.current_db_index}"
        old_db_key = f"storage_{old_db_index}"
        document["db_index"] = self.current_db_index
        try:
            await self.dbs[current_db_key][collection_name].insert_one(document)
            await self.dbs[old_db_key][collection_name].delete_one({"_id": document["_id"]})
            LOGGER.info(f"✅ Moved document {document.get('tmdb_id')} from {old_db_key} to {current_db_key}")
            return True
        except Exception as e:
            LOGGER.error(f"Error moving document to {current_db_key}: {e}")
            return False

    async def _handle_storage_error(self, func, *args, total_storage_dbs: int) -> Optional[Any]:
        next_db_index = (self.current_db_index % total_storage_dbs) + 1
        if next_db_index == 1:
            LOGGER.warning("⚠️ All storage databases are full! Add more.")
            return None
        self.current_db_index = next_db_index
        await self.update_current_db_index()
        LOGGER.info(f"Switched to storage_{self.current_db_index}")
        return await func(*args)

    async def get_database_stats(self):
        stats = []
        for key in self.dbs.keys():
            if key.startswith("storage_"):
                db = self.dbs[key]
                movie_count = await db["movie"].estimated_document_count()
                tv_count = await db["tv"].estimated_document_count()
                db_stats = await db.command("dbstats")
                stats.append({
                    "db_name": key,
                    "movie_count": movie_count,
                    "tv_count": tv_count,
                    "storageSize": db_stats.get("storageSize", 0),
                    "dataSize": db_stats.get("dataSize", 0)
                })
        return stats

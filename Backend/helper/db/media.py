import re
from asyncio import create_task, gather
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from bson import ObjectId
from pydantic import ValidationError

from Backend.config import Telegram
from Backend.helper.db.core import convert_objectid_to_str
from Backend.helper.encrypt import decode_string, encode_string
from Backend.helper.manual_session import is_personal_media
from Backend.helper.modal import Episode, MovieSchema, QualityDetail, QualityPart, Season, TVShowSchema
from Backend.helper.settings_manager import SettingsManager
from Backend.helper.task_manager import delete_message
from Backend.logger import LOGGER


class MediaCrudMixin:
    async def _paginate_collection(
        self,
        collection_name: str,
        sort_dict: Dict[str, int],
        page: int,
        page_size: int,
        filter_dict: Optional[dict] = None,
        projection: Optional[dict] = None,
    ):
        filter_dict = filter_dict or {}
        skip = (page - 1) * page_size
        results = []
        dbs_checked = []
        total_count = 0

        # Per-DB counts run in parallel; filtered counts hit the _count cache.
        async def _db_count(i: int):
            return i, await self._count(f"storage_{i}", collection_name, filter_dict)

        db_counts = list(await gather(*(_db_count(i) for i in range(1, self.current_db_index + 1))))
        total_count = sum(count for _, count in db_counts)

        start_db_index = None
        for db_index, count in reversed(db_counts):
            if skip < count:
                start_db_index = db_index
                break
            skip -= count

        if not start_db_index:
            return [], [], total_count

        for db_index, count in reversed(db_counts):
            if db_index < start_db_index:
                continue

            db_key = f"storage_{db_index}"
            db = self.dbs[db_key]
            dbs_checked.append(db_index)

            cursor = (
                db[collection_name]
                .find(filter_dict, projection)
                .sort(sort_dict)
                .skip(skip if db_index == start_db_index else 0)
                .limit(page_size - len(results))
            )

            docs = await cursor.to_list(None)
            results.extend(docs)

            if len(results) >= page_size:
                break

        return results, dbs_checked, total_count

    async def insert_media(
        self, metadata_info: dict,
        channel: int, msg_id: int, size: str, name: str, raw_size: int = 0,
        status: Optional[dict] = None,
    ) -> Optional[ObjectId]:
        quality_detail = await self._quality_from_metadata(metadata_info, channel, msg_id, size, name, raw_size)
        
        if metadata_info['media_type'] == "movie":
            media = MovieSchema(
                tmdb_id=metadata_info['tmdb_id'],
                imdb_id=metadata_info['imdb_id'],
                db_index=self.current_db_index,
                title=metadata_info['title'],
                genres=metadata_info['genres'],
                description=metadata_info['description'],
                rating=metadata_info['rate'],
                release_year=metadata_info['year'],
                poster=metadata_info['poster'],
                backdrop=metadata_info['backdrop'],
                logo=metadata_info['logo'],
                trailer_youtube_id=metadata_info.get('trailer_youtube_id') or None,
                cast=metadata_info['cast'],
                runtime=metadata_info['runtime'],
                media_type=metadata_info['media_type'],
                telegram=[quality_detail],
                is_anime=bool(metadata_info.get("is_anime", False)),
            )
            return await self.update_movie(media, status=status)
        else:
            if metadata_info.get("season_pack") and metadata_info.get("season_pack_episodes"):
                episodes = [
                    Episode(
                        episode_number=int(ep.get("episode_number")),
                        title=ep.get("episode_title") or f"Episode {ep.get('episode_number')}",
                        episode_backdrop=ep.get("episode_backdrop"),
                        overview=ep.get("episode_overview"),
                        released=ep.get("episode_released"),
                        telegram=[quality_detail]
                    )
                    for ep in metadata_info["season_pack_episodes"]
                    if ep.get("episode_number") is not None
                ]
            else:
                episodes = [Episode(
                    episode_number=metadata_info['episode_number'],
                    title=metadata_info['episode_title'],
                    episode_backdrop=metadata_info['episode_backdrop'],
                    overview=metadata_info['episode_overview'],
                    released=metadata_info['episode_released'],
                    telegram=[quality_detail]
                )]

            tv_show = TVShowSchema(
                tmdb_id=metadata_info['tmdb_id'],
                imdb_id=metadata_info['imdb_id'],
                db_index=self.current_db_index,
                title=metadata_info['title'],
                genres=metadata_info['genres'],
                description=metadata_info['description'],
                rating=metadata_info['rate'],
                release_year=metadata_info['year'],
                poster=metadata_info['poster'],
                backdrop=metadata_info['backdrop'],
                logo=metadata_info['logo'],
                trailer_youtube_id=metadata_info.get('trailer_youtube_id') or None,
                cast=metadata_info['cast'],
                runtime=metadata_info['runtime'],
                media_type=metadata_info['media_type'],
                is_anime=bool(metadata_info.get("is_anime", False)),
                seasons=[Season(
                    season_number=metadata_info['season_number'],
                    episodes=episodes
                )]
            )
            return await self.update_tv_show(tv_show, status=status)

    async def _build_part_id_and_size(self, parts: List[dict], archive: Optional[str] = None) -> Tuple[str, str]:
        sorted_parts = sorted(parts or [], key=lambda p: int(p.get("part_number") or 0))
        payload = {
            "parts": [
                {
                    "chat_id": int(str(p["chat_id"]).replace("-100", "")),
                    "msg_id": int(p["msg_id"]),
                }
                for p in sorted_parts
            ]
        }
        if archive == "zip":
            payload["zip"] = True
        encoded = await encode_string(payload)
        total_bytes = sum(int(p.get("size_bytes") or 0) for p in sorted_parts)
        from Backend.helper.pyro import get_readable_file_size
        return encoded, get_readable_file_size(total_bytes)

    async def _quality_from_metadata(
        self,
        metadata_info: dict,
        channel: int,
        msg_id: int,
        size: str,
        name: str,
        raw_size: int = 0,
    ) -> QualityDetail:
        group_key = metadata_info.get("group_key")
        parts = None
        encoded_id = metadata_info["encoded_string"]
        effective_size = size
        if group_key and metadata_info.get("source_type", "telegram") == "telegram":
            part = {
                "part_number": int(metadata_info.get("part_number") or 1),
                "chat_id": int(channel),
                "msg_id": int(msg_id),
                "size_bytes": int(raw_size or metadata_info.get("video_size") or 0),
            }
            archive = "zip" if str(group_key).endswith(".zip") else None
            encoded_id, effective_size = await self._build_part_id_and_size([part], archive)
            parts = [QualityPart(**part)]

        return QualityDetail(
            quality=metadata_info["quality"],
            id=encoded_id,
            name=name,
            size=effective_size,
            group_key=group_key,
            parts=parts,
            source_type=metadata_info.get("source_type", "telegram"),
            info_hash=metadata_info.get("info_hash"),
            file_idx=metadata_info.get("file_idx"),
            youtube_id=metadata_info.get("youtube_id"),
            sources=metadata_info.get("sources"),
            filename=metadata_info.get("filename") or name,
            video_size=metadata_info.get("video_size"),
            video_hash=metadata_info.get("video_hash"),
            origin_chat_id=metadata_info.get("origin_chat_id") or (int(f"-100{channel}") if metadata_info.get("source_type", "telegram") == "telegram" else None),
            origin_msg_id=metadata_info.get("origin_msg_id") or (int(msg_id) if metadata_info.get("source_type", "telegram") == "telegram" else None),
            torrent_private=bool(metadata_info.get("torrent_private", False)),
            torrent_source_uri=metadata_info.get("torrent_source_uri"),
            torrent_file_chat_id=metadata_info.get("torrent_file_chat_id"),
            torrent_file_msg_id=metadata_info.get("torrent_file_msg_id"),
            local_rel_path=metadata_info.get("local_rel_path"),
            local_size=metadata_info.get("local_size"),
            uploader=self._normalize_uploader(metadata_info.get("uploader")),
            hidden_from_stremio=bool(metadata_info.get("hidden_from_stremio", False)),
            recommended=bool(metadata_info.get("recommended", False)),
            quality_note=metadata_info.get("quality_note"),
            flagged_duplicate=bool(metadata_info.get("flagged_duplicate", False)),
            auto_matched=bool(metadata_info.get("auto_matched", False)),
            match_confidence=metadata_info.get("match_confidence"),
            match_reason=metadata_info.get("match_reason"),
            match_candidates=metadata_info.get("match_candidates"),
            rerank_used=bool(metadata_info.get("rerank_used", False)),
            rerank_timeout=bool(metadata_info.get("rerank_timeout", False)),
            rerank_cached=bool(metadata_info.get("rerank_cached", False)),
            rerank_provider=metadata_info.get("rerank_provider"),
            rerank_model=metadata_info.get("rerank_model"),
            rerank_confidence=metadata_info.get("rerank_confidence"),
            rerank_reason=metadata_info.get("rerank_reason"),
            rerank_selected_candidate_index=metadata_info.get("rerank_selected_candidate_index"),
            gemini_used=bool(metadata_info.get("gemini_used", False)),
            gemini_timeout=bool(metadata_info.get("gemini_timeout", False)),
            gemini_cached=bool(metadata_info.get("gemini_cached", False)),
            gemini_model=metadata_info.get("gemini_model"),
            gemini_confidence=metadata_info.get("gemini_confidence"),
            gemini_reason=metadata_info.get("gemini_reason"),
            gemini_selected_candidate_index=metadata_info.get("gemini_selected_candidate_index"),
            deterministic_match_reason=metadata_info.get("deterministic_match_reason"),
            deterministic_match_confidence=metadata_info.get("deterministic_match_confidence"),
            **{
                k: v
                for k, v in {
                    "dc_id": metadata_info.get("dc_id"),
                    "file_size": metadata_info.get("file_size") or raw_size or metadata_info.get("video_size"),
                    "mime_type": metadata_info.get("mime_type"),
                    "media_info": metadata_info.get("media_info"),
                }.items()
                if v is not None
            },
        )

    def _source_type(self, quality: dict) -> str:
        return quality.get("source_type") or "telegram"

    #----- Identity of a non-split stream for duplicate protection (quality + name + size)
    @staticmethod
    def _dup_key(quality: dict) -> tuple:
        name = re.sub(r"\s+", " ", str(quality.get("name") or "").strip().lower())
        size = str(quality.get("size") or "").strip().lower()
        return (quality.get("quality"), name, size)

    @staticmethod
    def _normalize_uploader(value) -> Optional[dict]:
        """Sanitize an uploader descriptor for storage (None-safe, whitelist)."""
        if not isinstance(value, dict):
            return None
        try:
            uid = int(value.get("id")) if value.get("id") is not None else None
        except (TypeError, ValueError):
            uid = None
        name = str(value.get("name") or "").strip()[:120]
        username = value.get("username")
        username = str(username).strip().lstrip("@")[:64] if username else None
        kind = str(value.get("kind") or "user").strip().lower()
        if kind not in ("user", "channel", "forward"):
            kind = "user"
        forwarded_from = value.get("forwarded_from")
        forwarded_from = str(forwarded_from).strip()[:120] if forwarded_from else None
        if uid is None and not name and not username and not forwarded_from:
            return None
        return {
            "id": uid,
            "name": name,
            "username": username,
            "kind": kind,
            "forwarded_from": forwarded_from,
        }

    def _same_replace_group(self, existing_quality: dict, new_quality: dict) -> bool:
        if existing_quality.get("group_key") or new_quality.get("group_key"):
            return (
                existing_quality.get("quality") == new_quality.get("quality")
                and self._source_type(existing_quality) == self._source_type(new_quality)
                and existing_quality.get("group_key") == new_quality.get("group_key")
            )
        return (
            existing_quality.get("quality") == new_quality.get("quality")
            and self._source_type(existing_quality) == self._source_type(new_quality)
        )

    def _duplicate_resolution(self, existing_qualities, new_quality: dict, tmdb_id) -> Optional[str]:
        """Exact-duplicate behavior when REPLACE_MODE is off.

        Returns "skip" (duplicate_protection on — discard the new quality),
        "flag" (protection off — keep it but mark flagged_duplicate so it
        renders with a badge; the admin decides), or None (append as-is).
        Personal media is never touched.
        """
        if is_personal_media(tmdb_id):
            return None
        key = self._dup_key(new_quality)
        duplicate_found = any(
            not q.get("group_key") and self._dup_key(q) == key
            for q in (existing_qualities or [])
        )
        if not duplicate_found:
            return None
        if SettingsManager.current().duplicate_protection:
            return "skip"
        return "flag"

    def _source_identity_key(self, quality: dict) -> Optional[str]:
        source_type = self._source_type(quality)

        if source_type == "telegram" and quality.get("group_key"):
            return f"telegram-group:{quality.get('group_key')}"

        if source_type == "torrent":
            info_hash = str(quality.get("info_hash") or "").lower()
            if info_hash:
                return f"torrent:{info_hash}:{quality.get('file_idx')}"

        if source_type == "youtube":
            youtube_id = str(quality.get("youtube_id") or "").strip()
            if youtube_id:
                return f"youtube:{youtube_id}"

        if source_type == "local_vps":
            rel_path = str(quality.get("local_rel_path") or "").replace("\\", "/").lstrip("/")
            if rel_path:
                return f"local_vps:{rel_path}"

        if source_type == "telegram":
            encoded_id = quality.get("id")
            if encoded_id:
                return f"telegram:{encoded_id}"

        if quality.get("origin_chat_id") and quality.get("origin_msg_id"):
            return f"{source_type}:origin:{quality.get('origin_chat_id')}:{quality.get('origin_msg_id')}"

        return None

    async def upsert_local_vps_quality(
        self,
        *,
        media_type: str,
        rel_path: str,
        filename: str,
        quality: str,
        size_bytes: int,
        imdb_id: Optional[str] = None,
        tmdb_id: Optional[int] = None,
        season_number: Optional[int] = None,
        episode_number: Optional[int] = None,
        recommended: bool = False,
        quality_note: Optional[str] = None,
    ) -> dict:
        """Attach a file already present under the configured download root."""
        normalized_type = "tv" if media_type in {"tv", "series"} else "movie"
        clean_rel = str(rel_path or "").replace("\\", "/").lstrip("/")
        if not clean_rel or "\x00" in clean_rel or ".." in clean_rel.split("/"):
            raise ValueError("Invalid local VPS relative path")

        try:
            size_bytes = int(size_bytes)
        except (TypeError, ValueError) as exc:
            raise ValueError("Invalid local VPS file size") from exc
        if size_bytes <= 0:
            raise ValueError("Local VPS file size must be positive")

        from Backend.helper.pyro import get_readable_file_size

        local_quality = QualityDetail(
            quality=str(quality or "HD"),
            id=f"local:{clean_rel}",
            name=str(filename or clean_rel.rsplit("/", 1)[-1]),
            size=get_readable_file_size(size_bytes),
            source_type="local_vps",
            filename=str(filename or clean_rel.rsplit("/", 1)[-1]),
            video_size=size_bytes,
            local_rel_path=clean_rel,
            local_size=size_bytes,
            recommended=bool(recommended),
            quality_note=quality_note,
        ).dict()

        collection_name = "tv" if normalized_type == "tv" else "movie"
        query = {}
        if imdb_id:
            query["imdb_id"] = str(imdb_id)
        elif tmdb_id is not None:
            query["tmdb_id"] = int(tmdb_id)
        else:
            raise ValueError("IMDb ID or TMDb ID is required")

        for db_key in sorted(key for key in self.dbs if key.startswith("storage_")):
            collection = self.dbs[db_key][collection_name]
            document = await collection.find_one(query)
            if not document:
                continue

            if normalized_type == "movie":
                qualities = list(document.get("telegram") or [])
                qualities, replaced = self._replace_exact_source_quality(qualities, local_quality)
                if not replaced:
                    qualities.append(local_quality)
                document["telegram"] = qualities
            else:
                if season_number is None or episode_number is None:
                    raise ValueError("Season and episode are required for a TV local file")
                target_episode = None
                for season in document.get("seasons") or []:
                    if int(season.get("season_number") or 0) != int(season_number):
                        continue
                    for episode in season.get("episodes") or []:
                        if int(episode.get("episode_number") or 0) == int(episode_number):
                            target_episode = episode
                            break
                if target_episode is None:
                    raise ValueError("Target TV episode was not found")
                qualities = list(target_episode.get("telegram") or [])
                qualities, replaced = self._replace_exact_source_quality(qualities, local_quality)
                if not replaced:
                    qualities.append(local_quality)
                target_episode["telegram"] = qualities

            document["updated_on"] = datetime.utcnow()
            await collection.replace_one({"_id": document["_id"]}, document)
            return {
                "db_key": db_key,
                "db_index": int(db_key.split("_", 1)[1]),
                "media_type": normalized_type,
                "tmdb_id": document.get("tmdb_id"),
                "imdb_id": document.get("imdb_id"),
                "title": document.get("title"),
                "quality": local_quality,
            }

        raise ValueError("Target media was not found")

    def _same_source_identity(self, existing_quality: dict, new_quality: dict) -> bool:
        existing_key = self._source_identity_key(existing_quality)
        new_key = self._source_identity_key(new_quality)
        return bool(existing_key and new_key and existing_key == new_key)

    def _merge_exact_source_quality(self, existing_quality: dict, new_quality: dict) -> dict:
        merged = dict(new_quality)
        for key in ("hidden_from_stremio", "recommended", "flagged_duplicate"):
            if existing_quality.get(key) and not merged.get(key):
                merged[key] = existing_quality.get(key)
        if existing_quality.get("quality_note") and not merged.get("quality_note"):
            merged["quality_note"] = existing_quality.get("quality_note")
        return merged

    async def _merge_split_quality(self, qualities: list, new_quality: dict) -> Tuple[list, bool]:
        group_key = new_quality.get("group_key")
        incoming_parts = list(new_quality.get("parts") or [])
        if not group_key or not incoming_parts:
            return qualities, False

        new_part = incoming_parts[0]
        updated = []
        merged = False
        for quality in qualities:
            if quality.get("group_key") != group_key:
                updated.append(quality)
                continue

            existing_parts = [
                p for p in (quality.get("parts") or [])
                if int(p.get("part_number") or 0) != int(new_part.get("part_number") or 0)
            ]
            existing_parts.append(new_part)
            archive = "zip" if str(group_key).endswith(".zip") else None
            encoded_id, size_text = await self._build_part_id_and_size(existing_parts, archive)
            merged_quality = dict(quality)
            merged_quality.update(
                {
                    "id": encoded_id,
                    "size": size_text,
                    "name": new_quality.get("name") or quality.get("name"),
                    "parts": sorted(existing_parts, key=lambda p: int(p.get("part_number") or 0)),
                }
            )
            updated.append(merged_quality)
            merged = True

        if not merged:
            updated.append(new_quality)
        return updated, True

    def _replace_exact_source_quality(self, qualities: list, new_quality: dict) -> Tuple[list, bool]:
        replaced = False
        updated = []

        for quality in qualities:
            if self._same_source_identity(quality, new_quality):
                if not replaced:
                    updated.append(self._merge_exact_source_quality(quality, new_quality))
                    replaced = True
                continue
            updated.append(quality)

        return updated, replaced

    def _should_delete_telegram_source(self, quality: dict) -> bool:
        return self._source_type(quality) == "telegram" and bool(quality.get("id"))

    def _queue_delete_telegram_source(self, quality: dict) -> None:
        if not self._should_delete_telegram_source(quality):
            return
        create_task(self._delete_encoded_quality_safely(quality.get("id")))

    async def _delete_encoded_quality_safely(self, encoded_id: str) -> None:
        try:
            decoded_data = await decode_string(encoded_id)
            if isinstance(decoded_data, dict) and decoded_data.get("parts"):
                for part in decoded_data.get("parts") or []:
                    try:
                        chat_id = int(f"-100{str(part['chat_id']).replace('-100', '')}")
                        msg_id = int(part["msg_id"])
                        await delete_message(chat_id, msg_id)
                    except Exception as e:
                        LOGGER.error(f"Failed to queue split part for deletion: {e}")
                return
            chat_id = int(f"-100{decoded_data['chat_id']}")
            msg_id = int(decoded_data["msg_id"])
            await delete_message(chat_id, msg_id)
        except Exception as e:
            LOGGER.error(f"Failed to queue file for deletion: {e}")

    async def update_movie(self, movie_data: MovieSchema, status: Optional[dict] = None) -> Optional[ObjectId]:
        try:
            movie_dict = movie_data.dict()
        except ValidationError as e:
            LOGGER.error(f"Validation error: {e}")
            return None

        imdb_id = movie_dict["imdb_id"]
        tmdb_id = movie_dict["tmdb_id"]
        title = movie_dict["title"]
        release_year = movie_dict["release_year"]

        quality_to_update = movie_dict["telegram"][0]
        target_quality = quality_to_update["quality"]

        current_db_key = f"storage_{self.current_db_index}"
        total_storage_dbs = len(self.dbs) - 1

        existing_movie = None
        existing_db_key = None
        existing_db_index = None

        for db_index in range(1, total_storage_dbs + 1):
            db_key = f"storage_{db_index}"
            movie = None

            if imdb_id:
                movie = await self.dbs[db_key]["movie"].find_one({"imdb_id": imdb_id})
            if not movie and tmdb_id:
                movie = await self.dbs[db_key]["movie"].find_one({"tmdb_id": tmdb_id})
            if not movie and title and release_year:
                movie = await self.dbs[db_key]["movie"].find_one({
                    "title": title,
                    "release_year": release_year
                })

            if movie:
                existing_movie = movie
                existing_db_key = db_key
                existing_db_index = db_index
                break

        # ---------------- INSERT NEW MOVIE ----------------
        if not existing_movie:
            try:
                movie_dict["db_index"] = self.current_db_index
                result = await self.dbs[current_db_key]["movie"].insert_one(movie_dict)
                return result.inserted_id
            except Exception as e:
                LOGGER.error(f"Insertion failed in {current_db_key}: {e}")
                if any(keyword in str(e).lower() for keyword in ["storage", "quota"]):
                    return await self._handle_storage_error(self.update_movie, movie_data, total_storage_dbs=total_storage_dbs)
                return None

        # ---------------- UPDATE MOVIE ----------------
        movie_id = existing_movie["_id"]
        self._backfill_missing_media_metadata(existing_movie, movie_dict)
        existing_qualities = existing_movie.get("telegram", [])

        if quality_to_update.get("group_key"):
            existing_qualities, exact_source_replaced = await self._merge_split_quality(
                existing_qualities,
                quality_to_update,
            )
        else:
            existing_qualities, exact_source_replaced = self._replace_exact_source_quality(
                existing_qualities,
                quality_to_update,
            )

        if exact_source_replaced:
            pass
        elif Telegram.REPLACE_MODE:
            to_delete = [q for q in existing_qualities if self._same_replace_group(q, quality_to_update)]

            for q in to_delete:
                self._queue_delete_telegram_source(q)

            existing_qualities = [
                q for q in existing_qualities if not self._same_replace_group(q, quality_to_update)
            ]
            existing_qualities.append(quality_to_update)

        else:
            # REPLACE_MODE off: skip exact duplicates when protection is on;
            # when it's off, still FLAG an identical quality as a duplicate so
            # it renders with a badge — the admin decides, we never auto-hide.
            resolution = self._duplicate_resolution(existing_qualities, quality_to_update, tmdb_id)
            if resolution == "skip":
                LOGGER.info(f"Duplicate protection: skipped existing stream '{quality_to_update.get('name')}'.")
                if status is not None:
                    status["duplicate_skipped"] = True
                return movie_id
            if resolution == "flag":
                quality_to_update["flagged_duplicate"] = True
                LOGGER.info(f"Auto-flagged duplicate stream '{quality_to_update.get('name')}'.")
            existing_qualities.append(quality_to_update)

        existing_movie["telegram"] = existing_qualities
        if movie_dict.get("is_anime"):
            existing_movie["is_anime"] = True
        existing_movie["updated_on"] = datetime.utcnow()

        if existing_db_index != self.current_db_index:
            try:
                if await self._move_document("movie", existing_movie, existing_db_index):
                    return movie_id
            except Exception as e:
                LOGGER.error(f"Error moving movie to {current_db_key}: {e}")
                if any(keyword in str(e).lower() for keyword in ["storage", "quota"]):
                    return await self._handle_storage_error(self.update_movie, movie_data, total_storage_dbs=total_storage_dbs)

        try:
            await self.dbs[existing_db_key]["movie"].replace_one({"_id": movie_id}, existing_movie)
            return movie_id
        except Exception as e:
            LOGGER.error(f"Failed to update movie {tmdb_id} in {existing_db_key}: {e}")
            if any(keyword in str(e).lower() for keyword in ["storage", "quota"]):
                return await self._handle_storage_error(self.update_movie, movie_data, total_storage_dbs=total_storage_dbs)

    async def update_tv_show(self, tv_show_data: TVShowSchema, status: Optional[dict] = None) -> Optional[ObjectId]:
        try:
            tv_show_dict = tv_show_data.dict()
        except ValidationError as e:
            LOGGER.error(f"Validation error: {e}")
            return None

        imdb_id = tv_show_dict.get("imdb_id")
        tmdb_id = tv_show_dict.get("tmdb_id")
        title = tv_show_dict["title"]
        release_year = tv_show_dict["release_year"]

        current_db_key = f"storage_{self.current_db_index}"
        total_storage_dbs = len(self.dbs) - 1

        existing_tv = None
        existing_db_key = None
        existing_db_index = None

        for db_index in range(1, total_storage_dbs + 1):
            db_key = f"storage_{db_index}"
            tv = None

            if imdb_id:
                tv = await self.dbs[db_key]["tv"].find_one({"imdb_id": imdb_id})
            if not tv and tmdb_id:
                tv = await self.dbs[db_key]["tv"].find_one({"tmdb_id": tmdb_id})
            if not tv and title and release_year:
                tv = await self.dbs[db_key]["tv"].find_one({
                    "title": title,
                    "release_year": release_year
                })

            if tv:
                existing_tv = tv
                existing_db_key = db_key
                existing_db_index = db_index
                break

        # ---------------- INSERT NEW TV ----------------
        if not existing_tv:
            try:
                tv_show_dict["db_index"] = self.current_db_index
                result = await self.dbs[current_db_key]["tv"].insert_one(tv_show_dict)
                return result.inserted_id
            except Exception as e:
                LOGGER.error(f"Insertion failed in {current_db_key}: {e}")
                if any(keyword in str(e).lower() for keyword in ["storage", "quota"]):
                    return await self._handle_storage_error(self.update_tv_show, tv_show_data, total_storage_dbs=total_storage_dbs)
                return None

        # ---------------- UPDATE TV ----------------
        tv_id = existing_tv["_id"]
        self._backfill_missing_media_metadata(existing_tv, tv_show_dict)

        for season in tv_show_dict["seasons"]:
            existing_season = next(
                (s for s in existing_tv["seasons"]
                if s["season_number"] == season["season_number"]),
                None
            )

            if not existing_season:
                existing_tv["seasons"].append(season)
                continue

            for episode in season["episodes"]:
                existing_episode = next(
                    (e for e in existing_season["episodes"]
                    if e["episode_number"] == episode["episode_number"]),
                    None
                )

                if not existing_episode:
                    existing_season["episodes"].append(episode)
                    continue

                existing_episode.setdefault("telegram", [])

                for quality in episode["telegram"]:
                    if quality.get("group_key"):
                        existing_episode["telegram"], exact_source_replaced = await self._merge_split_quality(
                            existing_episode["telegram"],
                            quality,
                        )
                    else:
                        existing_episode["telegram"], exact_source_replaced = self._replace_exact_source_quality(
                            existing_episode["telegram"],
                            quality,
                        )
                    if exact_source_replaced:
                        continue

                    if Telegram.REPLACE_MODE:
                        to_delete = [
                            q for q in existing_episode["telegram"]
                            if self._same_replace_group(q, quality)
                        ]

                        for q in to_delete:
                            self._queue_delete_telegram_source(q)

                        existing_episode["telegram"] = [
                            q for q in existing_episode["telegram"]
                            if not self._same_replace_group(q, quality)
                        ]
                        existing_episode["telegram"].append(quality)

                    else:
                        # REPLACE_MODE off: skip exact duplicates when protection
                        # is on; when off, still FLAG an identical quality (badge
                        # only — the admin decides).
                        resolution = self._duplicate_resolution(existing_episode["telegram"], quality, tmdb_id)
                        if resolution == "skip":
                            LOGGER.info(f"Duplicate protection: skipped existing stream '{quality.get('name')}'.")
                            if status is not None:
                                status["duplicate_skipped"] = True
                            continue
                        if resolution == "flag":
                            quality["flagged_duplicate"] = True
                            LOGGER.info(f"Auto-flagged duplicate stream '{quality.get('name')}'.")
                        existing_episode["telegram"].append(quality)

        existing_tv["updated_on"] = datetime.utcnow()
        if tv_show_dict.get("is_anime"):
            existing_tv["is_anime"] = True

        # ---------------- MOVE DB IF NEEDED ----------------
        if existing_db_index != self.current_db_index:
            try:
                if await self._move_document("tv", existing_tv, existing_db_index):
                    return tv_id
            except Exception as e:
                LOGGER.error(f"Error moving TV show to {current_db_key}: {e}")
                if any(keyword in str(e).lower() for keyword in ["storage", "quota"]):
                    return await self._handle_storage_error(self.update_tv_show, tv_show_data, total_storage_dbs=total_storage_dbs)
            return tv_id

        try:
            await self.dbs[existing_db_key]["tv"].replace_one({"_id": tv_id}, existing_tv)
            return tv_id
        except Exception as e:
            LOGGER.error(f"Failed to update TV show {tmdb_id} in {existing_db_key}: {e}")
            if any(keyword in str(e).lower() for keyword in ["storage", "quota"]):
                return await self._handle_storage_error(self.update_tv_show, tv_show_data, total_storage_dbs=total_storage_dbs)
    
    async def sort_movies(self, sort_params, page, page_size, genre_filter=None, projection=None, extra_filter=None):
        sort_dict = self._get_sort_dict(sort_params)
        filter_dict = {"genres": {"$in": [genre_filter]}} if genre_filter else {}
        if extra_filter:
            if any(k in filter_dict for k in extra_filter):
                filter_dict = {"$and": [filter_dict, dict(extra_filter)]}
            else:
                filter_dict.update(extra_filter)
        results, dbs_checked, total_count = await self._paginate_collection(
            "movie", sort_dict, page, page_size, filter_dict=filter_dict, projection=projection
        )
        total_pages = (total_count + page_size - 1) // page_size
        return {
            "total_count": total_count,
            "total_pages": total_pages,
            "databases_checked": dbs_checked,
            "current_page": page,
            "movies": [convert_objectid_to_str(result) for result in results],
        }

    async def sort_tv_shows(self, sort_params, page, page_size, genre_filter=None, projection=None, extra_filter=None):
        sort_dict = self._get_sort_dict(sort_params)
        filter_dict = {"genres": {"$in": [genre_filter]}} if genre_filter else {}
        if extra_filter:
            if any(k in filter_dict for k in extra_filter):
                filter_dict = {"$and": [filter_dict, dict(extra_filter)]}
            else:
                filter_dict.update(extra_filter)
        results, dbs_checked, total_count = await self._paginate_collection(
            "tv", sort_dict, page, page_size, filter_dict=filter_dict, projection=projection
        )
        total_pages = (total_count + page_size - 1) // page_size
        return {
            "total_count": total_count,
            "total_pages": total_pages,
            "databases_checked": dbs_checked,
            "current_page": page,
            "tv_shows": [convert_objectid_to_str(result) for result in results],
        }

    async def search_documents(
            self,
            query: str,
            page: int,
            page_size: int,
            media_type: Optional[str] = None
        ) -> dict:

            skip = (page - 1) * page_size

            words = query.split()
            # Escape user input before it enters $regex (metacharacters like
            # "(" or "*" would otherwise error the query or match broadly).
            regex_query = {
                '$regex': '.*' + '.*'.join(map(re.escape, words)) + '.*',
                '$options': 'i'
            }

            # media_type scoping (upstream 1d2bd1a): run only the requested
            # collection's pipeline so callers don't filter post-hoc (which
            # broke pagination totals).
            searches = []
            if media_type is None or media_type == "tv":
                searches.append((
                    "tv",
                    {"$or": [
                        {"title": regex_query},
                        {"seasons.episodes.telegram.name": regex_query}
                    ]},
                    {"_id": 1, "tmdb_id": 1, "title": 1, "genres": 1, "rating": 1, "imdb_id": 1,
                     "release_year": 1, "poster": 1, "backdrop": 1, "description": 1, "logo": 1,
                     "media_type": 1, "db_index": 1},
                ))
            if media_type is None or media_type == "movie":
                searches.append((
                    "movie",
                    {"$or": [
                        {"title": regex_query},
                        {"telegram.name": regex_query}
                    ]},
                    {"_id": 1, "tmdb_id": 1, "title": 1, "genres": 1, "rating": 1,
                     "release_year": 1, "poster": 1, "backdrop": 1, "description": 1,
                     "media_type": 1, "db_index": 1, "imdb_id": 1, "logo": 1},
                ))

            def _pipeline(match, project):
                return [
                    {"$match": match},
                    {"$project": project},
                    # Fetch at most what the page can consume (upstream 1d2bd1a).
                    {"$limit": skip + page_size},
                ]

            results = []
            dbs_checked = []

            active_db_key = f"storage_{self.current_db_index}"
            active_db = self.dbs[active_db_key]
            dbs_checked.append(self.current_db_index)

            async def _run_db(db):
                fetches = [
                    (coll, await (await db[coll].aggregate(_pipeline(match, project))).to_list(None))
                    for coll, match, project in searches
                ]
                combined = []
                for _, rows in fetches:
                    combined.extend(rows)
                return combined

            results.extend(await _run_db(active_db))

            if len(results) < page_size:
                previous_db_index = self.current_db_index - 1
                while previous_db_index > 0 and len(results) < page_size:
                    prev_db_key = f"storage_{previous_db_index}"
                    prev_db = self.dbs[prev_db_key]
                    results.extend(await _run_db(prev_db))
                    dbs_checked.append(previous_db_index)
                    previous_db_index -= 1

            # Parallel per-DB counts over the collections actually searched.
            async def _db_count(db_index: int) -> int:
                db = self.dbs[f"storage_{db_index}"]
                counts = await gather(*(
                    db[coll].count_documents(match) for coll, match, _ in searches
                ))
                return sum(counts)

            count_results = await gather(*(_db_count(i) for i in dbs_checked))
            total_count = sum(count_results)

            paged_results = results[skip:skip + page_size]

            return {
                "total_count": total_count,
                "results": [convert_objectid_to_str(doc) for doc in paged_results]
            }


    async def get_media_details(
        self,
        imdb_id: str,
        season_number: Optional[int] = None,
        episode_number: Optional[int] = None,
        projection: Optional[dict] = None,
        tmdb_id: Optional[int] = None,
        media_type: Optional[str] = None,
    ) -> Optional[dict]:
        """Lookup by imdb_id (tt…), or by tmdb_id for tmdb:-sourced catalog ids
        (upstream 9f0d68a) — the Nuvio Franchises/Discover folders play through
        tmdb ids, so the library must resolve them without an imdb id."""

        # tmdb-id path: exact int match against the requested collection
        # (or both when the media type wasn't provided).
        if tmdb_id is not None and not imdb_id:
            try:
                tmdb_id = int(tmdb_id)
            except (TypeError, ValueError):
                return None
            collections = ("tv",) if media_type == "series" else ("movie",) if media_type == "movie" else ("movie", "tv")
            for db_idx in range(self.current_db_index, 0, -1):
                db_key = f"storage_{db_idx}"
                for coll in collections:
                    doc = await self.dbs[db_key][coll].find_one({"tmdb_id": tmdb_id}, projection)
                    if doc:
                        doc = convert_objectid_to_str(doc)
                        doc["type"] = "tv" if coll == "tv" else "movie"
                        doc["db_index"] = db_idx
                        return doc
            return None

        for db_idx in range(self.current_db_index, 0, -1):
            db_key = f"storage_{db_idx}"

            if episode_number is not None and season_number is not None:
                tv_show = await self.dbs[db_key]["tv"].find_one({"imdb_id": imdb_id}, projection)
                if tv_show:
                    for season in tv_show.get("seasons", []):
                        if season.get("season_number") == season_number:
                            for episode in season.get("episodes", []):
                                if episode.get("episode_number") == episode_number:
                                    details = convert_objectid_to_str(episode)
                                    details.update({
                                        "imdb_id": imdb_id,
                                        "type": "tv",
                                        "season_number": season_number,
                                        "episode_number": episode_number,
                                        "backdrop": episode.get("episode_backdrop"),
                                        "db_index": db_idx,
                                        "visibility": tv_show.get("visibility") or "public",
                                        "allowed_tokens": tv_show.get("allowed_tokens") or [],
                                        "exclusive_catalog_id": tv_show.get("exclusive_catalog_id"),
                                        "exclusive_searchable": tv_show.get("exclusive_searchable"),
                                    })
                                    return details
            
            elif season_number is not None:
                tv_show = await self.dbs[db_key]["tv"].find_one({"imdb_id": imdb_id}, projection)
                if tv_show:
                    for season in tv_show.get("seasons", []):
                        if season.get("season_number") == season_number:
                            details = convert_objectid_to_str(season)
                            details.update({
                                "imdb_id": imdb_id,
                                "type": "tv",
                                "season_number": season_number,
                                "db_index": db_idx,
                                "visibility": tv_show.get("visibility") or "public",
                                "allowed_tokens": tv_show.get("allowed_tokens") or [],
                                "exclusive_catalog_id": tv_show.get("exclusive_catalog_id"),
                                "exclusive_searchable": tv_show.get("exclusive_searchable"),
                            })
                            return details

            else:
                tv_doc = await self.dbs[db_key]["tv"].find_one({"imdb_id": imdb_id}, projection)
                if tv_doc:
                    tv_doc = convert_objectid_to_str(tv_doc)
                    tv_doc["type"] = "tv"
                    tv_doc["db_index"] = db_idx
                    return tv_doc

                movie_doc = await self.dbs[db_key]["movie"].find_one({"imdb_id": imdb_id}, projection)
                if movie_doc:
                    movie_doc = convert_objectid_to_str(movie_doc)
                    movie_doc["type"] = "movie"
                    movie_doc["db_index"] = db_idx
                    return movie_doc
        
        return None

    # -------------------------------
    # DB Method for Edit Post
    # -------------------------------

    async def get_document(self, media_type: str, tmdb_id: int, db_index: int) -> Optional[Dict[str, Any]]:
        db_key = f"storage_{db_index}"
        if media_type.lower() in ["tv", "series"]:
            collection_name = "tv"
        else:
            collection_name = "movie"
        document = await self.dbs[db_key][collection_name].find_one({"tmdb_id": int(tmdb_id)})
        return convert_objectid_to_str(document) if document else None

    async def get_documents(self, refs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Batch hydrate catalog references while preserving their input order."""
        if not refs:
            return []

        groups: Dict[Tuple[int, str], set[int]] = {}
        normalized: List[Tuple[int, str, int]] = []
        for ref in refs:
            try:
                tmdb_id = int(ref.get("tmdb_id"))
                db_index = int(ref.get("db_index", 1))
            except (TypeError, ValueError):
                continue
            collection_name = "tv" if str(ref.get("media_type", "movie")).lower() in {"tv", "series"} else "movie"
            groups.setdefault((db_index, collection_name), set()).add(tmdb_id)
            normalized.append((db_index, collection_name, tmdb_id))

        lookup: Dict[Tuple[int, str, int], Dict[str, Any]] = {}
        for (db_index, collection_name), tmdb_ids in groups.items():
            db_key = f"storage_{db_index}"
            storage = self.dbs.get(db_key)
            if storage is None:
                LOGGER.warning(f"Skipping catalog references for unavailable {db_key}.")
                continue
            try:
                cursor = storage[collection_name].find({"tmdb_id": {"$in": list(tmdb_ids)}})
                async for document in cursor:
                    document = convert_objectid_to_str(document)
                    try:
                        key = (db_index, collection_name, int(document.get("tmdb_id")))
                    except (TypeError, ValueError):
                        continue
                    document.setdefault("db_index", db_index)
                    document.setdefault("media_type", collection_name)
                    lookup[key] = document
            except Exception as e:
                LOGGER.error(f"Batch hydration failed for {db_key}/{collection_name}: {e}")

        return [lookup[key] for key in normalized if key in lookup]

    async def update_document(
        self, media_type: str, tmdb_id: int, db_index: int, update_data: Dict[str, Any]
    ):
        update_data.pop('_id', None)
        db_key = f"storage_{db_index}"
        if media_type.lower() in ["tv", "series"]:
            collection_name = "tv"
        else:
            collection_name = "movie"
        collection = self.dbs[db_key][collection_name]

        try:
            result = await collection.update_one({"tmdb_id": int(tmdb_id)}, {"$set": update_data})

            return result.modified_count > 0

        except Exception as e:
            err_str = str(e).lower()
            LOGGER.error(f"Error updating document in {db_key}: {e}")
            if "storage" in err_str or "quota" in err_str:
                total_storage_dbs = len(self.dbs) - 1
                db_index_int = int(db_index)
                next_db_index = (db_index_int % total_storage_dbs) + 1
                if next_db_index == 1:
                    LOGGER.warning("⚠️ All storage databases are full! Add more.")
                    return False

                new_db_key = f"storage_{next_db_index}"
                LOGGER.info(f"Switching from {db_key} to {new_db_key} due to storage error.")

                try:
                    old_doc = await self.dbs[db_key][collection_name].find_one({"tmdb_id": int(tmdb_id)})
                    if not old_doc:
                        LOGGER.error(f"Document with tmdb_id {tmdb_id} not found in {db_key} during migration.")
                        return False

                    old_doc.update(update_data)
                    old_doc["db_index"] = next_db_index
                    old_doc.pop("_id", None)
                    insert_result = await self.dbs[new_db_key][collection_name].insert_one(old_doc)
                    LOGGER.info(f"Inserted document {insert_result.inserted_id} into {new_db_key}")
                    await self.dbs[db_key][collection_name].delete_one({"tmdb_id": int(tmdb_id)})
                    LOGGER.info(f"Deleted document tmdb_id {tmdb_id} from {db_key}")
                    self.current_db_index = next_db_index
                    await self.update_current_db_index()
                    LOGGER.info(f"Switched to {new_db_key} and document migrated successfully.")
                    return True

                except Exception as migrate_error:
                    LOGGER.error(f"Error migrating document tmdb_id {tmdb_id} to {new_db_key}: {migrate_error}")
                    return False
            raise

    async def replace_media_metadata(
        self,
        media_type: str,
        tmdb_id: int,
        db_index: int,
        metadata: Dict[str, Any]
    ) -> Optional[dict]:
        db_key = f"storage_{db_index}"
        collection_name = "tv" if media_type.lower() in ["tv", "series"] else "movie"
        collection = self.dbs[db_key][collection_name]

        current_doc = await collection.find_one({"tmdb_id": int(tmdb_id)})
        if not current_doc:
            return None

        current_doc.pop("_id", None)
        old_tmdb_id = int(tmdb_id)
        new_tmdb_id = int(metadata.get("tmdb_id") or old_tmdb_id)
        now = datetime.utcnow()

        common_update = {
            "tmdb_id": new_tmdb_id,
            "imdb_id": metadata.get("imdb_id") or current_doc.get("imdb_id"),
            "title": metadata.get("title") or current_doc.get("title"),
            "release_year": metadata.get("release_year", current_doc.get("release_year")),
            "rating": metadata.get("rating", current_doc.get("rating")),
            "description": metadata.get("description", current_doc.get("description")),
            "poster": metadata.get("poster", current_doc.get("poster")),
            "backdrop": metadata.get("backdrop", current_doc.get("backdrop")),
            "logo": metadata.get("logo", current_doc.get("logo")),
            "genres": metadata.get("genres", current_doc.get("genres", [])),
            "cast": metadata.get("cast", current_doc.get("cast", [])),
            "runtime": metadata.get("runtime", current_doc.get("runtime")),
            "updated_on": now,
        }

        if collection_name == "movie":
            preserved_telegram = current_doc.get("telegram", [])
            current_doc.update({
                **common_update,
                "media_type": "movie",
                "telegram": preserved_telegram,
            })
        else:
            preserved_seasons = current_doc.get("seasons", [])
            current_doc.update({
                **common_update,
                "media_type": "tv",
                "seasons": preserved_seasons,
            })

        current_doc.pop("auto_catalog", None)
        current_doc.pop("auto_tags_updated_at", None)

        if new_tmdb_id != old_tmdb_id:
            await collection.delete_one({"tmdb_id": old_tmdb_id})
            await collection.replace_one({"tmdb_id": new_tmdb_id}, current_doc, upsert=True)
            await self.update_custom_catalog_item_reference(
                collection_name,
                old_tmdb_id,
                new_tmdb_id,
                db_index,
            )
        else:
            await collection.replace_one({"tmdb_id": old_tmdb_id}, current_doc, upsert=True)

        updated_doc = await collection.find_one({"tmdb_id": new_tmdb_id})
        return convert_objectid_to_str(updated_doc) if updated_doc else None

    async def delete_document(self, media_type: str, tmdb_id: int, db_index: int) -> bool:
        db_key = f"storage_{db_index}"

        if media_type == "Movie":
            doc = await self.dbs[db_key]["movie"].find_one({"tmdb_id": tmdb_id})
            if doc and "telegram" in doc:
                for quality in doc["telegram"]:
                    self._queue_delete_telegram_source(quality)
            
            result = await self.dbs[db_key]["movie"].delete_one({"tmdb_id": tmdb_id})
        else:
            doc = await self.dbs[db_key]["tv"].find_one({"tmdb_id": tmdb_id})
            if doc and "seasons" in doc:
                for season in doc["seasons"]:
                    for episode in season.get("episodes", []):
                        for quality in episode.get("telegram", []):
                            self._queue_delete_telegram_source(quality)
            
            result = await self.dbs[db_key]["tv"].delete_one({"tmdb_id": tmdb_id})
        
        if result.deleted_count > 0:
            LOGGER.info(f"{media_type} with tmdb_id {tmdb_id} deleted successfully.")
            return True
        LOGGER.info(f"No document found with tmdb_id {tmdb_id}.")
        return False

    async def find_next_episode_after(self, chat_id: int, msg_id: int) -> Optional[tuple]:
        """Given a telegram file (full -100 chat_id + msg_id) playing now, return
        (next_chat_id, next_msg_id) for the next episode of the same show, or None.

        Powers binge-mode prewarm: when playback passes ~90% of an episode the
        streamer prewarms the next episode's head/index so the next tap is instant.
        """
        try:
            full_chat = int(chat_id)
            origin_msg = int(msg_id)
            for i in range(self.current_db_index, 0, -1):
                db = self.dbs[f"storage_{i}"]
                tv = await db["tv"].find_one({
                    "seasons.episodes.telegram.origin_chat_id": full_chat,
                    "seasons.episodes.telegram.origin_msg_id": origin_msg,
                })
                if not tv:
                    # split parts: parts[].chat_id is stored WITHOUT the -100 prefix
                    tv = await db["tv"].find_one({
                        "seasons.episodes.telegram.parts": {
                            "$elemMatch": {
                                "chat_id": int(str(full_chat).replace("-100", "")),
                                "msg_id": origin_msg,
                            }
                        }
                    })
                if tv:
                    quality = _next_episode_quality_from_doc(tv, full_chat, origin_msg)
                    if quality:
                        return quality
            return None
        except Exception:
            return None

    async def get_title_by_stream_id(self, stream_id_hash: str) -> Optional[str]:
        """Look up the original media title across all storage DBs using the telegram file ID hash.
        For TV shows, it includes the Season and Episode number in the title."""
        decoded_lookup = None
        try:
            decoded_lookup = await decode_string(stream_id_hash)
        except Exception:
            decoded_lookup = None

        for i in range(1, self.current_db_index + 1):
            db = self.dbs[f"storage_{i}"]
            
            # Check Movies
            movie = await db["movie"].find_one({"telegram.id": stream_id_hash})
            if movie and "telegram" in movie:
                for t in movie["telegram"]:
                    if t.get("id") == stream_id_hash:
                        return movie.get("title")
            if isinstance(decoded_lookup, dict) and decoded_lookup.get("parts"):
                movie = await db["movie"].find_one({"telegram.parts": {"$elemMatch": decoded_lookup["parts"][0]}})
                if movie:
                    return movie.get("title")

            # Check TV Shows
            tv = await db["tv"].find_one({"seasons.episodes.telegram.id": stream_id_hash})
            if tv and "seasons" in tv:
                title = tv.get("title", "Unknown Series")
                for season in tv.get("seasons", []):
                    for episode in season.get("episodes", []):
                        for t in episode.get("telegram", []):
                            if t.get("id") == stream_id_hash:
                                s_num = season.get("season_number", 0)
                                e_num = episode.get("episode_number", 0)
                                return f"{title} S{s_num:02d}E{e_num:02d}"
            if isinstance(decoded_lookup, dict) and decoded_lookup.get("parts"):
                tv = await db["tv"].find_one({"seasons.episodes.telegram.parts": {"$elemMatch": decoded_lookup["parts"][0]}})
                if tv:
                    title = tv.get("title", "Unknown Series")
                    for season in tv.get("seasons", []):
                        for episode in season.get("episodes", []):
                            for t in episode.get("telegram", []):
                                if t.get("parts"):
                                    s_num = season.get("season_number", 0)
                                    e_num = episode.get("episode_number", 0)
                                    return f"{title} S{s_num:02d}E{e_num:02d}"

        return None

    async def delete_media_by_stream_id(self, stream_id_hash: str) -> bool:
        """Finds and removes a specific stream quality by its hash across all DBs. 
        If it's the last quality, it cleans up the movie or episode/season/show."""
        decoded_lookup = None
        try:
            decoded_lookup = await decode_string(stream_id_hash)
        except Exception:
            decoded_lookup = None

        def _matches_deleted_part(quality: dict) -> bool:
            if not isinstance(decoded_lookup, dict) or "chat_id" not in decoded_lookup or "msg_id" not in decoded_lookup:
                return False
            target_chat = int(decoded_lookup["chat_id"])
            target_msg = int(decoded_lookup["msg_id"])
            return any(
                int(str(part.get("chat_id")).replace("-100", "")) == target_chat
                and int(part.get("msg_id")) == target_msg
                for part in (quality.get("parts") or [])
            )

        async def _remove_deleted_part(quality: dict) -> Optional[dict]:
            target_chat = int(decoded_lookup["chat_id"])
            target_msg = int(decoded_lookup["msg_id"])
            remaining = [
                part for part in (quality.get("parts") or [])
                if not (
                    int(str(part.get("chat_id")).replace("-100", "")) == target_chat
                    and int(part.get("msg_id")) == target_msg
                )
            ]
            if not remaining:
                return None
            updated = dict(quality)
            updated["parts"] = remaining
            updated["id"], updated["size"] = await self._build_part_id_and_size(remaining)
            return updated

        for i in range(1, self.current_db_index + 1):
            db = self.dbs[f"storage_{i}"]
            
            # Check Movies
            movie = await db["movie"].find_one({"telegram.id": stream_id_hash})
            if movie:
                movie["telegram"] = [q for q in movie.get("telegram", []) if q.get("id") != stream_id_hash]
                if len(movie["telegram"]) == 0:
                    await db["movie"].delete_one({"_id": movie["_id"]})
                else:
                    movie['updated_on'] = datetime.utcnow()
                    await db["movie"].replace_one({"_id": movie["_id"]}, movie)
                return True

            if isinstance(decoded_lookup, dict) and "chat_id" in decoded_lookup and "msg_id" in decoded_lookup:
                part_query = {
                    "chat_id": int(decoded_lookup["chat_id"]),
                    "msg_id": int(decoded_lookup["msg_id"]),
                }
                movie = await db["movie"].find_one({"telegram.parts": {"$elemMatch": part_query}})
                if movie:
                    changed = False
                    new_qualities = []
                    for q in movie.get("telegram", []):
                        if _matches_deleted_part(q):
                            changed = True
                            updated_q = await _remove_deleted_part(q)
                            if updated_q:
                                new_qualities.append(updated_q)
                        else:
                            new_qualities.append(q)
                    if changed:
                        if new_qualities:
                            movie["telegram"] = new_qualities
                            movie["updated_on"] = datetime.utcnow()
                            await db["movie"].replace_one({"_id": movie["_id"]}, movie)
                        else:
                            await db["movie"].delete_one({"_id": movie["_id"]})
                        return True

            # Check TV Shows
            tv = await db["tv"].find_one({"seasons.episodes.telegram.id": stream_id_hash})
            if tv:
                for season in tv.get("seasons", []):
                    for episode in season.get("episodes", []):
                        for q in episode.get("telegram", []):
                            if q.get("id") == stream_id_hash:
                                episode["telegram"] = [t for t in episode.get("telegram", []) if t.get("id") != stream_id_hash]
                                if len(episode["telegram"]) == 0:
                                    season["episodes"] = [e for e in season.get("episodes", []) if e.get("episode_number") != episode.get("episode_number")]
                                    if len(season["episodes"]) == 0:
                                        tv["seasons"] = [s for s in tv.get("seasons", []) if s.get("season_number") != season.get("season_number")]
                                        if len(tv["seasons"]) == 0:
                                            await db["tv"].delete_one({"_id": tv["_id"]})
                                            return True
                                tv['updated_on'] = datetime.utcnow()
                                await db["tv"].replace_one({"_id": tv["_id"]}, tv)
                                return True
            if isinstance(decoded_lookup, dict) and "chat_id" in decoded_lookup and "msg_id" in decoded_lookup:
                part_query = {
                    "chat_id": int(decoded_lookup["chat_id"]),
                    "msg_id": int(decoded_lookup["msg_id"]),
                }
                tv = await db["tv"].find_one({"seasons.episodes.telegram.parts": {"$elemMatch": part_query}})
                if tv:
                    changed = False
                    for season in tv.get("seasons", []):
                        for episode in season.get("episodes", []):
                            new_qualities = []
                            for q in episode.get("telegram", []):
                                if _matches_deleted_part(q):
                                    changed = True
                                    updated_q = await _remove_deleted_part(q)
                                    if updated_q:
                                        new_qualities.append(updated_q)
                                else:
                                    new_qualities.append(q)
                            episode["telegram"] = new_qualities
                        season["episodes"] = [e for e in season.get("episodes", []) if e.get("telegram")]
                    tv["seasons"] = [s for s in tv.get("seasons", []) if s.get("episodes")]
                    if changed:
                        if tv["seasons"]:
                            tv["updated_on"] = datetime.utcnow()
                            await db["tv"].replace_one({"_id": tv["_id"]}, tv)
                        else:
                            await db["tv"].delete_one({"_id": tv["_id"]})
                        return True
        return False

    async def find_media_ref_by_origin(self, origin_chat_id: int, origin_msg_id: int) -> Optional[dict]:
        """Lightweight (media_type, tmdb_id) lookup for a telegram-origin file,
        used to clean up announcement posts when a message is deleted."""
        for i in range(1, self.current_db_index + 1):
            db = self.dbs.get(f"storage_{i}")
            if db is None:
                continue
            movie = await db["movie"].find_one(
                {"telegram.origin_chat_id": origin_chat_id, "telegram.origin_msg_id": origin_msg_id},
                {"tmdb_id": 1},
            )
            if movie:
                return {"media_type": "movie", "tmdb_id": movie.get("tmdb_id")}
            tv = await db["tv"].find_one(
                {"seasons.episodes.telegram.origin_chat_id": origin_chat_id,
                 "seasons.episodes.telegram.origin_msg_id": origin_msg_id},
                {"tmdb_id": 1},
            )
            if tv:
                return {"media_type": "tv", "tmdb_id": tv.get("tmdb_id")}
        return None

    async def find_media_identity_by_origin(self, origin_chat_id: int, origin_msg_id: int) -> Optional[dict]:
        """Full media identity for a telegram-origin file (Insights joins).

        Returns {"imdb_id", "tmdb_id", "db_index", "media_type", "title",
        optional "season"/"episode"} or None. Cached by the caller
        (Backend.helper.insights.resolve_media_identity).
        """
        origin_chat_id = int(origin_chat_id)
        origin_msg_id = int(origin_msg_id)
        for i in range(1, self.current_db_index + 1):
            db = self.dbs.get(f"storage_{i}")
            if db is None:
                continue
            movie = await db["movie"].find_one(
                {"telegram.origin_chat_id": origin_chat_id, "telegram.origin_msg_id": origin_msg_id},
                {"imdb_id": 1, "tmdb_id": 1, "title": 1},
            )
            if movie:
                return {
                    "imdb_id": movie.get("imdb_id"),
                    "tmdb_id": movie.get("tmdb_id"),
                    "db_index": i,
                    "media_type": "movie",
                    "title": movie.get("title"),
                }
            tv = await db["tv"].find_one(
                {"seasons.episodes.telegram.origin_chat_id": origin_chat_id,
                 "seasons.episodes.telegram.origin_msg_id": origin_msg_id},
                {"imdb_id": 1, "tmdb_id": 1, "title": 1, "seasons": 1},
            )
            if tv:
                season_no = None
                episode_no = None
                for season in tv.get("seasons") or []:
                    found = False
                    for episode in season.get("episodes") or []:
                        for quality in (episode.get("telegram") or []):
                            if (
                                quality.get("origin_chat_id") == origin_chat_id
                                and quality.get("origin_msg_id") == origin_msg_id
                            ):
                                season_no = season.get("season_number")
                                episode_no = episode.get("episode_number")
                                found = True
                                break
                        if found:
                            break
                    if found:
                        break
                return {
                    "imdb_id": tv.get("imdb_id"),
                    "tmdb_id": tv.get("tmdb_id"),
                    "db_index": i,
                    "media_type": "tv",
                    "title": tv.get("title"),
                    "season": season_no,
                    "episode": episode_no,
                }
        return None

    async def delete_media_by_origin(self, origin_chat_id: int, origin_msg_id: int) -> bool:
        """Remove every quality entry created from a source Telegram post."""
        changed = False
        for i in range(1, self.current_db_index + 1):
            db = self.dbs[f"storage_{i}"]

            movie_cursor = db["movie"].find({
                "telegram.origin_chat_id": int(origin_chat_id),
                "telegram.origin_msg_id": int(origin_msg_id),
            })
            for movie in await movie_cursor.to_list(None):
                before = len(movie.get("telegram", []))
                movie["telegram"] = [
                    q for q in movie.get("telegram", [])
                    if not (
                        not q.get("parts")
                        and
                        q.get("origin_chat_id") == int(origin_chat_id)
                        and q.get("origin_msg_id") == int(origin_msg_id)
                    )
                ]
                if len(movie["telegram"]) == before:
                    continue
                if movie["telegram"]:
                    movie["updated_on"] = datetime.utcnow()
                    await db["movie"].replace_one({"_id": movie["_id"]}, movie)
                else:
                    await db["movie"].delete_one({"_id": movie["_id"]})
                changed = True

            tv_cursor = db["tv"].find({
                "seasons.episodes.telegram.origin_chat_id": int(origin_chat_id),
                "seasons.episodes.telegram.origin_msg_id": int(origin_msg_id),
            })
            for tv in await tv_cursor.to_list(None):
                doc_changed = False
                new_seasons = []
                for season in tv.get("seasons", []):
                    new_episodes = []
                    for episode in season.get("episodes", []):
                        before = len(episode.get("telegram", []))
                        episode["telegram"] = [
                            q for q in episode.get("telegram", [])
                            if not (
                                not q.get("parts")
                                and
                                q.get("origin_chat_id") == int(origin_chat_id)
                                and q.get("origin_msg_id") == int(origin_msg_id)
                            )
                        ]
                        if len(episode["telegram"]) != before:
                            doc_changed = True
                        if episode.get("telegram"):
                            new_episodes.append(episode)
                    season["episodes"] = new_episodes
                    if season["episodes"]:
                        new_seasons.append(season)

                if not doc_changed:
                    continue
                tv["seasons"] = new_seasons
                if tv["seasons"]:
                    tv["updated_on"] = datetime.utcnow()
                    await db["tv"].replace_one({"_id": tv["_id"]}, tv)
                else:
                    await db["tv"].delete_one({"_id": tv["_id"]})
                changed = True

        return changed

    async def delete_movie_quality(self, tmdb_id: int, db_index: int, id: str) -> bool:
        db_key = f"storage_{db_index}"
        movie = await self.dbs[db_key]["movie"].find_one({"tmdb_id": tmdb_id})
        
        if not movie or "telegram" not in movie:
            return False

        for q in movie["telegram"]:
            if q.get("id") == id:
                self._queue_delete_telegram_source(q)
                break
        
        original_len = len(movie["telegram"])
        movie["telegram"] = [q for q in movie["telegram"] if q.get("id") != id]
        
        if len(movie["telegram"]) == original_len:
            return False
        
        movie['updated_on'] = datetime.utcnow()
        result = await self.dbs[db_key]["movie"].replace_one({"tmdb_id": tmdb_id}, movie)
        return result.modified_count > 0

    async def delete_tv_episode(self, tmdb_id: int, db_index: int, season_number: int, episode_number: int) -> bool:
        db_key = f"storage_{db_index}"
        tv = await self.dbs[db_key]["tv"].find_one({"tmdb_id": tmdb_id})
        
        if not tv or "seasons" not in tv:
            return False
        
        found = False
        for season in tv["seasons"]:
            if season.get("season_number") == season_number:
                for ep in season["episodes"]:
                    if ep.get("episode_number") == episode_number:
                        for quality in ep.get("telegram", []):
                            self._queue_delete_telegram_source(quality)
                        break
                
                original_len = len(season["episodes"])
                season["episodes"] = [ep for ep in season["episodes"] if ep.get("episode_number") != episode_number]
                found = original_len > len(season["episodes"])
                break
        
        if not found:
            return False
        
        tv['updated_on'] = datetime.utcnow()
        result = await self.dbs[db_key]["tv"].replace_one({"tmdb_id": tmdb_id}, tv)
        return result.modified_count > 0

    async def delete_tv_season(self, tmdb_id: int, db_index: int, season_number: int) -> bool:
        db_key = f"storage_{db_index}"
        tv = await self.dbs[db_key]["tv"].find_one({"tmdb_id": tmdb_id})
        
        if not tv or "seasons" not in tv:
            return False
        
        for season in tv["seasons"]:
            if season.get("season_number") == season_number:
                for episode in season.get("episodes", []):
                    for quality in episode.get("telegram", []):
                        self._queue_delete_telegram_source(quality)
                break
        
        original_len = len(tv["seasons"])
        tv["seasons"] = [s for s in tv["seasons"] if s.get("season_number") != season_number]
        
        if len(tv["seasons"]) == original_len:
            return False
        
        tv['updated_on'] = datetime.utcnow()
        result = await self.dbs[db_key]["tv"].replace_one({"tmdb_id": tmdb_id}, tv)
        return result.modified_count > 0

    async def delete_tv_quality(self, tmdb_id: int, db_index: int, season_number: int, episode_number: int, id: str) -> bool:
        db_key = f"storage_{db_index}"
        tv = await self.dbs[db_key]["tv"].find_one({"tmdb_id": tmdb_id})
        
        if not tv or "seasons" not in tv:
            return False
        
        found = False
        for season in tv["seasons"]:
            if season.get("season_number") == season_number:
                for episode in season["episodes"]:
                    if episode.get("episode_number") == episode_number and "telegram" in episode:
                        for q in episode["telegram"]:
                            if q.get("id") == id:
                                self._queue_delete_telegram_source(q)
                                break
                        
                        original_len = len(episode["telegram"])
                        episode["telegram"] = [q for q in episode["telegram"] if q.get("id") != id]
                        found = original_len > len(episode["telegram"])
                        break
        
        if not found:
            return False
        tv['updated_on'] = datetime.utcnow()
        result = await self.dbs[db_key]["tv"].replace_one({"tmdb_id": tmdb_id}, tv)
        return result.modified_count > 0

    def _apply_quality_flags(self, quality: dict, flags: dict, clear: bool = False) -> dict:
        allowed = {"hidden_from_stremio", "recommended", "quality_note", "flagged_duplicate"}
        for key in allowed:
            if clear:
                if key == "quality_note":
                    quality[key] = None
                else:
                    quality[key] = False
            elif key in flags:
                if key == "quality_note":
                    quality[key] = (flags.get(key) or None)
                else:
                    quality[key] = bool(flags.get(key))
        return quality

    async def update_quality_flags(
        self,
        media_type: str,
        tmdb_id: int,
        db_index: int,
        quality_id: str,
        flags: dict,
        season: Optional[int] = None,
        episode: Optional[int] = None,
        clear: bool = False,
    ) -> bool:
        db_key = f"storage_{int(db_index)}"
        collection = "movie" if media_type == "movie" else "tv"
        doc = await self.dbs[db_key][collection].find_one({"tmdb_id": int(tmdb_id)})
        if not doc:
            return False

        updated = False
        if media_type == "movie":
            for quality in doc.get("telegram", []):
                if quality.get("id") == quality_id:
                    self._apply_quality_flags(quality, flags, clear=clear)
                    updated = True
                    break
        else:
            for season_doc in doc.get("seasons", []):
                if season is not None and int(season_doc.get("season_number", 0) or 0) != int(season):
                    continue
                for ep_doc in season_doc.get("episodes", []):
                    if episode is not None and int(ep_doc.get("episode_number", 0) or 0) != int(episode):
                        continue
                    for quality in ep_doc.get("telegram", []):
                        if quality.get("id") == quality_id:
                            self._apply_quality_flags(quality, flags, clear=clear)
                            updated = True
                            break
                    if updated:
                        break
                if updated:
                    break

        if not updated:
            return False
        doc["updated_on"] = datetime.utcnow()
        result = await self.dbs[db_key][collection].replace_one({"_id": doc["_id"]}, doc)
        return result.modified_count > 0

    def _duplicate_key_for_quality(self, quality: dict) -> str:
        source_type = quality.get("source_type") or "telegram"
        if source_type == "torrent" and quality.get("info_hash"):
            return f"torrent:{str(quality.get('info_hash')).lower()}:{quality.get('file_idx')}"
        if quality.get("id"):
            return f"id:{quality.get('id')}"
        filename = (quality.get("filename") or quality.get("name") or "").strip().lower()
        size = quality.get("video_size") or quality.get("size") or ""
        return f"file:{filename}:{size}"

    def _duplicate_group(self, doc: dict, media_type: str, qualities: list, season: int | None = None, episode: int | None = None) -> Optional[dict]:
        if len(qualities or []) <= 1:
            return None
        buckets = {}
        for quality in qualities:
            buckets.setdefault(self._duplicate_key_for_quality(quality), []).append(quality)
        exact_duplicates = [items for items in buckets.values() if len(items) > 1]
        return {
            "media_type": media_type,
            "tmdb_id": doc.get("tmdb_id"),
            "db_index": doc.get("db_index"),
            "title": doc.get("title"),
            "season": season,
            "episode": episode,
            "quality_count": len(qualities),
            "exact_duplicate_count": sum(len(items) for items in exact_duplicates),
            "qualities": [
                {
                    "id": q.get("id"),
                    "quality": q.get("quality"),
                    "name": q.get("name"),
                    "size": q.get("size"),
                    "source_type": q.get("source_type", "telegram"),
                    "hidden_from_stremio": bool(q.get("hidden_from_stremio", False)),
                    "recommended": bool(q.get("recommended", False)),
                    "quality_note": q.get("quality_note"),
                    "flagged_duplicate": bool(q.get("flagged_duplicate", False)),
                }
                for q in qualities
            ],
        }

    async def get_duplicate_quality_groups(self, limit: int = 200) -> List[dict]:
        groups: List[dict] = []
        for db_index in range(1, len(self.dbs)):
            db_key = f"storage_{db_index}"
            for doc in await self.dbs[db_key]["movie"].find({"telegram.1": {"$exists": True}}).limit(limit).to_list(None):
                group = self._duplicate_group(doc, "movie", doc.get("telegram", []))
                if group:
                    groups.append(group)
            cursor = self.dbs[db_key]["tv"].find({})
            for doc in await cursor.limit(limit).to_list(None):
                for season_doc in doc.get("seasons", []):
                    for ep_doc in season_doc.get("episodes", []):
                        qualities = ep_doc.get("telegram", [])
                        group = self._duplicate_group(
                            doc,
                            "tv",
                            qualities,
                            season=int(season_doc.get("season_number", 0) or 0),
                            episode=int(ep_doc.get("episode_number", 0) or 0),
                        )
                        if group:
                            groups.append(group)
        return groups[:limit]

    async def purge_dead_links(self) -> dict:
        """Remove all quality entries flagged is_dead=True across storage DBs."""
        removed_movies = 0
        removed_tv = 0
        now = datetime.utcnow()
        for i in range(1, self.current_db_index + 1):
            db_store = self.dbs.get(f"storage_{i}")
            if db_store is None:
                continue
            async for movie in db_store["movie"].find({"telegram.is_dead": True}):
                orig = movie.get("telegram") or []
                kept = [q for q in orig if not q.get("is_dead")]
                diff = len(orig) - len(kept)
                if diff > 0:
                    removed_movies += diff
                    await db_store["movie"].update_one(
                        {"_id": movie["_id"]},
                        {"$set": {"telegram": kept, "updated_on": now}},
                    )
            async for tv in db_store["tv"].find({"seasons.episodes.telegram.is_dead": True}):
                seasons = tv.get("seasons") or []
                changed = 0
                for season in seasons:
                    for ep in season.get("episodes") or []:
                        orig = ep.get("telegram") or []
                        kept = [q for q in orig if not q.get("is_dead")]
                        diff = len(orig) - len(kept)
                        if diff > 0:
                            changed += diff
                            ep["telegram"] = kept
                if changed > 0:
                    removed_tv += changed
                    await db_store["tv"].update_one(
                        {"_id": tv["_id"]},
                        {"$set": {"seasons": seasons, "updated_on": now}},
                    )
        return {
            "removed_movie_links": removed_movies,
            "removed_tv_links": removed_tv,
            "total_removed": removed_movies + removed_tv,
        }


def _next_episode_quality_from_doc(tv_doc: dict, full_chat_id: int, msg_id: int) -> Optional[tuple]:
    """Pure walker: find the next episode after the one containing the given
    telegram file and return its best telegram quality as (chat_id, msg_id)
    with the FULL -100 chat id, or None. Unit-tested without Mongo."""
    short_chat = int(str(full_chat_id).replace("-100", ""))

    def _quality_matches(q: dict) -> bool:
        if q.get("origin_chat_id") == full_chat_id and q.get("origin_msg_id") == msg_id:
            return True
        parts = q.get("parts") or []
        if parts:
            p0 = parts[0] or {}
            try:
                if int(p0.get("chat_id", 0)) == short_chat and int(p0.get("msg_id", 0)) == msg_id:
                    return True
            except (TypeError, ValueError):
                pass
        return False

    seasons = sorted(tv_doc.get("seasons", []), key=lambda s: int(s.get("season_number", 0) or 0))
    for s_idx, season in enumerate(seasons):
        episodes = sorted(season.get("episodes", []), key=lambda e: int(e.get("episode_number", 0) or 0))
        current_pos = None
        for e_idx, episode in enumerate(episodes):
            if any(_quality_matches(q) for q in episode.get("telegram", [])):
                current_pos = e_idx
                break
        if current_pos is None:
            continue
        # Next episode in the same season, else first episode of the next season
        candidates = episodes[current_pos + 1:]
        if not candidates and s_idx + 1 < len(seasons):
            next_season_eps = sorted(
                seasons[s_idx + 1].get("episodes", []),
                key=lambda e: int(e.get("episode_number", 0) or 0),
            )
            candidates = next_season_eps
        for episode in candidates:
            got = _pick_telegram_quality(episode.get("telegram", []))
            if got:
                return got
        return None  # playing the last episode of the show
    return None


def _pick_telegram_quality(qualities: list) -> Optional[tuple]:
    """Pick the best telegram quality from an episode's list: recommended
    first, then first; returns (full_chat_id, msg_id) or None."""
    tg = [q for q in qualities if q.get("source_type", "telegram") == "telegram"]
    if not tg:
        return None
    ordered = sorted(tg, key=lambda q: 0 if q.get("recommended") else 1)
    for q in ordered:
        parts = q.get("parts") or []
        if parts:
            p0 = parts[0] or {}
            try:
                c = int(p0.get("chat_id", 0))
                m = int(p0.get("msg_id", 0))
                if c and m:
                    full = int(c) if str(c).startswith("-") else int(f"-100{c}")
                    return (full, m)
            except (TypeError, ValueError):
                continue
        else:
            oc = q.get("origin_chat_id")
            om = q.get("origin_msg_id")
            if oc and om:
                try:
                    return (int(oc), int(om))
                except (TypeError, ValueError):
                    continue
    return None


REGIONAL_AUDIO_CODES = {"ml", "ta", "hi", "te", "kn", "mr", "bn"}


def _quality_resolution_tier(quality: dict) -> str:
    text = f"{quality.get('quality') or ''} {quality.get('filename') or ''} {quality.get('name') or ''}".lower()
    if "2160" in text or "4k" in text or "uhd" in text:
        return "2160p"
    if "1080" in text or "fhd" in text:
        return "1080p"
    if "720" in text or "hd" in text:
        return "720p"
    if "480" in text or "sd" in text:
        return "480p"
    if "360" in text:
        return "360p"
    return "other"


def _quality_audio_slot(quality: dict) -> str:
    from Backend.helper.metadata_matcher import extract_languages_from_title

    langs: set[str] = set()
    media_info = quality.get("media_info")
    if isinstance(media_info, dict):
        raw_langs = media_info.get("audio_languages") or media_info.get("languages")
        if isinstance(raw_langs, (list, tuple, set)):
            for entry in raw_langs:
                code = str(entry or "").strip().lower()
                if code:
                    langs.add(code)
    if not langs:
        hint_text = " ".join(
            str(quality.get(field) or "")
            for field in ("filename", "name", "quality_note")
        )
        for code in extract_languages_from_title(hint_text):
            langs.add(code)
    if not langs:
        return "unknown"
    return "+".join(sorted(langs))


def _quality_dedupe_rank(quality: dict) -> tuple:
    source_type = str(quality.get("source_type") or "telegram").lower()
    source_priority = {
        "local_vps": 3,
        "telegram": 2,
        "torrent": 1,
    }.get(source_type, 0)
    size_bytes = 0
    for key in ("video_size", "file_size", "local_size"):
        val = quality.get(key)
        if val:
            try:
                size_bytes = int(val)
                break
            except (TypeError, ValueError):
                pass
    return (
        1 if quality.get("recommended") else 0,
        source_priority,
        1 if quality.get("video_hash") else 0,
        0 if quality.get("flagged_duplicate") else 1,
        size_bytes,
    )


def apply_audio_slot_dedupe(qualities: list[dict]) -> dict:
    """Non-destructive audio-slot-protected duplicate auto-hiding.

    Never deletes entries and never allows an English-only (or unknown-audio)
    stream to hide a regional-audio stream (``ml``, ``ta``, ``hi``, ``te``,
    ``kn``, ``mr``, ``bn``). Only strictly lower-ranked duplicates inside the
    exact same ``(resolution_tier, audio_slot)`` bucket are marked
    ``hidden_from_stremio=True`` and ``flagged_duplicate=True``.
    """
    buckets: dict[tuple[str, str], list[dict]] = {}
    for quality in qualities or []:
        if not isinstance(quality, dict):
            continue
        if quality.get("is_dead") or quality.get("hidden_from_stremio"):
            continue
        bucket_key = (_quality_resolution_tier(quality), _quality_audio_slot(quality))
        buckets.setdefault(bucket_key, []).append(quality)

    kept_ids: list[str] = []
    hidden_ids: list[str] = []
    bucket_report: dict[str, dict] = {}

    for (res_tier, audio_slot), items in buckets.items():
        if not items:
            continue
        ranked = sorted(items, key=_quality_dedupe_rank, reverse=True)
        best_rank = _quality_dedupe_rank(ranked[0])
        bucket_kept: list[str] = []
        bucket_hidden: list[str] = []

        for item in ranked:
            item_id = str(item.get("id") or item.get("filename") or item.get("name") or "")
            if _quality_dedupe_rank(item) < best_rank:
                item["hidden_from_stremio"] = True
                item["flagged_duplicate"] = True
                hidden_ids.append(item_id)
                bucket_hidden.append(item_id)
            else:
                kept_ids.append(item_id)
                bucket_kept.append(item_id)

        bucket_report[f"{res_tier}|{audio_slot}"] = {
            "kept_ids": bucket_kept,
            "hidden_ids": bucket_hidden,
        }

    return {
        "kept_ids": kept_ids,
        "hidden_ids": hidden_ids,
        "buckets": bucket_report,
        "total_hidden": len(hidden_ids),
    }

from datetime import datetime
from typing import List, Optional

from bson import ObjectId
from pymongo import DESCENDING

from Backend.helper.db.core import convert_objectid_to_str
from Backend.logger import LOGGER


class CatalogMixin:
    def _normalize_visibility(self, visibility: Optional[str], visible: Optional[bool] = None) -> str:
        if visibility in ("public", "tokens", "owner"):
            return visibility
        if visible is False:
            return "owner"
        return "public"

    def _catalog_with_visibility_defaults(self, catalog: Optional[dict]) -> Optional[dict]:
        if not catalog:
            return None
        visibility = self._normalize_visibility(catalog.get("visibility"), catalog.get("visible", True))
        catalog["visibility"] = visibility
        catalog["visible"] = visibility != "owner"
        catalog.setdefault("allowed_tokens", [])
        catalog.setdefault("exclusive", False)
        catalog.setdefault("searchable", False)
        for item in catalog.get("items") or []:
            item.setdefault("visibility", visibility)
            item.setdefault("allowed_tokens", catalog.get("allowed_tokens") or [])
        return catalog

    async def create_custom_catalog(
        self,
        name: str,
        visible: bool = True,
        visibility: Optional[str] = None,
        allowed_tokens: Optional[List[str]] = None,
        exclusive: bool = False,
        searchable: bool = False,
    ) -> Optional[str]:
        name = (name or "").strip()
        if not name:
            return None

        now = datetime.utcnow()
        final_visibility = self._normalize_visibility(visibility, visible)
        tokens = [str(t).strip() for t in (allowed_tokens or []) if str(t).strip()]
        exclusive = bool(exclusive) and final_visibility in ("tokens", "owner")
        result = await self.dbs["tracking"]["custom_catalogs"].insert_one({
            "name": name,
            "visible": final_visibility != "owner",
            "visibility": final_visibility,
            "allowed_tokens": tokens,
            "exclusive": exclusive,
            "searchable": bool(searchable) if exclusive else False,
            "auto": False,
            "auto_key": None,
            "items": [],
            "item_count": 0,
            "created_at": now,
            "updated_at": now,
        })
        return str(result.inserted_id)

    async def get_custom_catalogs(
        self,
        visible_only: bool = False,
        slim: bool = False,
        item_fields: Optional[tuple] = None,
    ) -> List[dict]:
        """List custom/auto catalogs.

        slim (upstream e6024b8): project each catalog's items down to the
        visibility triple only — the Nuvio builder and manifest never need the
        full item rows. item_fields (upstream 04d279c): replace items with a
        projected subset + item_count so admin list pages stop hauling every
        item document across the wire."""
        pipeline = [{"$match": {"visible": True} if visible_only else {}}, {"$sort": {"updated_at": DESCENDING}}]
        if slim:
            pipeline.append({"$addFields": {"items": {"$setUnion": [{"$map": {
                "input": {"$ifNull": ["$items", []]},
                "in": {"media_type": "$$this.media_type", "visibility": "$$this.visibility", "allowed_tokens": "$$this.allowed_tokens"},
            }}]}}})
        if item_fields is not None:
            pipeline.append({"$addFields": {"item_count": {"$size": {"$ifNull": ["$items", []]}}}})
            if item_fields:
                pipeline.append({"$addFields": {"items": {"$map": {
                    "input": {"$ifNull": ["$items", []]},
                    "in": {f: f"$$this.{f}" for f in item_fields},
                }}}})
            else:
                pipeline.append({"$project": {"items": 0}})
        catalogs = await (await self.dbs["tracking"]["custom_catalogs"].aggregate(pipeline)).to_list(None)
        return [convert_objectid_to_str(self._catalog_with_visibility_defaults(catalog)) for catalog in catalogs]

    async def get_custom_catalog(self, catalog_id: str) -> Optional[dict]:
        try:
            catalog = await self.dbs["tracking"]["custom_catalogs"].find_one({"_id": ObjectId(catalog_id)})
            return convert_objectid_to_str(self._catalog_with_visibility_defaults(catalog)) if catalog else None
        except Exception:
            return None

    async def update_custom_catalog(
        self,
        catalog_id: str,
        name: Optional[str] = None,
        visible: Optional[bool] = None,
        visibility: Optional[str] = None,
        allowed_tokens: Optional[List[str]] = None,
        exclusive: Optional[bool] = None,
        searchable: Optional[bool] = None,
    ) -> bool:
        update_data = {"updated_at": datetime.utcnow()}
        if name is not None:
            clean_name = name.strip()
            if clean_name:
                update_data["name"] = clean_name
        existing = await self.get_custom_catalog(catalog_id)
        if not existing:
            return False
        final_visibility = self._normalize_visibility(
            visibility if visibility is not None else existing.get("visibility"),
            visible if visible is not None else existing.get("visible", True),
        )
        if visible is not None or visibility is not None:
            update_data["visibility"] = final_visibility
            update_data["visible"] = final_visibility != "owner"
        tokens = [str(t).strip() for t in (allowed_tokens or []) if str(t).strip()]
        if allowed_tokens is not None:
            update_data["allowed_tokens"] = tokens
        if exclusive is not None:
            want_exclusive = bool(exclusive) and final_visibility in ("tokens", "owner") and not existing.get("auto")
            update_data["exclusive"] = want_exclusive
            update_data["searchable"] = bool(searchable) if want_exclusive else False
        elif searchable is not None:
            update_data["searchable"] = bool(searchable) if existing.get("exclusive") else False

        try:
            result = await self.dbs["tracking"]["custom_catalogs"].update_one(
                {"_id": ObjectId(catalog_id)},
                {"$set": update_data}
            )
            catalog = await self.get_custom_catalog(catalog_id)
            if catalog:
                items = catalog.get("items") or []
                if catalog.get("exclusive"):
                    await self._apply_exclusivity_to_docs(items, str(catalog_id), bool(catalog.get("searchable")))
                else:
                    await self._clear_exclusivity_for_catalog(str(catalog_id))
            return result.modified_count > 0
        except Exception:
            return False

    async def _apply_visibility_to_docs(self, items: List[dict], visibility: str, allowed_tokens: List[str]) -> None:
        for item in items or []:
            try:
                db_key = f"storage_{int(item.get('db_index'))}"
                collection = "tv" if item.get("media_type") in ("tv", "series") else "movie"
                await self.dbs[db_key][collection].update_one(
                    {"tmdb_id": int(item.get("tmdb_id"))},
                    {"$set": {"visibility": visibility, "allowed_tokens": list(allowed_tokens or [])}},
                )
            except Exception as e:
                LOGGER.error(f"_apply_visibility_to_docs failed: {e}")

    async def _apply_exclusivity_to_docs(self, items: List[dict], catalog_id: str, searchable: bool) -> None:
        for item in items or []:
            try:
                db_key = f"storage_{int(item.get('db_index'))}"
                collection = "tv" if item.get("media_type") in ("tv", "series") else "movie"
                await self.dbs[db_key][collection].update_one(
                    {"tmdb_id": int(item.get("tmdb_id"))},
                    {"$set": {"exclusive_catalog_id": catalog_id, "exclusive_searchable": bool(searchable)}},
                )
            except Exception as e:
                LOGGER.error(f"_apply_exclusivity_to_docs failed: {e}")

    async def _clear_exclusivity_for_catalog(self, catalog_id: str) -> None:
        for i in range(1, self.current_db_index + 1):
            for collection in ("movie", "tv"):
                await self.dbs[f"storage_{i}"][collection].update_many(
                    {"exclusive_catalog_id": catalog_id},
                    {"$unset": {"exclusive_catalog_id": "", "exclusive_searchable": ""}},
                )

    async def delete_custom_catalog(self, catalog_id: str) -> bool:
        try:
            catalog = await self.get_custom_catalog(catalog_id)
            result = await self.dbs["tracking"]["custom_catalogs"].delete_one({"_id": ObjectId(catalog_id)})
            if catalog:
                await self._clear_exclusivity_for_catalog(str(catalog_id))
                for item in catalog.get("items") or []:
                    await self._refresh_media_visibility_from_catalogs(
                        int(item.get("tmdb_id")),
                        int(item.get("db_index")),
                        item.get("media_type", "movie"),
                    )
            return result.deleted_count > 0
        except Exception:
            return False

    async def add_item_to_custom_catalog(
        self, catalog_id: str, tmdb_id: int, db_index: int, media_type: str
    ) -> bool:
        media_type = "tv" if media_type in ["tv", "series"] else "movie"
        item = {
            "tmdb_id": int(tmdb_id),
            "db_index": int(db_index),
            "media_type": media_type,
            "added_at": datetime.utcnow(),
        }
        try:
            catalog = await self.get_custom_catalog(catalog_id)
            media = await self.get_document(media_type, int(tmdb_id), int(db_index))
            if catalog:
                item["visibility"] = (media or {}).get("visibility") or "public"
                item["allowed_tokens"] = (media or {}).get("allowed_tokens") or []
            result = await self.dbs["tracking"]["custom_catalogs"].update_one(
                {
                    "_id": ObjectId(catalog_id),
                    "items": {
                        "$not": {
                            "$elemMatch": {
                                "tmdb_id": int(tmdb_id),
                                "db_index": int(db_index),
                                "media_type": media_type,
                            }
                        }
                    },
                },
                {
                    "$push": {"items": {"$each": [item], "$position": 0}},
                    "$set": {"updated_at": datetime.utcnow()},
                    "$inc": {"item_count": 1},
                }
            )
            if catalog:
                if catalog.get("exclusive"):
                    await self._apply_exclusivity_to_docs([item], str(catalog_id), bool(catalog.get("searchable")))
            return result.modified_count > 0
        except Exception:
            return False

    async def remove_item_from_custom_catalog(
        self, catalog_id: str, tmdb_id: int, db_index: int, media_type: str
    ) -> bool:
        media_type = "tv" if media_type in ["tv", "series"] else "movie"
        try:
            result = await self.dbs["tracking"]["custom_catalogs"].update_one(
                {
                    "_id": ObjectId(catalog_id),
                    "items": {
                        "$elemMatch": {
                            "tmdb_id": int(tmdb_id),
                            "db_index": int(db_index),
                            "media_type": media_type,
                        }
                    },
                },
                {
                    "$pull": {
                        "items": {
                            "tmdb_id": int(tmdb_id),
                            "db_index": int(db_index),
                            "media_type": media_type,
                        }
                    },
                    "$set": {"updated_at": datetime.utcnow()},
                    "$inc": {"item_count": -1},
                }
            )
            if result.modified_count > 0:
                await self._repair_custom_catalog_item_count(catalog_id)
                await self.clear_item_exclusive(int(tmdb_id), int(db_index), media_type)
                await self._refresh_media_visibility_from_catalogs(int(tmdb_id), int(db_index), media_type)
            return result.modified_count > 0
        except Exception:
            return False

    async def clear_item_exclusive(self, tmdb_id: int, db_index: int, media_type: str) -> None:
        try:
            db_key = f"storage_{int(db_index)}"
            collection = "tv" if media_type in ("tv", "series") else "movie"
            await self.dbs[db_key][collection].update_one(
                {"tmdb_id": int(tmdb_id)},
                {"$unset": {"exclusive_catalog_id": "", "exclusive_searchable": ""}},
            )
        except Exception:
            pass

    async def _refresh_media_visibility_from_catalogs(self, tmdb_id: int, db_index: int, media_type: str) -> None:
        """Refresh exclusivity only; title visibility is stored on the media document."""
        try:
            media_type = "tv" if media_type in ("tv", "series") else "movie"
            cursor = self.dbs["tracking"]["custom_catalogs"].find({
                "items": {
                    "$elemMatch": {
                        "tmdb_id": int(tmdb_id),
                        "db_index": int(db_index),
                        "media_type": media_type,
                    }
                }
            })
            catalogs = [self._catalog_with_visibility_defaults(c) async for c in cursor]
            exclusive = next((c for c in catalogs if c and c.get("exclusive")), None)
            if exclusive:
                await self._apply_exclusivity_to_docs(
                    [{"tmdb_id": int(tmdb_id), "db_index": int(db_index), "media_type": media_type}],
                    str(exclusive.get("_id")),
                    bool(exclusive.get("searchable")),
                )
        except Exception:
            pass

    async def get_media_visibility(self, tmdb_id: int, db_index: int, media_type: str) -> Optional[dict]:
        media_type = "tv" if media_type in ("tv", "series") else "movie"
        media = await self.get_document(media_type, int(tmdb_id), int(db_index))
        if not media:
            return None
        return {
            "tmdb_id": int(tmdb_id),
            "db_index": int(db_index),
            "media_type": media_type,
            "visibility": self._normalize_visibility(media.get("visibility")),
            "allowed_tokens": list(media.get("allowed_tokens") or []),
            "exclusive_catalog_id": media.get("exclusive_catalog_id"),
            "exclusive_searchable": bool(media.get("exclusive_searchable", False)),
        }

    async def set_media_visibility(
        self,
        tmdb_id: int,
        db_index: int,
        media_type: str,
        visibility: str,
        allowed_tokens: Optional[List[str]] = None,
    ) -> Optional[dict]:
        media_type = "tv" if media_type in ("tv", "series") else "movie"
        visibility = self._normalize_visibility(visibility)
        tokens = list(dict.fromkeys(
            str(token).strip() for token in (allowed_tokens or []) if str(token).strip()
        )) if visibility == "tokens" else []
        db_key = f"storage_{int(db_index)}"
        collection = self.dbs.get(db_key)
        if collection is None:
            return None
        result = await collection[media_type].update_one(
            {"tmdb_id": int(tmdb_id)},
            {"$set": {"visibility": visibility, "allowed_tokens": tokens}},
        )
        if not result.matched_count:
            return None

        now = datetime.utcnow()
        await self.dbs["tracking"]["custom_catalogs"].update_many(
            {
                "items": {
                    "$elemMatch": {
                        "tmdb_id": int(tmdb_id),
                        "db_index": int(db_index),
                        "media_type": media_type,
                    }
                }
            },
            {
                "$set": {
                    "items.$[item].visibility": visibility,
                    "items.$[item].allowed_tokens": tokens,
                    "updated_at": now,
                }
            },
            array_filters=[
                {
                    "item.tmdb_id": int(tmdb_id),
                    "item.db_index": int(db_index),
                    "item.media_type": media_type,
                }
            ],
        )
        return await self.get_media_visibility(tmdb_id, db_index, media_type)

    async def _repair_custom_catalog_item_count(self, catalog_id: str) -> None:
        try:
            catalog = await self.dbs["tracking"]["custom_catalogs"].find_one({"_id": ObjectId(catalog_id)})
            if catalog:
                count = len(catalog.get("items", []) or [])
                await self.dbs["tracking"]["custom_catalogs"].update_one(
                    {"_id": ObjectId(catalog_id)},
                    {"$set": {"item_count": count}},
                )
        except Exception:
            pass

    # -------------------------------
    # Admin catalog visibility + ordering (upstream v5.3.4)
    # -------------------------------
    async def get_catalog_order(self) -> List[str]:
        doc = await self.dbs["tracking"]["state"].find_one({"_id": "catalog_order"})
        return list((doc or {}).get("order", []))

    async def save_catalog_order(self, order: List[str]) -> bool:
        await self.dbs["tracking"]["state"].update_one(
            {"_id": "catalog_order"},
            {"$set": {"order": [str(x) for x in (order or [])]}},
            upsert=True,
        )
        return True

    async def get_hidden_catalogs(self) -> List[str]:
        doc = await self.dbs["tracking"]["state"].find_one({"_id": "catalog_hidden"})
        return list((doc or {}).get("keys", []))

    async def save_hidden_catalogs(self, keys: List[str]) -> None:
        await self.dbs["tracking"]["state"].update_one(
            {"_id": "catalog_hidden"},
            {"$set": {"keys": [str(x) for x in (keys or [])]}},
            upsert=True,
        )

    async def custom_catalog_contains_item(
        self, catalog_id: str, tmdb_id: int, db_index: int, media_type: str
    ) -> bool:
        media_type = "tv" if media_type in ["tv", "series"] else "movie"
        try:
            catalog = await self.dbs["tracking"]["custom_catalogs"].find_one({
                "_id": ObjectId(catalog_id),
                "items": {
                    "$elemMatch": {
                        "tmdb_id": int(tmdb_id),
                        "db_index": int(db_index),
                        "media_type": media_type,
                    }
                }
            })
            return bool(catalog)
        except Exception:
            return False

    async def get_custom_catalog_items(
        self, catalog_id: str, media_type: Optional[str] = None, page: int = 1, page_size: int = 24,
        search: Optional[str] = None,
    ) -> dict:
        catalog = await self.get_custom_catalog(catalog_id)
        if not catalog:
            return {"catalog": None, "items": [], "total_count": 0, "current_page": page, "total_pages": 0}

        db_media_type = None
        if media_type:
            db_media_type = "tv" if media_type in ["tv", "series"] else "movie"

        raw_items = catalog.get("items", []) or []
        if db_media_type:
            raw_items = [item for item in raw_items if item.get("media_type") == db_media_type]

        if search:
            # Stremio search bar (upstream 51d0775): match across ALL items of
            # this catalog by title, then paginate the matches — paging the
            # raw items first would miss matches on later pages.
            needle = (search or "").strip().lower()
            hydrated_all = await self.get_documents(raw_items)
            matched = [
                doc for doc in hydrated_all
                if needle in str(doc.get("title") or "").lower()
                or needle in str(doc.get("title_english") or "").lower()
                or needle in str(doc.get("original_title") or "").lower()
            ]
            total_count = len(matched)
            skip = (page - 1) * page_size
            hydrated_items = matched[skip:skip + page_size]
        else:
            total_count = len(raw_items)
            skip = (page - 1) * page_size
            selected_items = raw_items[skip:skip + page_size]
            hydrated_items = await self.get_documents(selected_items)

        total_pages = (total_count + page_size - 1) // page_size if total_count else 0
        return {
            "catalog": catalog,
            "items": hydrated_items,
            "total_count": total_count,
            "current_page": page,
            "total_pages": total_pages,
        }

    async def update_custom_catalog_item_reference(
        self,
        media_type: str,
        old_tmdb_id: int,
        new_tmdb_id: int,
        db_index: int,
    ) -> None:
        media_type = "tv" if media_type in ["tv", "series"] else "movie"
        if int(old_tmdb_id) == int(new_tmdb_id):
            return
        now = datetime.utcnow()
        await self.dbs["tracking"]["custom_catalogs"].update_many(
            {
                "items": {
                    "$elemMatch": {
                        "tmdb_id": int(old_tmdb_id),
                        "db_index": int(db_index),
                        "media_type": media_type,
                    }
                }
            },
            {
                "$set": {
                    "items.$[item].tmdb_id": int(new_tmdb_id),
                    "items.$[item].added_at": now,
                    "updated_at": now,
                }
            },
            array_filters=[
                {
                    "item.tmdb_id": int(old_tmdb_id),
                    "item.db_index": int(db_index),
                    "item.media_type": media_type,
                }
            ],
        )


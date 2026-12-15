import secrets
import string
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from pymongo import DESCENDING, ReturnDocument

from Backend.config import Telegram
from Backend.helper.beta_access import default_token_limits, is_exempt_token
from Backend.helper.db.core import convert_objectid_to_str
from Backend.logger import LOGGER


class TokenMixin:
    async def add_api_token(
        self,
        name: str,
        daily_limit_gb: float = None,
        monthly_limit_gb: float = None,
        user_id: int = None,
        subscription_exempt: bool = False,
        expires_at: datetime | None = None,
    ) -> dict:
        # If a user_id is provided, return existing token if already created
        if user_id:
            existing = await self.dbs["tracking"]["api_tokens"].find_one({"user_id": user_id})
            if existing:
                return convert_objectid_to_str(existing)

        alphabet = string.ascii_letters + string.digits
        token = ''.join(secrets.choice(alphabet) for _ in range(32))
        default_daily, default_monthly, default_active = default_token_limits()
        daily_limit_gb = default_daily if daily_limit_gb is None else daily_limit_gb
        monthly_limit_gb = default_monthly if monthly_limit_gb is None else monthly_limit_gb
        
        token_doc = {
            "name": name,
            "token": token,
            "user_id": user_id,
            "is_admin": self._is_owner(user_id),
            "subscription_exempt": bool(subscription_exempt),
            "expires_at": expires_at,
            "created_at": datetime.utcnow(),
            "limits": {
                "daily_limit_gb": daily_limit_gb if daily_limit_gb else 0,
                "monthly_limit_gb": monthly_limit_gb if monthly_limit_gb else 0,
                "max_active_streams": default_active,
            },
            "usage": {
                "total_bytes": 0,
                "daily": {"date": datetime.now(timezone.utc).strftime("%Y-%m-%d"), "bytes": 0},
                "monthly": {"month": datetime.now(timezone.utc).strftime("%Y-%m"), "bytes": 0}
            }
        }
        
        await self.dbs["tracking"]["api_tokens"].insert_one(token_doc)
        return convert_objectid_to_str(token_doc)

    async def get_api_token(self, token: str) -> Optional[dict]:
        doc = await self.dbs["tracking"]["api_tokens"].find_one({"token": token})
        return convert_objectid_to_str(doc) if doc else None

    async def get_token_config(self, token: str) -> dict:
        doc = await self.dbs["tracking"]["api_tokens"].find_one({"token": token}, {"config": 1})
        return dict((doc or {}).get("config") or {})

    async def set_token_config(self, token: str, config: dict) -> bool:
        result = await self.dbs["tracking"]["api_tokens"].update_one(
            {"token": token},
            {"$set": {"config": dict(config or {})}},
        )
        return bool(result.matched_count)

    async def get_token_trakt(self, token: str) -> Optional[dict]:
        doc = await self.dbs["tracking"]["api_tokens"].find_one({"token": token}, {"trakt": 1})
        trakt = (doc or {}).get("trakt")
        return dict(trakt) if isinstance(trakt, dict) and trakt else None

    async def set_token_trakt(self, token: str, trakt_data: dict) -> bool:
        result = await self.dbs["tracking"]["api_tokens"].update_one(
            {"token": token},
            {"$set": {"trakt": dict(trakt_data or {})}},
        )
        return bool(result.matched_count)

    async def clear_token_trakt(self, token: str) -> bool:
        result = await self.dbs["tracking"]["api_tokens"].update_one(
            {"token": token},
            {"$unset": {"trakt": ""}},
        )
        return bool(result.matched_count)

    async def get_api_token_by_user(self, user_id: int) -> Optional[dict]:
        doc = await self.dbs["tracking"]["api_tokens"].find_one({"user_id": int(user_id)})
        return convert_objectid_to_str(doc) if doc else None

    async def get_all_api_tokens(self) -> List[dict]:
        cursor = self.dbs["tracking"]["api_tokens"].find().sort("created_at", DESCENDING)
        tokens = await cursor.to_list(None)
        return [convert_objectid_to_str(token) for token in tokens]

    async def revoke_api_token(self, token: str) -> bool:
        result = await self.dbs["tracking"]["api_tokens"].delete_one({"token": token})
        if result.deleted_count > 0:
            # cascade: revoked tokens must not linger as ghost activity rows
            try:
                await self.dbs["tracking"]["user_activity"].delete_one({"_id": token})
            except Exception:
                pass
        return result.deleted_count > 0

    @staticmethod
    def _is_owner(user_id) -> bool:
        try:
            return user_id is not None and int(user_id) == int(Telegram.OWNER_ID)
        except (TypeError, ValueError):
            return False

    async def set_token_lifetime(self, token: str, exempt: bool) -> bool:
        update = {"subscription_exempt": bool(exempt)}
        if exempt:
            update["expires_at"] = None
        result = await self.dbs["tracking"]["api_tokens"].update_one(
            {"token": token},
            {"$set": update},
        )
        return bool(result.matched_count)

    async def update_token_expiry(self, token: str, action: str, days: int) -> Optional[dict]:
        document = await self.dbs["tracking"]["api_tokens"].find_one({"token": token})
        if not document:
            return None
        action = str(action or "set").lower()
        days = max(0, int(days or 0))
        now = datetime.utcnow()
        current = document.get("expires_at")
        if action == "set":
            new_expiry = now + timedelta(days=days) if days else None
        elif action == "extend":
            if not days:
                return None
            base = current if current and current > now else now
            new_expiry = base + timedelta(days=days)
        elif action == "reduce":
            if not days:
                return None
            base = current if current else now
            new_expiry = max(now, base - timedelta(days=days))
        else:
            return None
        await self.dbs["tracking"]["api_tokens"].update_one(
            {"token": token},
            {"$set": {
                "expires_at": new_expiry,
                "subscription_exempt": new_expiry is None,
            }},
        )
        return await self.get_api_token(token)

    async def grant_lifetime_to_unlinked(self) -> int:
        result = await self.dbs["tracking"]["api_tokens"].update_many(
            {"$or": [{"user_id": None}, {"user_id": {"$exists": False}}]},
            {"$set": {"subscription_exempt": True, "expires_at": None}},
        )
        return int(result.modified_count)

    async def count_uncovered_tokens(self) -> dict:
        now = datetime.utcnow()
        uncovered = []
        tokens = await self.get_all_api_tokens()
        for token_doc in tokens:
            if is_exempt_token(token_doc) or token_doc.get("is_admin") or token_doc.get("subscription_exempt"):
                continue
            expiry = token_doc.get("expires_at")
            if expiry and expiry > now:
                continue
            user_id = token_doc.get("user_id")
            user = await self.get_user(int(user_id)) if user_id else None
            subscription_expiry = user.get("subscription_expiry") if user else None
            if (
                user
                and user.get("subscription_status") == "active"
                and subscription_expiry
                and subscription_expiry > now
            ):
                continue
            uncovered.append({
                "name": token_doc.get("name") or "Unnamed",
                "user_id": user_id,
                "token_prefix": str(token_doc.get("token") or "")[:8],
            })
        return {"total": len(tokens), "uncovered": uncovered}

    async def update_token_name(self, token: str, name: str) -> bool:
        result = await self.dbs["tracking"]["api_tokens"].update_one(
            {"token": token},
            {"$set": {"name": str(name).strip()}},
        )
        return bool(result.matched_count)

    async def link_token_user(self, token: str, user_id: int) -> bool:
        """Link an existing token to a Telegram user_id."""
        existing = await self.dbs["tracking"]["api_tokens"].find_one({
            "user_id": int(user_id),
            "token": {"$ne": token},
        })
        if existing:
            return False
        result = await self.dbs["tracking"]["api_tokens"].update_one(
            {"token": token},
            {"$set": {"user_id": int(user_id), "is_admin": self._is_owner(user_id)}}
        )
        return bool(result.matched_count)

    async def update_token_usage(self, token: str, bytes_delta: int):
        today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        month_str = datetime.now(timezone.utc).strftime("%Y-%m")
        
        token_doc = await self.dbs["tracking"]["api_tokens"].find_one({"token": token})
        if not token_doc:
             return

        current_daily = token_doc.get("usage", {}).get("daily", {})
        if current_daily.get("date") != today_str:
            await self.dbs["tracking"]["api_tokens"].update_one(
                {"token": token},
                {"$set": {"usage.daily": {"date": today_str, "bytes": 0}}}
            )

        current_monthly = token_doc.get("usage", {}).get("monthly", {})
        if current_monthly.get("month") != month_str:
            await self.dbs["tracking"]["api_tokens"].update_one(
                {"token": token},
                {"$set": {"usage.monthly": {"month": month_str, "bytes": 0}}}
            )

        await self.dbs["tracking"]["api_tokens"].update_one(
            {"token": token},
            {
                "$inc": {
                    "usage.total_bytes": bytes_delta,
                    "usage.daily.bytes": bytes_delta,
                    "usage.monthly.bytes": bytes_delta
                }
            }
        )

    # -------------------------------
    # Watch Link Request Methods
    # -------------------------------

    async def create_watch_link_request(self, payload: dict, ttl_days: int = 7) -> str:
        """Create a short callback lookup for channel watch buttons."""
        col = self.dbs["tracking"]["watch_link_requests"]
        now = datetime.utcnow()
        expires_at = now + timedelta(days=int(ttl_days or 7))
        try:
            await col.create_index("expires_at", expireAfterSeconds=0)
            await col.create_index([("clicked_at", DESCENDING)])
            await col.delete_many({"expires_at": {"$lt": now}})
        except Exception as e:
            LOGGER.debug(f"Watch link index/cleanup skipped: {e}")

        for _ in range(5):
            request_id = secrets.token_urlsafe(6)
            doc = {
                "_id": request_id,
                "stremio_link": payload.get("stremio_link"),
                "nuvio_link": payload.get("nuvio_link"),
                "media_title": payload.get("media_title"),
                "media_type": payload.get("media_type"),
                "imdb_id": payload.get("imdb_id"),
                "tmdb_id": payload.get("tmdb_id"),
                "season_number": payload.get("season_number"),
                "episode_number": payload.get("episode_number"),
                "source_type": payload.get("source_type"),
                "origin_chat_id": payload.get("origin_chat_id"),
                "origin_msg_id": payload.get("origin_msg_id"),
                "created_at": now,
                "expires_at": expires_at,
                "click_count": 0,
                "platform_click_counts": {"stremio": 0, "nuvio": 0},
                "platform_delivery": {},
            }
            try:
                await col.insert_one(doc)
                return request_id
            except Exception as e:
                if "duplicate" not in str(e).lower():
                    raise
        raise RuntimeError("Could not create unique watch link request id")

    async def get_watch_link_request(self, request_id: str) -> Optional[dict]:
        doc = await self.dbs["tracking"]["watch_link_requests"].find_one({"_id": str(request_id)})
        return convert_objectid_to_str(doc) if doc else None

    async def mark_watch_link_requested(
        self,
        request_id: str,
        requester: dict,
        platform: str = "stremio",
    ) -> Optional[dict]:
        platform = str(platform or "stremio").strip().lower()
        if platform not in {"stremio", "nuvio"}:
            raise ValueError("Unsupported watch platform")
        now = datetime.utcnow()
        update = {
            "$set": {
                "requester_user_id": requester.get("user_id"),
                "requester_first_name": requester.get("first_name"),
                "requester_last_name": requester.get("last_name"),
                "requester_username": requester.get("username"),
                "requester_name": requester.get("name"),
                "clicked_at": now,
                "last_platform": platform,
                "last_delivery_status": "pending",
                f"platform_delivery.{platform}.status": "pending",
                f"platform_delivery.{platform}.requested_at": now,
            },
            "$inc": {
                "click_count": 1,
                f"platform_click_counts.{platform}": 1,
            },
        }
        doc = await self.dbs["tracking"]["watch_link_requests"].find_one_and_update(
            {"_id": str(request_id), "expires_at": {"$gt": now}},
            update,
            return_document=ReturnDocument.AFTER,
        )
        return convert_objectid_to_str(doc) if doc else None

    async def mark_watch_link_delivery(
        self,
        request_id: str,
        status: str,
        error: str | None = None,
        platform: str = "stremio",
    ) -> None:
        platform = str(platform or "stremio").strip().lower()
        if platform not in {"stremio", "nuvio"}:
            raise ValueError("Unsupported watch platform")
        now = datetime.utcnow()
        update = {
            "$set": {
                "last_platform": platform,
                "last_delivery_status": status,
                "last_delivery_at": now,
                f"platform_delivery.{platform}.status": status,
                f"platform_delivery.{platform}.updated_at": now,
            }
        }
        if error:
            update["$set"]["last_delivery_error"] = str(error)[:240]
            update["$set"][f"platform_delivery.{platform}.error"] = str(error)[:240]
        else:
            update["$unset"] = {
                "last_delivery_error": "",
                f"platform_delivery.{platform}.error": "",
            }
        await self.dbs["tracking"]["watch_link_requests"].update_one({"_id": str(request_id)}, update)

    async def get_recent_watch_link_requests(self, limit: int = 20) -> List[dict]:
        cursor = self.dbs["tracking"]["watch_link_requests"].find(
            {"clicked_at": {"$exists": True}},
            {
                "_id": 1,
                "media_title": 1,
                "media_type": 1,
                "imdb_id": 1,
                "tmdb_id": 1,
                "season_number": 1,
                "episode_number": 1,
                "source_type": 1,
                "origin_chat_id": 1,
                "origin_msg_id": 1,
                "requester_user_id": 1,
                "requester_name": 1,
                "requester_username": 1,
                "clicked_at": 1,
                "click_count": 1,
                "last_platform": 1,
                "platform_click_counts": 1,
                "last_delivery_status": 1,
                "last_delivery_error": 1,
            },
        ).sort("clicked_at", DESCENDING).limit(int(limit or 20))
        docs = await cursor.to_list(None)
        for doc in docs:
            doc["request_id"] = str(doc.pop("_id"))
            for key in ("clicked_at",):
                if doc.get(key):
                    doc[key] = doc[key].isoformat()
        return [convert_objectid_to_str(doc) for doc in docs]

    async def update_api_token_limits(self, token: str, daily_limit_gb: float, monthly_limit_gb: float, max_active_streams: int = None) -> bool:
        existing = await self.dbs["tracking"]["api_tokens"].find_one({"token": token}) or {}
        existing_limits = existing.get("limits") or {}
        _, _, default_active = default_token_limits()
        try:
            parsed_active = int(max_active_streams) if max_active_streams is not None else None
        except (TypeError, ValueError):
            parsed_active = None
        result = await self.dbs["tracking"]["api_tokens"].update_one(
            {"token": token},
            {"$set": {
                "limits": {
                    "daily_limit_gb": daily_limit_gb if daily_limit_gb else 0,
                    "monthly_limit_gb": monthly_limit_gb if monthly_limit_gb else 0,
                    "max_active_streams": (
                        parsed_active
                        if parsed_active is not None and parsed_active > 0
                        else int(existing_limits.get("max_active_streams") or default_active)
                    ),
                }
            }}
        )
        return result.modified_count > 0

    async def create_invite_code(
        self,
        name_prefix: str = "Invite",
        max_uses: int = 1,
        expires_in_days: int = 7,
        daily_limit_gb: Optional[float] = None,
        monthly_limit_gb: Optional[float] = None,
        subscription_exempt: bool = False,
        created_by: str = "admin",
    ) -> dict:
        """Create a shareable invite code in tracking['invite_codes']."""
        code = secrets.token_urlsafe(8).replace("-", "").replace("_", "")[:12]
        now = datetime.utcnow()
        expires_at = (now + timedelta(days=max(1, int(expires_in_days)))) if expires_in_days else None
        doc = {
            "code": code,
            "name_prefix": str(name_prefix or "Invite").strip()[:40],
            "max_uses": max(1, int(max_uses or 1)),
            "uses": 0,
            "revoked": False,
            "expires_at": expires_at,
            "created_at": now,
            "created_by": created_by,
            "daily_limit_gb": daily_limit_gb,
            "monthly_limit_gb": monthly_limit_gb,
            "subscription_exempt": bool(subscription_exempt),
            "claimed_tokens": [],
        }
        await self.dbs["tracking"]["invite_codes"].insert_one(doc)
        return convert_objectid_to_str(doc)

    async def claim_invite_code(self, code: str, viewer_name: str = "") -> Optional[dict]:
        """Atomically claim an invite code and mint a new personal API token."""
        clean_code = str(code or "").strip()
        if not clean_code:
            return None
        now = datetime.utcnow()
        invite = await self.dbs["tracking"]["invite_codes"].find_one_and_update(
            {
                "code": clean_code,
                "revoked": {"$ne": True},
                "$and": [
                    {"$or": [{"expires_at": None}, {"expires_at": {"$gt": now}}]},
                    {"$expr": {"$lt": ["$uses", "$max_uses"]}},
                ],
            },
            {"$inc": {"uses": 1}, "$set": {"last_claimed_at": now}},
            return_document=True,
        )
        if not invite:
            return None

        label = (viewer_name or invite.get("name_prefix") or "Viewer").strip()[:60]
        token_doc = await self.add_api_token(
            name=label,
            daily_limit_gb=invite.get("daily_limit_gb"),
            monthly_limit_gb=invite.get("monthly_limit_gb"),
            user_id=None,
            subscription_exempt=bool(invite.get("subscription_exempt", False)),
        )
        try:
            await self.dbs["tracking"]["invite_codes"].update_one(
                {"_id": invite["_id"]},
                {"$push": {"claimed_tokens": token_doc["token"]}},
            )
        except Exception:
            pass
        return {"invite": convert_objectid_to_str(invite), "token": token_doc}

    async def list_invite_codes(self, limit: int = 100) -> List[dict]:
        cursor = (
            self.dbs["tracking"]["invite_codes"]
            .find()
            .sort("created_at", DESCENDING)
            .limit(max(1, int(limit or 100)))
        )
        docs = await cursor.to_list(None)
        return [convert_objectid_to_str(d) for d in docs]

    async def revoke_invite_code(self, code: str) -> bool:
        clean_code = str(code or "").strip()
        if not clean_code:
            return False
        res = await self.dbs["tracking"]["invite_codes"].update_one(
            {"code": clean_code},
            {"$set": {"revoked": True, "revoked_at": datetime.utcnow()}},
        )
        return bool(res.matched_count)

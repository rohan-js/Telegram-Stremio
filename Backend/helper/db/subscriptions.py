from datetime import datetime, timedelta
from typing import List, Optional

from bson import ObjectId
from pymongo import ASCENDING, DESCENDING

from Backend.helper.db.core import convert_objectid_to_str


class SubscriptionMixin:
    async def get_user(self, user_id: int) -> Optional[dict]:
        return await self.dbs["tracking"]["users"].find_one({"_id": user_id})

    async def update_user_interaction(self, user_id: int, first_name: str, username: str):
        await self.dbs["tracking"]["users"].update_one(
            {"_id": user_id},
            {"$set": {"first_name": first_name, "username": username, "last_interaction": datetime.utcnow()}},
            upsert=True
        )

    async def accept_terms(self, user_id: int, terms: dict, first_name: str = None, username: str = None):
        update = {
            "terms": terms,
            "last_interaction": datetime.utcnow(),
        }
        if first_name is not None:
            update["first_name"] = first_name
        if username is not None:
            update["username"] = username
        await self.dbs["tracking"]["users"].update_one(
            {"_id": int(user_id)},
            {"$set": update},
            upsert=True,
        )

    async def set_pending_payment(self, user_id: int, plan_duration: int, msg_id: int, price=0, admin_messages: list = None):
        now = datetime.utcnow()
        update_data = {
            "pending_payment": {
                "duration": plan_duration,
                "price": price,
                "msg_id": msg_id,
                "date": now,
                "expires_at": now + timedelta(hours=24),
            }
        }
        if admin_messages is not None:
            update_data["pending_payment"]["admin_messages"] = admin_messages
        await self.dbs["tracking"]["users"].update_one(
            {"_id": user_id},
            {"$set": update_data},
            upsert=True
        )

    async def approve_payment(self, user_id: int, approved_by: int = None) -> Optional[dict]:
        user = await self.get_user(user_id)
        if not user or "pending_payment" not in user:
            return None

        pending = user["pending_payment"]
        duration = pending["duration"]
        
        # Calculate new expiry
        current_expiry = user.get("subscription_expiry")
        now = datetime.utcnow()
        if current_expiry and current_expiry > now:
            from datetime import timedelta
            new_expiry = current_expiry + timedelta(days=duration)
        else:
            from datetime import timedelta
            new_expiry = now + timedelta(days=duration)

        await self.dbs["tracking"]["users"].update_one(
            {"_id": user_id},
            {
                "$set": {
                    "subscription_expiry": new_expiry,
                    "subscription_status": "active",
                    "last_payment_approved_at": now,
                    "last_payment_approved_by": approved_by,
                },
                "$unset": {"pending_payment": ""}
            }
        )
        await self.dbs["tracking"]["payment_audit"].insert_one(
            {
                "user_id": int(user_id),
                "action": "approved",
                "duration": duration,
                "price": pending.get("price", 0),
                "approved_by": approved_by,
                "created_at": now,
                "new_expiry": new_expiry,
            }
        )
        return await self.get_user(user_id)

    async def reject_payment(self, user_id: int, rejected_by: int = None, reason: str = None) -> bool:
        user = await self.get_user(user_id)
        pending = (user or {}).get("pending_payment") or {}
        now = datetime.utcnow()
        result = await self.dbs["tracking"]["users"].update_one(
            {"_id": user_id},
            {
                "$set": {
                    "last_payment_rejected_at": now,
                    "last_payment_rejected_by": rejected_by,
                    "last_payment_rejected_reason": reason or "",
                },
                "$unset": {"pending_payment": ""},
            }
        )
        if result.modified_count > 0:
            await self.dbs["tracking"]["payment_audit"].insert_one(
                {
                    "user_id": int(user_id),
                    "action": "rejected",
                    "duration": pending.get("duration"),
                    "price": pending.get("price", 0),
                    "rejected_by": rejected_by,
                    "reason": reason or "",
                    "created_at": now,
                }
            )
        return result.modified_count > 0

    async def expire_pending_payments(self) -> int:
        now = datetime.utcnow()
        cursor = self.dbs["tracking"]["users"].find(
            {"pending_payment.expires_at": {"$lt": now}},
            {"_id": 1, "pending_payment": 1},
        )
        expired = await cursor.to_list(None)
        if not expired:
            return 0
        result = await self.dbs["tracking"]["users"].update_many(
            {"pending_payment.expires_at": {"$lt": now}},
            {
                "$set": {"last_payment_expired_at": now},
                "$unset": {"pending_payment": ""},
            },
        )
        if expired:
            await self.dbs["tracking"]["payment_audit"].insert_many(
                [
                    {
                        "user_id": int(item["_id"]),
                        "action": "expired",
                        "duration": (item.get("pending_payment") or {}).get("duration"),
                        "price": (item.get("pending_payment") or {}).get("price", 0),
                        "created_at": now,
                    }
                    for item in expired
                ]
            )
        return int(result.modified_count or 0)

    async def get_expired_users(self) -> List[dict]:
        cursor = self.dbs["tracking"]["users"].find({
            "subscription_expiry": {"$lt": datetime.utcnow()},
            "subscription_status": "active"
        })
        return await cursor.to_list(None)

    async def mark_user_expired(self, user_id: int):
        await self.dbs["tracking"]["users"].update_one(
            {"_id": user_id},
            {"$set": {"subscription_status": "expired"}}
        )

    async def get_expiring_users(self, hours: int = 24) -> List[dict]:
        from datetime import timedelta
        now = datetime.utcnow()
        target_time = now + timedelta(hours=hours)
        cursor = self.dbs["tracking"]["users"].find({
            "subscription_expiry": {"$gt": now, "$lte": target_time},
            "reminder_sent": {"$ne": True},
            "subscription_status": "active"
        })
        return await cursor.to_list(None)
        
    async def mark_reminder_sent(self, user_id: int):
         await self.dbs["tracking"]["users"].update_one(
            {"_id": user_id},
            {"$set": {"reminder_sent": True}}
        )

    # -------------------------------
    # Admin Subscription Management
    # -------------------------------
    async def get_subscription_plans(self) -> List[dict]:
        cursor = self.dbs["tracking"]["sub_plans"].find().sort("days", ASCENDING)
        plans = await cursor.to_list(None)
        return [convert_objectid_to_str(plan) for plan in plans]

    async def add_subscription_plan(self, days: int, price: float) -> Optional[str]:
        result = await self.dbs["tracking"]["sub_plans"].insert_one({
            "days": days,
            "price": price,
            "created_at": datetime.utcnow()
        })
        return str(result.inserted_id)

    async def update_subscription_plan(self, plan_id: str, days: int, price: float) -> bool:
        try:
            result = await self.dbs["tracking"]["sub_plans"].update_one(
                {"_id": ObjectId(plan_id)},
                {"$set": {"days": days, "price": price, "updated_at": datetime.utcnow()}}
            )
            return result.modified_count > 0
        except Exception:
            return False

    async def delete_subscription_plan(self, plan_id: str) -> bool:
        try:
            result = await self.dbs["tracking"]["sub_plans"].delete_one({"_id": ObjectId(plan_id)})
            return result.deleted_count > 0
        except Exception:
            return False

    async def get_all_subscribers(self) -> List[dict]:
        cursor = self.dbs["tracking"]["users"].find({
            "subscription_status": {"$in": ["active", "expired"]}
        }).sort("subscription_expiry", DESCENDING)
        users = await cursor.to_list(None)
        return [convert_objectid_to_str(u) for u in users]

    async def manage_subscriber(self, user_id: int, action: str, days: int = 0) -> bool:
        user = await self.get_user(user_id)
        if not user:
            return False
            
        now = datetime.utcnow()
        if action == "extend" or action == "reduce":
            from datetime import timedelta
            current_expiry = user.get("subscription_expiry")
            
            if action == "extend":
                if current_expiry and current_expiry > now:
                    new_expiry = current_expiry + timedelta(days=days)
                else:
                    new_expiry = now + timedelta(days=days)
            else: # reduce
                if current_expiry:
                    new_expiry = current_expiry - timedelta(days=days)
                    if new_expiry < now:
                        new_expiry = now # Just expire them
                else:
                    new_expiry = now # Already expired or none
            
            status = "active" if new_expiry > now else "expired"
            
            result = await self.dbs["tracking"]["users"].update_one(
                {"_id": user_id},
                {"$set": {"subscription_expiry": new_expiry, "subscription_status": status}}
            )
            return result.modified_count > 0
            
        elif action == "delete":
            result = await self.dbs["tracking"]["users"].update_one(
                {"_id": user_id},
                {"$unset": {"subscription_expiry": "", "subscription_status": ""}}
            )
            return result.modified_count > 0
            
        return False

    async def assign_subscription(self, user_id: int, days: int) -> dict:
        """Upsert a subscription for any user_id, creating a record if it doesn't exist."""
        from datetime import timedelta
        now = datetime.utcnow()

        user = await self.get_user(user_id)
        if user:
            current_expiry = user.get("subscription_expiry")
            if current_expiry and current_expiry > now:
                new_expiry = current_expiry + timedelta(days=days)
            else:
                new_expiry = now + timedelta(days=days)
        else:
            new_expiry = now + timedelta(days=days)

        await self.dbs["tracking"]["users"].update_one(
            {"_id": user_id},
            {
                "$set": {
                    "subscription_expiry": new_expiry,
                    "subscription_status": "active",
                },
                "$setOnInsert": {
                    "_id": user_id,
                    "first_name": f"User {user_id}",
                    "username": None,
                    "created_at": now,
                }
            },
            upsert=True
        )
        return {
            "user_id": user_id,
            "subscription_expiry": new_expiry.isoformat(),
            "subscription_status": "active",
            "days_assigned": days,
        }

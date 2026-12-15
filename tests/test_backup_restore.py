import gzip
import json
import os
import tempfile
import unittest
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from bson import ObjectId

from Backend.helper import backup as backup_mod
from Backend.helper import production_ops
from Backend.helper.encrypt import encode_string


class _DeleteResult:
    def __init__(self, deleted_count: int):
        self.deleted_count = deleted_count


class _Cursor:
    def __init__(self, documents):
        self._documents = list(documents)
        self._iter = iter(self._documents)

    def __aiter__(self):
        self._iter = iter(self._documents)
        return self

    async def __anext__(self):
        try:
            return next(self._iter)
        except StopIteration as exc:
            raise StopAsyncIteration from exc

    async def to_list(self, length=None):
        if length is None:
            return list(self._documents)
        return list(self._documents[:length])


def _matches(doc: dict, query: dict) -> bool:
    if not query:
        return True
    for key, cond in query.items():
        val = doc.get(key)
        if isinstance(cond, dict):
            if "$in" in cond and val not in cond["$in"]:
                return False
            if "$lt" in cond:
                if val is None or not (val < cond["$lt"]):
                    return False
        else:
            if val != cond:
                return False
    return True


def _apply_projection(doc: dict, projection: dict | None) -> dict:
    if not projection:
        return deepcopy(doc)
    include_keys = [k for k, v in projection.items() if v]
    if not include_keys:
        out = deepcopy(doc)
        for k, v in projection.items():
            if not v:
                out.pop(k, None)
        return out
    out = {}
    if projection.get("_id", 1):
        if "_id" in doc:
            out["_id"] = deepcopy(doc["_id"])
    for key in include_keys:
        if key == "_id":
            continue
        top = key.split(".", 1)[0]
        if top in doc:
            out[top] = deepcopy(doc[top])
    return out


class _Collection:
    def __init__(self, documents=None):
        self.documents = [deepcopy(d) for d in (documents or [])]

    def find(self, query=None, projection=None):
        matched = [
            _apply_projection(doc, projection)
            for doc in self.documents
            if _matches(doc, query or {})
        ]
        return _Cursor(matched)

    async def find_one(self, query=None):
        for doc in self.documents:
            if _matches(doc, query or {}):
                return deepcopy(doc)
        return None

    async def update_one(self, filter_doc: dict, update_doc: dict, upsert: bool = False):
        for doc in self.documents:
            if _matches(doc, filter_doc):
                if "$set" in update_doc:
                    doc.update(deepcopy(update_doc["$set"]))
                return
        if upsert:
            new_doc = deepcopy(filter_doc)
            if "$set" in update_doc:
                new_doc.update(deepcopy(update_doc["$set"]))
            self.documents.append(new_doc)

    async def delete_many(self, filter_doc: dict):
        before = len(self.documents)
        self.documents = [doc for doc in self.documents if not _matches(doc, filter_doc or {})]
        return _DeleteResult(before - len(self.documents))

    async def insert_many(self, docs: list[dict]):
        for doc in docs:
            self.documents.append(deepcopy(doc))


class _Database:
    def __init__(self, collections: dict[str, list[dict]] | None = None):
        self._collections = {
            name: _Collection(docs) for name, docs in (collections or {}).items()
        }

    def __getitem__(self, name: str) -> _Collection:
        if name not in self._collections:
            self._collections[name] = _Collection()
        return self._collections[name]

    async def list_collection_names(self) -> list[str]:
        return list(self._collections.keys())


class _DbWrapper:
    def __init__(self, dbs: dict[str, _Database]):
        self.dbs = dbs


class _FakeSettings:
    def __init__(self, data: dict):
        self._data = dict(data)

    def to_dict(self) -> dict:
        return dict(self._data)


class BackupRestoreTests(unittest.IsolatedAsyncioTestCase):
    async def test_multi_db_backup_round_trip_and_counts(self):
        oid1 = ObjectId()
        oid2 = ObjectId()
        ts = datetime(2026, 12, 15, 10, 30, 0)
        db = _DbWrapper(
            {
                "tracking": _Database(
                    {
                        "api_tokens": [{"_id": oid1, "token": "tok1", "created_at": ts}],
                        "custom_catalogs": [{"_id": oid2, "name": "Action"}],
                    }
                ),
                "storage_1": _Database(
                    {
                        "movie": [{"_id": ObjectId(), "imdb_id": "tt0000001", "updated_on": ts}],
                        "tv": [],
                    }
                ),
            }
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.object(production_ops.Telegram, "BACKUP_ENABLED", True, create=True), \
                 patch.object(production_ops.Telegram, "BACKUP_DIR", tmpdir, create=True), \
                 patch.object(production_ops.Telegram, "BACKUP_RETENTION_COUNT", 14, create=True):
                status = await production_ops.create_tracking_backup(db, reason="unit_test")

            self.assertTrue(status["ok"])
            self.assertGreater(status["size_bytes"], 0)
            archive_path = Path(status["path"])
            self.assertTrue(archive_path.exists())
            self.assertTrue(archive_path.name.startswith("production_"))
            self.assertTrue(archive_path.name.endswith(".jsonl.gz"))

            self.assertEqual(
                status["databases"],
                {
                    "tracking": {"api_tokens": 1, "custom_catalogs": 1},
                    "storage_1": {"movie": 1, "tv": 0},
                },
            )
            self.assertEqual(
                status["collections"],
                {
                    "tracking.api_tokens": 1,
                    "tracking.custom_catalogs": 1,
                    "storage_1.movie": 1,
                    "storage_1.tv": 0,
                },
            )

            with gzip.open(archive_path, "rt", encoding="utf-8") as fh:
                records = [json.loads(line) for line in fh]

            self.assertEqual(len(records), 3)
            by_key = {(r["database"], r["collection"]): r["document"] for r in records}
            self.assertEqual(by_key[("tracking", "api_tokens")]["_id"], str(oid1))
            self.assertEqual(by_key[("tracking", "api_tokens")]["created_at"], ts.isoformat())
            self.assertEqual(by_key[("tracking", "custom_catalogs")]["name"], "Action")
            self.assertEqual(by_key[("storage_1", "movie")]["imdb_id"], "tt0000001")
            self.assertEqual(by_key[("storage_1", "movie")]["updated_on"], ts.isoformat())

            recorded = await production_ops.get_backup_status(db)
            self.assertTrue(recorded["ok"])
            self.assertEqual(recorded["reason"], "unit_test")

    async def test_backup_retention_prunes_oldest_archives(self):
        db = _DbWrapper({"tracking": _Database({"api_tokens": [{"_id": ObjectId(), "token": "t"}]})})

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            old_files = []
            base_mtime = 1_700_000_000
            for idx in range(4):
                p = tmp / f"production_2026010{idx}_000000.jsonl.gz"
                with gzip.open(p, "wt", encoding="utf-8") as fh:
                    fh.write('{"database":"tracking","collection":"api_tokens","document":{}}\n')
                os.utime(p, (base_mtime + idx * 100, base_mtime + idx * 100))
                old_files.append(p)

            with patch.object(production_ops.Telegram, "BACKUP_ENABLED", True, create=True), \
                 patch.object(production_ops.Telegram, "BACKUP_DIR", tmpdir, create=True), \
                 patch.object(production_ops.Telegram, "BACKUP_RETENTION_COUNT", 3, create=True):
                status = await production_ops.create_tracking_backup(db, reason="retention_test")

            self.assertTrue(status["ok"])
            remaining = sorted(p.name for p in tmp.glob("*.jsonl.gz"))
            self.assertEqual(len(remaining), 3)
            self.assertFalse(old_files[0].exists())
            self.assertFalse(old_files[1].exists())
            self.assertTrue(old_files[2].exists())
            self.assertTrue(old_files[3].exists())
            self.assertTrue(Path(status["path"]).exists())

    async def test_orphan_cleanup_prunes_dead_indexes_and_subtitles(self):
        live_movie_id = await encode_string({"chat_id": -1001, "msg_id": 10})
        now = datetime.utcnow()
        db = _DbWrapper(
            {
                "tracking": _Database(
                    {
                        "media_indexes": [
                            {"_id": "-1001:10", "container": "mkv"},
                            {"_id": "-1002:20", "container": "mp4"},
                            {"_id": "-1009:99", "container": "mkv"},
                            {"_id": "bad-key", "container": "mkv"},
                        ],
                        "subtitles": [
                            {"_id": ObjectId(), "imdb_id": "tt1111111", "name": "movie.srt"},
                            {"_id": ObjectId(), "imdb_id": "tt2222222", "name": "tv.srt"},
                            {"_id": ObjectId(), "imdb_id": "tt9999999", "name": "orphan.srt"},
                            {"_id": ObjectId(), "name": "missing_imdb.srt"},
                        ],
                        "stream_analytics": [
                            {"_id": ObjectId(), "logged_at": now - timedelta(days=45)},
                            {"_id": ObjectId(), "logged_at": now - timedelta(days=1)},
                        ],
                    }
                ),
                "storage_1": _Database(
                    {
                        "movie": [
                            {
                                "_id": ObjectId(),
                                "imdb_id": "tt1111111",
                                "telegram": [
                                    {"id": live_movie_id},
                                    {"id": "not-valid-base62-$$$"},
                                ],
                            }
                        ],
                        "tv": [
                            {
                                "_id": ObjectId(),
                                "imdb_id": "tt2222222",
                                "seasons": [
                                    {
                                        "episodes": [
                                            {
                                                "telegram": [
                                                    {"parts": [{"chat_id": -1002, "msg_id": 20}]}
                                                ]
                                            }
                                        ]
                                    }
                                ],
                            }
                        ],
                    }
                ),
            }
        )

        with patch.object(production_ops.Telegram, "STREAM_LOG_RETENTION_DAYS", 30, create=True):
            deleted = await production_ops.cleanup_old_diagnostics(db)
        self.assertEqual(deleted["stream_analytics"], 1)
        self.assertEqual(deleted["orphan_media_indexes"], 2)
        self.assertEqual(deleted["orphan_subtitles"], 2)

        remaining_indexes = {d["_id"] for d in db.dbs["tracking"]["media_indexes"].documents}
        self.assertEqual(remaining_indexes, {"-1001:10", "-1002:20"})

        remaining_subs = {d["imdb_id"] for d in db.dbs["tracking"]["subtitles"].documents}
        self.assertEqual(remaining_subs, {"tt1111111", "tt2222222"})

    async def test_orphan_cleanup_noop_without_storage_dbs(self):
        db = _DbWrapper(
            {
                "tracking": _Database(
                    {
                        "media_indexes": [{"_id": "-1001:10"}],
                        "subtitles": [{"_id": ObjectId(), "imdb_id": "tt1111111"}],
                    }
                )
            }
        )
        res = await production_ops.orphan_cleanup(db)
        self.assertEqual(res, {"media_indexes": 0, "subtitles": 0})
        self.assertEqual(len(db.dbs["tracking"]["media_indexes"].documents), 1)
        self.assertEqual(len(db.dbs["tracking"]["subtitles"].documents), 1)

    async def test_export_import_config_round_trip(self):
        oid = ObjectId()
        created_at = datetime(2026, 12, 1, 12, 0, 0)
        db = _DbWrapper(
            {
                "tracking": _Database(
                    {
                        "custom_catalogs": [{"_id": oid, "name": "Sci-Fi", "created_at": created_at}],
                        "sub_plans": [{"_id": ObjectId(), "name": "Monthly", "price": 5}],
                        "api_tokens": [{"_id": ObjectId(), "token": "abc123", "created_at": created_at}],
                        "requests": [{"_id": ObjectId(), "title": "Dune"}],
                    }
                )
            }
        )

        fake_settings = _FakeSettings(
            {
                "site_name": "MyStremio",
                "admin_password": "secret-password",
                "session_secret": "secret-session",
            }
        )
        updated_settings = {}

        async def _fake_update(_db, clean):
            updated_settings.update(clean)
            return clean

        with patch.object(backup_mod, "db", db), \
             patch.object(backup_mod.SettingsManager, "current", return_value=fake_settings), \
             patch.object(backup_mod.SettingsManager, "update", side_effect=_fake_update):
            exported = await backup_mod.export_config()

            self.assertEqual(exported["app"], "telegram-stremio")
            self.assertNotIn("admin_password", exported["settings"])
            self.assertNotIn("session_secret", exported["settings"])
            self.assertEqual(exported["settings"]["site_name"], "MyStremio")

            for coll in ("custom_catalogs", "sub_plans", "api_tokens", "requests"):
                await db.dbs["tracking"][coll].delete_many({})

            imported = await backup_mod.import_config(exported)

        self.assertEqual(imported["custom_catalogs"], 1)
        self.assertEqual(imported["subscription_plans"], 1)
        self.assertEqual(imported["tokens"], 1)
        self.assertEqual(imported["requests"], 1)
        self.assertEqual(updated_settings.get("site_name"), "MyStremio")

        restored_cat = db.dbs["tracking"]["custom_catalogs"].documents[0]
        self.assertIsInstance(restored_cat["_id"], ObjectId)
        self.assertEqual(restored_cat["_id"], oid)
        self.assertIsInstance(restored_cat["created_at"], datetime)
        self.assertEqual(restored_cat["created_at"], created_at)


if __name__ == "__main__":
    unittest.main()

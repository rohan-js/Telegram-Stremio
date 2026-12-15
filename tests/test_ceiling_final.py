"""Comprehensive Batch 1-4 tests for Telegram-Stremio architectural ceiling."""

import asyncio
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from bson import ObjectId
from fastapi.testclient import TestClient

from Backend.config import Telegram
from Backend.fastapi.main import app
from Backend.fastapi.routes import stremio_routes
from Backend.fastapi.security.credentials import require_auth
from Backend.helper import custom_dl, disk_cache, production_ops, spill_cache, subtitles
from Backend.helper.database import _next_episode_quality_from_doc
from Backend.helper.torrent_downloads import TORRENT_DOWNLOAD_MANAGER, TorrentDownloadManager


class BackgroundJobLockTests(unittest.IsolatedAsyncioTestCase):
    async def test_background_job_lock_serializes_concurrent_tasks(self):
        active = 0
        max_active = 0
        order = []

        async def worker(name: str):
            nonlocal active, max_active
            async with production_ops.BACKGROUND_JOB_LOCK:
                active += 1
                max_active = max(max_active, active)
                order.append(f"start:{name}")
                await asyncio.sleep(0.02)
                order.append(f"end:{name}")
                active -= 1

        await asyncio.gather(worker("a"), worker("b"))
        self.assertEqual(max_active, 1)
        self.assertEqual(len(order), 4)
        self.assertTrue(
            (order[0] == "start:a" and order[1] == "end:a")
            or (order[0] == "start:b" and order[1] == "end:b")
        )


class FileRefAndSpillTests(unittest.IsolatedAsyncioTestCase):
    async def test_file_refs_json_persistence_roundtrip(self):
        from pathlib import Path
        from pyrogram.file_id import FileId, FileType

        with tempfile.TemporaryDirectory() as tmpdir:
            refs_path = Path(tmpdir) / "file_refs.json"
            with (
                patch.object(custom_dl, "_file_refs_path", return_value=refs_path),
                patch.object(custom_dl, "_file_ref_loaded_path", None),
                patch.object(custom_dl, "_file_ref_store", custom_dl.OrderedDict()),
                patch.object(custom_dl, "_file_ref_dirty", False),
            ):
                fid = FileId(
                    file_type=FileType.DOCUMENT,
                    dc_id=4,
                    media_id=998877,
                    access_hash=11223344,
                    file_reference=b"\x01\x02\x03\x04",
                    thumbnail_size="",
                )
                custom_dl._save_persisted_file_ref(0, -100123, 42, fid)
                custom_dl._flush_file_refs_now()
                self.assertTrue(refs_path.exists())

                custom_dl._file_ref_loaded_path = None
                custom_dl._file_ref_store.clear()
                loaded = custom_dl._load_persisted_file_ref(0, -100123, 42)
                self.assertIsNotNone(loaded)
                self.assertEqual(loaded.media_id, 998877)
                self.assertEqual(loaded.access_hash, 11223344)
                self.assertEqual(loaded.file_reference, b"\x01\x02\x03\x04")

    async def test_warm_head_to_spill_persists_and_reads_back(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with (
                patch.object(Telegram, "SPILL_CACHE_ENABLED", True),
                patch.object(Telegram, "SPILL_CACHE_MAX_GB", 1.0),
                patch.object(Telegram, "DISK_CACHE_ENABLED", True),
                patch.object(disk_cache.Telegram, "DISK_CACHE_DIR", tmpdir),
            ):
                spill_cache._extents.clear()
                spill_cache._write_queue = None
                spill_cache._writer_task = None
                spill_cache._swept_at_startup = False
                spill_cache._dropped_chunks = 0

                payload = b"HEAD_CHUNK_" + (b"Z" * 1024)
                await spill_cache._handle_write((-1009, 55, "uid-warm", 0, payload))
                got = await spill_cache.read_spilled(-1009, 55, "uid-warm", 0, len(payload))
                self.assertEqual(got, payload)
                self.assertTrue(await spill_cache.has_spilled_range(-1009, 55, "uid-warm", 0, len(payload)))


class UpNextAndSubtitlesTests(unittest.TestCase):
    def test_up_next_episode_progression_across_seasons(self):
        def _q(msg_id):
            return {"source_type": "telegram", "id": f"id-{msg_id}", "origin_chat_id": -1001, "origin_msg_id": msg_id}

        doc = {
            "title": "Demo Show",
            "seasons": [
                {"season_number": 1, "episodes": [{"episode_number": 1, "telegram": [_q(10)]}]},
                {"season_number": 2, "episodes": [{"episode_number": 1, "telegram": [_q(20)]}]},
            ],
        }
        self.assertEqual(_next_episode_quality_from_doc(doc, -1001, 10), (-1001, 20))
        self.assertIsNone(_next_episode_quality_from_doc(doc, -1001, 20))

    def test_webvtt_normalization_ass_and_latin1_srt(self):
        ass_raw = (
            "[Script Info]\nTitle: Test\n\n"
            "[Events]\n"
            "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n"
            "Dialogue: 0,0:00:01.20,0:00:03.40,Default,,0,0,0,,{\\i1}Hello{\\i0}\\NWorld\n"
        ).encode("utf-8")
        ass_vtt = subtitles.normalize_subtitle_to_vtt(ass_raw, "sample.ass").decode("utf-8")
        self.assertTrue(ass_vtt.startswith("WEBVTT"))
        self.assertIn("00:00:01.200 --> 00:00:03.400", ass_vtt)
        self.assertIn("Hello\nWorld", ass_vtt)

        latin1_srt = "1\n00:00:02,000 --> 00:00:04,500\nCafé résumé\n".encode("latin-1")
        srt_vtt = subtitles.normalize_subtitle_to_vtt(latin1_srt, "movie.srt").decode("utf-8")
        self.assertTrue(srt_vtt.startswith("WEBVTT"))
        self.assertIn("00:00:02.000 --> 00:00:04.500", srt_vtt)
        self.assertIn("Café résumé", srt_vtt)


class TraktIsolationTests(unittest.IsolatedAsyncioTestCase):
    async def test_scrobble_uses_per_token_trakt_credentials(self):
        async def fake_get_token_trakt(tok: str):
            if tok == "tok-a":
                return {"access_token": "secret-a"}
            return None

        mock_client = AsyncMock()
        mock_resp = MagicMock(status_code=200)
        mock_client.post = AsyncMock(return_value=mock_resp)
        mock_cm = MagicMock()
        mock_cm.__aenter__ = AsyncMock(return_value=mock_client)
        mock_cm.__aexit__ = AsyncMock(return_value=False)

        media = {"media_type": "movie", "imdb_id": "tt0133093", "title": "The Matrix", "year": 1999}
        with (
            patch.object(Telegram, "TRAKT_CLIENT_ID", "cid-1"),
            patch.object(stremio_routes.db, "get_token_trakt", side_effect=fake_get_token_trakt),
            patch("httpx.AsyncClient", return_value=mock_cm),
        ):
            ok_a = await stremio_routes.scrobble_to_trakt_if_linked("tok-a", media, 0.9)
            ok_b = await stremio_routes.scrobble_to_trakt_if_linked("tok-b", media, 0.9)

        self.assertTrue(ok_a)
        self.assertFalse(ok_b)
        mock_client.post.assert_awaited_once()
        sent_headers = mock_client.post.call_args.kwargs["headers"]
        self.assertEqual(sent_headers["Authorization"], "Bearer secret-a")


class AdminInvitesAndFulfillTests(unittest.TestCase):
    def setUp(self):
        app.dependency_overrides[require_auth] = lambda: True
        self.client = TestClient(app)

    def tearDown(self):
        app.dependency_overrides.clear()

    def test_invites_crud_endpoints(self):
        from Backend import db

        sample_invite = {
            "code": "INV123456",
            "name_prefix": "VIP",
            "max_uses": 3,
            "uses": 0,
            "revoked": False,
        }
        with (
            patch.object(db, "list_invite_codes", AsyncMock(return_value=[sample_invite])),
            patch.object(db, "create_invite_code", AsyncMock(return_value=sample_invite)),
            patch.object(db, "revoke_invite_code", AsyncMock(return_value=True)),
        ):
            r_list = self.client.get("/api/admin/invites")
            self.assertEqual(r_list.status_code, 200)
            self.assertEqual(r_list.json()["invites"][0]["code"], "INV123456")

            r_create = self.client.post(
                "/api/admin/invites",
                json={"name_prefix": "VIP", "max_uses": 3, "expires_in_days": 14},
            )
            self.assertEqual(r_create.status_code, 200)
            self.assertEqual(r_create.json()["invite"]["code"], "INV123456")

            r_del = self.client.delete("/api/admin/invites/INV123456")
            self.assertEqual(r_del.status_code, 200)
            self.assertEqual(r_del.json()["status"], "success")

    def test_fulfill_request_queues_with_auto_upload(self):
        from Backend.helper import requests_manager

        oid = ObjectId()
        mock_coll = MagicMock()
        mock_coll.find_one = AsyncMock(
            return_value={
                "_id": oid,
                "media_type": "movie",
                "imdb_id": "tt1234567",
                "title": "Test Movie",
            }
        )
        queue_mock = AsyncMock(return_value=(True, "Torrent download queued.", {"info_hash": "deadbeef", "auto_upload": True}))

        with (
            patch.object(requests_manager, "_coll", return_value=mock_coll),
            patch.object(TORRENT_DOWNLOAD_MANAGER, "queue_from_info_hash", queue_mock),
        ):
            res = self.client.post(
                f"/api/admin/requests/{oid}/fulfill",
                json={"info_hash": "DEADBEEF"},
            )
        self.assertEqual(res.status_code, 200)
        body = res.json()
        self.assertEqual(body["status"], "success")
        self.assertEqual(body["info_hash"], "deadbeef")
        queue_mock.assert_awaited_once()
        self.assertTrue(queue_mock.call_args.kwargs.get("auto_upload"))

    def test_queue_from_info_hash_accepts_auto_upload(self):
        mgr = TorrentDownloadManager()
        with (
            patch("Backend.helper.torrent_downloads.torrent_downloads_enabled", return_value=False),
        ):
            ok, msg, job = asyncio.run(
                mgr.queue_from_info_hash(None, "abc", None, 0, 0, auto_upload=True)
            )
        self.assertFalse(ok)
        self.assertIsNone(job)


if __name__ == "__main__":
    unittest.main()

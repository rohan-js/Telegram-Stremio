"""Phase 2 ceiling streaming tests:
1. Unified sparse extent persistence (.ranges.bin + .extents.json sidecar)
2. is_range_covered & range_redirect_uri for Nginx X-Accel-Redirect
3. STREAM_BITRATE_HINT_ENABLED & get_persisted_duration_sec lookup
4. big_tail moov writeback to TAIL_CACHE and spill_cache
5. request.is_disconnected() early abort in stream_routes & custom_dl producer
"""

import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi import HTTPException

from Backend.config import Telegram
from Backend.fastapi.routes import stream_routes
from Backend.helper import custom_dl, disk_cache, media_index, spill_cache


class SpillExtentPersistenceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self._patches = [
            patch.object(Telegram, "SPILL_CACHE_ENABLED", True),
            patch.object(Telegram, "SPILL_CACHE_MAX_GB", 1.0),
            patch.object(Telegram, "DISK_CACHE_ENABLED", True),
            patch.object(disk_cache.Telegram, "DISK_CACHE_DIR", self._tmp.name),
            patch.object(disk_cache.Telegram, "NGINX_ACCEL_REDIRECT_LOCATION", "/_cache/"),
        ]
        for p in self._patches:
            p.start()
            self.addCleanup(p.stop)
        spill_cache._extents.clear()
        spill_cache._write_queue = None
        spill_cache._writer_task = None
        spill_cache._swept_at_startup = False
        spill_cache._dropped_chunks = 0

    async def test_extent_sidecar_survives_restart_and_covers_range(self):
        await spill_cache._handle_write((-1001, 77, "uid-persist", 0, b"A" * 1024))
        await spill_cache._handle_write((-1001, 77, "uid-persist", 1024, b"B" * 1024))
        await spill_cache.flush_extents()

        range_path = spill_cache._range_abspath(-1001, 77, "uid-persist")
        sidecar = spill_cache._extents_sidecar_path(range_path)
        self.assertTrue(range_path.exists())
        self.assertTrue(sidecar.exists())

        # Simulate process restart: wipe in-memory _extents and reset startup flag
        spill_cache._extents.clear()
        spill_cache._swept_at_startup = False

        self.assertTrue(await spill_cache.is_range_covered(-1001, 77, "uid-persist", 512, 1536))
        self.assertFalse(await spill_cache.is_range_covered(-1001, 77, "uid-persist", 512, 3000))

        got = await spill_cache.read_spilled(-1001, 77, "uid-persist", 512, 1024)
        self.assertEqual(got, b"A" * 512 + b"B" * 512)

    async def test_range_redirect_uri_uses_nginx_prefix(self):
        uri = spill_cache.range_redirect_uri(-1001, 77, "uid-persist")
        self.assertTrue(uri.startswith("/_cache/"))
        self.assertTrue(uri.endswith(".ranges.bin"))
        self.assertEqual(uri, disk_cache.range_redirect_uri(-1001, 77, "uid-persist"))

    def test_corrupt_sidecar_is_swept_at_startup(self):
        range_path = spill_cache._range_abspath(-1001, 88, "uid-corrupt")
        range_path.parent.mkdir(parents=True, exist_ok=True)
        range_path.write_bytes(b"corrupt")
        sidecar = spill_cache._extents_sidecar_path(range_path)
        sidecar.write_text("{not-valid-json", encoding="utf-8")

        spill_cache._purge_all_range_files()
        self.assertFalse(range_path.exists())
        self.assertFalse(sidecar.exists())


class BitrateHintAndMoovWritebackTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        media_index._INDEX_CACHE.clear()
        custom_dl.TAIL_CACHE.clear()
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    async def test_get_persisted_duration_sec_uses_ram_then_mongo(self):
        # 1. RAM hit
        idx = media_index.MediaIndex("mp4", 125.5, [(0.0, 0), (10.0, 1000)])
        await media_index._store_index((-1002, 10), idx)
        self.assertEqual(await media_index.get_persisted_duration_sec(-1002, 10), 125.5)

        # 2. Mongo projection fallback
        fake_coll = MagicMock()
        fake_coll.find_one = AsyncMock(return_value={"duration_sec": 3600.0})
        fake_db = SimpleNamespace(dbs={"tracking": {"media_indexes": fake_coll}})
        with patch("Backend.db", fake_db):
            dur = await media_index.get_persisted_duration_sec(-1002, 99)
        self.assertEqual(dur, 3600.0)
        fake_coll.find_one.assert_awaited_once_with({"_id": "-1002:99"}, {"duration_sec": 1})

    async def test_big_tail_writes_back_to_tail_cache_and_spill_cache(self):
        file_size = 6 * 1024 * 1024
        head_bytes = b"\x00\x00\x00\x18ftypisom\x00\x00\x02\x00isom" + b"\x00" * 100
        big_tail_payload = b"MOOV_TAIL_DATA" * 1024

        class FakeStreamer:
            async def get_file_properties(self, chat_id, msg_id):
                return SimpleNamespace(file_size=file_size, unique_id="uid-moov")

            async def _get_location(self, fid):
                return SimpleNamespace(ok=True)

            async def _get_media_session(self, fid):
                return SimpleNamespace(ok=True)

            async def _fetch_file_bytes(self, media_session, location, offset, limit):
                if offset == 0:
                    return head_bytes
                return big_tail_payload[:limit]

        fake_fid = SimpleNamespace(file_size=file_size, unique_id="uid-moov")
        with (
            patch.object(Telegram, "STREAM_INDEX_ENABLED", True),
            patch.object(Telegram, "SPILL_CACHE_ENABLED", True),
            patch.object(Telegram, "SPILL_CACHE_MAX_GB", 1.0),
            patch.object(disk_cache.Telegram, "DISK_CACHE_DIR", self._tmp.name),
            patch.object(media_index, "_load_persisted_index", AsyncMock(return_value=None)),
            patch.object(media_index, "parse_mp4_index", return_value=None),
            patch.object(spill_cache, "enqueue_spill") as mock_spill,
        ):
            await custom_dl.HEAD_CACHE.put_head(-1003, 55, head_bytes)
            await media_index._do_build_media_index(
                fake_fid, FakeStreamer(), (-1003, 55), None, None
            )

            want = min(2 * 1024 * 1024, file_size)
            big_offset = file_size - want
            cached = await custom_dl.TAIL_CACHE.get_tail(-1003, 55, big_offset, len(big_tail_payload))
            self.assertEqual(cached, big_tail_payload)
            mock_spill.assert_called_once()


class DisconnectEarlyAbortTests(unittest.IsolatedAsyncioTestCase):
    async def test_media_streamer_aborts_before_probe_when_disconnected(self):
        fake_req = MagicMock()
        fake_req.headers = {}
        fake_req.method = "GET"
        fake_req.url = SimpleNamespace(path="/dl/tok/id/video.mkv")
        fake_req.client = SimpleNamespace(host="127.0.0.1")
        fake_req.path_params = {"name": "video.mkv"}
        fake_req.is_disconnected = AsyncMock(return_value=True)

        fake_fid = SimpleNamespace(
            dc_id=4,
            file_size=10 * 1024 * 1024,
            file_name="video.mkv",
            mime_type="video/x-matroska",
            unique_id="uid-disc",
        )
        fake_streamer = MagicMock()
        fake_streamer.get_file_properties = AsyncMock(return_value=fake_fid)

        with (
            patch.object(stream_routes, "get_streamer", return_value=fake_streamer),
            patch.object(stream_routes, "select_best_client", return_value=0),
            patch.object(stream_routes, "should_probe_request", return_value=True),
            patch.object(stream_routes, "_client_route_trusted", return_value=False),
            patch.object(stream_routes, "choose_smart_client", AsyncMock()) as mock_probe,
            patch.object(Telegram, "TELEGRAM_TAIL_CACHE_ENABLED", False),
            patch.object(Telegram, "STREAM_PICKER_PREBUFFER_ENABLED", False),
            patch.object(Telegram, "DISK_CACHE_ENABLED", False),
            patch.object(Telegram, "SPILL_CACHE_ENABLED", False),
            patch.object(Telegram, "SEEK_COALESCING_ENABLED", False),
            patch.object(Telegram, "RUNWAY_PREFETCH_ENABLED", False),
        ):
            with self.assertRaises(HTTPException) as ctx:
                await stream_routes.media_streamer(
                    request=fake_req,
                    chat_id=-1004,
                    msg_id=12,
                    secure_hash="SKIP_HASH_CHECK",
                    token="tok",
                )
            self.assertEqual(ctx.exception.status_code, 499)
            mock_probe.assert_not_awaited()

    async def test_custom_dl_producer_aborts_when_disconnected(self):
        fake_req = MagicMock()
        fake_req.is_disconnected = AsyncMock(return_value=True)

        streamer = custom_dl.ByteStreamer.__new__(custom_dl.ByteStreamer)
        streamer.client = MagicMock()
        streamer.get_file_properties = AsyncMock(return_value=SimpleNamespace(dc_id=4, file_size=2 * 1024 * 1024, unique_id="u"))

        fetch_mock = AsyncMock(return_value=b"data")
        streamer._fetch_file_bytes = fetch_mock
        streamer._get_location = AsyncMock(return_value=SimpleNamespace())
        streamer._get_media_session = AsyncMock(return_value=SimpleNamespace())

        chunks = []
        with patch.object(custom_dl, "multi_clients", {0: streamer.client}):
            body_gen = await streamer.prefetch_stream(
                file_id=SimpleNamespace(dc_id=4, file_size=2 * 1024 * 1024, unique_id="u"),
                client_index=0,
                offset=0,
                first_part_cut=0,
                last_part_cut=512 * 1024,
                part_count=4,
                chunk_size=512 * 1024,
                request=fake_req,
            )
            async for part in body_gen:
                chunks.append(part)

        self.assertEqual(chunks, [])
        fetch_mock.assert_not_awaited()

    def test_verify_stream_signature_if_present_delegates_kind(self):
        from Backend.fastapi.routes import stream_routes

        stream_routes.verify_stream_signature_if_present("tok123", "res456")
        stream_routes.verify_stream_signature_if_present("tok123", "res456", kind="sub")


if __name__ == "__main__":
    unittest.main()

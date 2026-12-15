"""Async chaos tests for smart client probing and ByteStreamer ACTIVE_STREAMS cleanup."""

import asyncio
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from Backend.config import Telegram
from Backend.fastapi.routes import stream_routes
from Backend.helper import custom_dl


def _make_request(method: str = "GET", disconnected: bool = False):
    req = MagicMock()
    req.method = method
    req.is_disconnected = AsyncMock(return_value=disconnected)
    return req


class AsyncChaosRoutingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._saved_cooldowns = dict(custom_dl.client_cooldowns)
        self._saved_dc_cooldowns = dict(custom_dl.client_dc_cooldowns)
        self._saved_failures = dict(custom_dl.client_failures)
        self._saved_last_seen = dict(custom_dl.client_dc_last_seen)
        custom_dl.client_cooldowns.clear()
        custom_dl.client_dc_cooldowns.clear()
        custom_dl.client_failures.clear()
        custom_dl.client_dc_last_seen.clear()

    def tearDown(self):
        custom_dl.client_cooldowns.clear()
        custom_dl.client_cooldowns.update(self._saved_cooldowns)
        custom_dl.client_dc_cooldowns.clear()
        custom_dl.client_dc_cooldowns.update(self._saved_dc_cooldowns)
        custom_dl.client_failures.clear()
        custom_dl.client_failures.update(self._saved_failures)
        custom_dl.client_dc_last_seen.clear()
        custom_dl.client_dc_last_seen.update(self._saved_last_seen)

    async def test_choose_smart_client_survives_timeouts_and_connection_errors(self):
        fake_fid = SimpleNamespace(dc_id=4, file_size=1024 * 1024, unique_id="abc12345")

        def make_streamer(idx: int):
            s = MagicMock()
            s.get_file_properties = AsyncMock(return_value=fake_fid)
            s._get_media_session = AsyncMock(return_value=object())
            if idx == 0:
                s.probe_file = AsyncMock(side_effect=asyncio.TimeoutError("probe timed out"))
            elif idx == 1:
                s.probe_file = AsyncMock(side_effect=ConnectionError("socket reset"))
            else:
                s.probe_file = AsyncMock(
                    return_value={
                        "client_index": 2,
                        "ok": True,
                        "ttfb_sec": 0.12,
                        "mbps": 12.5,
                        "target_dc": 4,
                        "file_id": fake_fid,
                    }
                )
            return s

        with (
            patch.object(Telegram, "SMART_ROUTING_ENABLED", True),
            patch.object(Telegram, "SMART_ROUTING_PROBE_ENABLED", True),
            patch.object(stream_routes, "select_probe_candidates", return_value=[0, 1, 2]),
            patch.object(stream_routes, "get_streamer", side_effect=make_streamer),
            patch.dict(stream_routes.multi_clients, {0: object(), 1: object(), 2: object()}, clear=True),
        ):
            idx, _streamer, _fid, results = await stream_routes.choose_smart_client(
                request=_make_request(),
                chat_id=-1001,
                msg_id=10,
                target_dc=4,
                base_index=0,
                probe_offset=0,
            )

        self.assertEqual(idx, 2)
        self.assertEqual(len(results), 3)
        self.assertFalse(results[0]["ok"])
        self.assertFalse(results[1]["ok"])
        self.assertTrue(results[2]["ok"])

        # Cooldowns (if triggered) must remain bounded in the future
        now = time.time()
        for until in custom_dl.client_cooldowns.values():
            self.assertLessEqual(until - now, 3600.0)
        for until in custom_dl.client_dc_cooldowns.values():
            self.assertLessEqual(until - now, 3600.0)

    async def test_choose_smart_client_falls_back_when_all_probes_fail(self):
        fake_fid = SimpleNamespace(dc_id=5, file_size=2 * 1024 * 1024, unique_id="xyz98765")

        def make_streamer(idx: int):
            s = MagicMock()
            s.get_file_properties = AsyncMock(return_value=fake_fid)
            s._get_media_session = AsyncMock(return_value=object())
            exc = asyncio.TimeoutError("dc5 timeout") if idx == 0 else ConnectionError("dc5 refused")
            s.probe_file = AsyncMock(side_effect=exc)
            return s

        with (
            patch.object(Telegram, "SMART_ROUTING_ENABLED", True),
            patch.object(Telegram, "SMART_ROUTING_PROBE_ENABLED", True),
            patch.object(stream_routes, "select_probe_candidates", return_value=[0, 1]),
            patch.object(stream_routes, "get_streamer", side_effect=make_streamer),
            patch.dict(stream_routes.multi_clients, {0: object(), 1: object()}, clear=True),
        ):
            idx, _streamer, _fid, results = await stream_routes.choose_smart_client(
                request=_make_request(),
                chat_id=-1002,
                msg_id=20,
                target_dc=5,
                base_index=0,
                probe_offset=0,
            )

        self.assertEqual(idx, 0)
        self.assertTrue(all(not r["ok"] for r in results))


class AsyncChaosByteStreamerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._saved_active = dict(custom_dl.ACTIVE_STREAMS)
        self._saved_recent = list(custom_dl.RECENT_STREAMS)
        self._saved_cooldowns = dict(custom_dl.client_cooldowns)
        self._saved_dc_cooldowns = dict(custom_dl.client_dc_cooldowns)
        custom_dl.ACTIVE_STREAMS.clear()
        custom_dl.RECENT_STREAMS.clear()
        custom_dl.client_cooldowns.clear()
        custom_dl.client_dc_cooldowns.clear()

    def tearDown(self):
        custom_dl.ACTIVE_STREAMS.clear()
        custom_dl.ACTIVE_STREAMS.update(self._saved_active)
        custom_dl.RECENT_STREAMS.clear()
        custom_dl.RECENT_STREAMS.extend(self._saved_recent)
        custom_dl.client_cooldowns.clear()
        custom_dl.client_cooldowns.update(self._saved_cooldowns)
        custom_dl.client_dc_cooldowns.clear()
        custom_dl.client_dc_cooldowns.update(self._saved_dc_cooldowns)

    def _make_streamer(self, fetch_side_effect):
        fake_client = MagicMock()
        fake_client.loop = asyncio.get_running_loop()
        streamer = custom_dl.ByteStreamer(fake_client, client_index=0)
        streamer._get_media_session = AsyncMock(return_value=object())
        streamer._get_location = AsyncMock(return_value=object())
        streamer._fetch_file_bytes = AsyncMock(side_effect=fetch_side_effect)
        return streamer

    async def test_prefetch_stream_cleans_active_streams_on_cancelled_error(self):
        async def slow_chunks(*args, **kwargs):
            await asyncio.sleep(0.01)
            return b"A" * 1024

        streamer = self._make_streamer(slow_chunks)
        file_id = SimpleNamespace(
            dc_id=2,
            file_size=4 * 1024 * 1024,
            unique_id="cancel_test",
            file_name="test.mkv",
            mime_type="video/x-matroska",
        )
        stream_id = "chaos-cancel-1"
        gen = await streamer.prefetch_stream(
            file_id=file_id,
            client_index=0,
            offset=0,
            first_part_cut=0,
            last_part_cut=1024,
            part_count=4,
            chunk_size=1024,
            prefetch=1,
            stream_id=stream_id,
            meta={"title": "Chaos Cancel"},
            parallelism=1,
            request=_make_request(),
            chat_id=-1009,
            message_id=99,
        )

        # Read first chunk, then cancel/close generator mid-stream
        first = await gen.__anext__()
        self.assertEqual(len(first), 1024)
        await gen.aclose()
        await asyncio.sleep(0)

        self.assertEqual(stream_routes.count_active_telegram_streams(), 0)
        if stream_id in custom_dl.ACTIVE_STREAMS:
            self.assertIn(
                custom_dl.ACTIVE_STREAMS[stream_id].get("status"),
                ("cancelled", "finished", "error"),
            )
            custom_dl.ACTIVE_STREAMS[stream_id]["end_ts"] = time.time() - 10.0
            with patch.object(stream_routes.db, "get_recent_watch_link_requests", AsyncMock(return_value=[])):
                await stream_routes.get_stream_stats()
        self.assertNotIn(stream_id, custom_dl.ACTIVE_STREAMS)

    async def test_prefetch_stream_handles_timeout_and_connection_error_with_cleanup(self):
        attempts = {"n": 0}

        async def flaky_fetch(*args, **kwargs):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise asyncio.TimeoutError("chunk timeout")
            if attempts["n"] == 2:
                raise ConnectionError("chunk connection reset")
            return b"B" * 1024

        streamer = self._make_streamer(flaky_fetch)
        file_id = SimpleNamespace(
            dc_id=4,
            file_size=1024,
            unique_id="flaky_test",
            file_name="flaky.mkv",
            mime_type="video/x-matroska",
        )
        stream_id = "chaos-flaky-1"
        gen = await streamer.prefetch_stream(
            file_id=file_id,
            client_index=0,
            offset=0,
            first_part_cut=0,
            last_part_cut=1024,
            part_count=1,
            chunk_size=1024,
            prefetch=1,
            stream_id=stream_id,
            meta={"title": "Chaos Flaky"},
            parallelism=1,
            request=_make_request(),
            chat_id=-1009,
            message_id=100,
        )
        chunks = [chunk async for chunk in gen]

        self.assertEqual(b"".join(chunks), b"B" * 1024)
        self.assertEqual(stream_routes.count_active_telegram_streams(), 0)
        if stream_id in custom_dl.ACTIVE_STREAMS:
            custom_dl.ACTIVE_STREAMS[stream_id]["end_ts"] = time.time() - 10.0
            with patch.object(stream_routes.db, "get_recent_watch_link_requests", AsyncMock(return_value=[])):
                await stream_routes.get_stream_stats()
        self.assertNotIn(stream_id, custom_dl.ACTIVE_STREAMS)
        now = time.time()
        for until in custom_dl.client_cooldowns.values():
            self.assertLessEqual(until - now, 3600.0)
        for until in custom_dl.client_dc_cooldowns.values():
            self.assertLessEqual(until - now, 3600.0)


if __name__ == "__main__":
    unittest.main()

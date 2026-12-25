import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from Backend.helper.dataplane_client import DataplaneClient
from Backend.helper.db import sqlite_proj
from Backend.helper.db.sqlite_proj import (
    SQLiteProjection,
    clear_pending_analytics,
    enqueue_analytics_event,
    flush_pending_analytics,
    get_default_projection,
    get_pending_analytics_count,
    is_sqlite_proj_enabled,
    reset_default_projection,
)


class TestPhase3Wiring(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "projection.db"
        clear_pending_analytics()
        reset_default_projection()

    def tearDown(self) -> None:
        clear_pending_analytics()
        reset_default_projection()
        self._tmpdir.cleanup()

    def test_sqlite_proj_enabled_gate_defaults_false(self) -> None:
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SQLITE_PROJ_ENABLED", None)
            self.assertFalse(is_sqlite_proj_enabled())
            self.assertIsNone(get_default_projection(self.db_path))

        for truthy in ("1", "true", "TRUE", "yes", "on"):
            with patch.dict(os.environ, {"SQLITE_PROJ_ENABLED": truthy, "SQLITE_PROJECTION_PATH": str(self.db_path)}):
                self.assertTrue(is_sqlite_proj_enabled())
                proj = get_default_projection()
                self.assertIsInstance(proj, SQLiteProjection)
                reset_default_projection()

        for falsy in ("0", "false", "no", "off", ""):
            with patch.dict(os.environ, {"SQLITE_PROJ_ENABLED": falsy}):
                self.assertFalse(is_sqlite_proj_enabled())
                self.assertIsNone(get_default_projection(self.db_path))

    def test_analytics_queue_batch_flush_and_requeue_on_error(self) -> None:
        self.assertFalse(enqueue_analytics_event("not-a-dict"))  # type: ignore[arg-type]
        self.assertEqual(get_pending_analytics_count(), 0)

        for i in range(5):
            self.assertTrue(enqueue_analytics_event({"event": "play", "seq": i}))
        self.assertEqual(get_pending_analytics_count(), 5)

        # Transient DB error must requeue the failed batch at the front.
        def failing_cb(_batch):
            raise RuntimeError("transient db error")

        with self.assertRaises(RuntimeError):
            flush_pending_analytics(failing_cb, batch_size=3)
        self.assertEqual(get_pending_analytics_count(), 5)

        # Successful flush preserves original FIFO order across batches.
        received = []
        n1 = flush_pending_analytics(lambda b: received.extend(x["seq"] for x in b), batch_size=3)
        self.assertEqual(n1, 3)
        self.assertEqual(received, [0, 1, 2])
        self.assertEqual(get_pending_analytics_count(), 2)

        n2 = flush_pending_analytics(lambda b: received.extend(x["seq"] for x in b), batch_size=200)
        self.assertEqual(n2, 2)
        self.assertEqual(received, [0, 1, 2, 3, 4])
        self.assertEqual(get_pending_analytics_count(), 0)
        self.assertEqual(flush_pending_analytics(lambda b: received.extend(b)), 0)

    def test_analytics_queue_memory_cap_and_requeue_cap(self) -> None:
        self.assertTrue(enqueue_analytics_event({"seq": 1}, max_size=2))
        self.assertTrue(enqueue_analytics_event({"seq": 2}, max_size=2))
        self.assertFalse(enqueue_analytics_event({"seq": 3}, max_size=2))
        self.assertEqual(get_pending_analytics_count(), 2)

        def fail_after_enqueue(_batch):
            # Simulate concurrent enqueue filling part of the queue during flush.
            enqueue_analytics_event({"seq": 99}, max_size=2)
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            flush_pending_analytics(fail_after_enqueue, batch_size=2, max_queue_size=2)
        # Requeue must respect max_queue_size cap.
        self.assertLessEqual(get_pending_analytics_count(), 2)

    def test_dataplane_client_probe_bytes_and_stats_fallback(self) -> None:
        missing_sock = os.path.join(self._tmpdir.name, "missing-dataplane.sock")

        async def _run():
            async with DataplaneClient(socket_path=missing_sock, secret="s") as client:
                self.assertFalse(client.is_socket_present)
                self.assertIsNone(await client.health())
                self.assertIsNone(await client.stats())
                self.assertIsNone(await client.probe_bytes(b"head", tail=b"tail", file_size=1234))

        asyncio.run(_run())

    def test_dataplane_client_probe_bytes_payload_when_present(self) -> None:
        sock_file = Path(self._tmpdir.name) / "dataplane.sock"
        sock_file.write_bytes(b"")

        captured = {}

        async def fake_request_json(method, path, *, json_body=None, params=None, timeout=None):
            captured["method"] = method
            captured["path"] = path
            captured["json_body"] = json_body
            captured["timeout"] = timeout
            return {"container": "mkv", "media_info": {"video": {"codec": "hevc"}}}

        async def _run():
            async with DataplaneClient(socket_path=str(sock_file), timeout=3.0) as client:
                with patch.object(client, "_request_json", side_effect=fake_request_json):
                    res = await client.probe_bytes(b"HEAD", tail=b"TAIL", file_size=4096, timeout=1.2)
                    self.assertEqual(res["container"], "mkv")
                    self.assertEqual(captured["method"], "POST")
                    self.assertEqual(captured["path"], "/internal/probe")
                    self.assertEqual(captured["json_body"]["file_size"], 4096)
                    self.assertEqual(captured["json_body"]["head_b64"], "SEVBRA==")
                    self.assertEqual(captured["json_body"]["tail_b64"], "VEFJTA==")
                    self.assertEqual(captured["timeout"], 1.2)

        asyncio.run(_run())

    def test_stremio_readthrough_helper_disabled_hit_miss_and_error(self) -> None:
        from Backend.fastapi.routes import stremio_routes

        mongo_doc = {"imdb_id": "tt0133093", "media_type": "movie", "title": "Matrix (Mongo)"}
        sqlite_doc = {"media_id": "tt0133093", "imdb_id": "tt0133093", "media_type": "movie", "title": "Matrix (SQLite)"}

        async def _run():
            # 1. Disabled -> straight to Mongo.
            with patch.dict(os.environ, {"SQLITE_PROJ_ENABLED": "false"}):
                with patch.object(stremio_routes.db, "get_media_details", new=AsyncMock(return_value=mongo_doc)) as mock_mongo:
                    res = await stremio_routes._get_media_details_readthrough(imdb_id="tt0133093", media_type="movie")
                    self.assertEqual(res, mongo_doc)
                    mock_mongo.assert_awaited_once()

            # 2. Enabled + hit -> returns SQLite doc without hitting Mongo.
            with patch.dict(os.environ, {"SQLITE_PROJ_ENABLED": "true", "SQLITE_PROJECTION_PATH": str(self.db_path)}):
                proj = sqlite_proj.get_default_projection()
                assert proj is not None
                proj.upsert_media(sqlite_doc)
                with patch.object(stremio_routes.db, "get_media_details", new=AsyncMock(return_value=mongo_doc)) as mock_mongo:
                    res = await stremio_routes._get_media_details_readthrough(imdb_id="tt0133093", media_type="movie")
                    self.assertEqual(res["title"], "Matrix (SQLite)")
                    mock_mongo.assert_not_awaited()

                # 3. Enabled + miss -> falls back to Mongo.
                with patch.object(stremio_routes.db, "get_media_details", new=AsyncMock(return_value=mongo_doc)) as mock_mongo:
                    res = await stremio_routes._get_media_details_readthrough(imdb_id="tt9999999", media_type="movie")
                    self.assertEqual(res, mongo_doc)
                    mock_mongo.assert_awaited_once()

                # 4. Enabled + SQLite error -> falls back to Mongo cleanly.
                with patch.object(proj, "get_media", side_effect=RuntimeError("corrupt db")):
                    with patch.object(stremio_routes.db, "get_media_details", new=AsyncMock(return_value=mongo_doc)) as mock_mongo:
                        res = await stremio_routes._get_media_details_readthrough(imdb_id="tt0133093", media_type="movie")
                        self.assertEqual(res, mongo_doc)
                        mock_mongo.assert_awaited_once()

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()

import asyncio
import os
import tempfile
import unittest
from pathlib import Path

from Backend.helper.dataplane_client import DataplaneClient
from Backend.helper.db.sqlite_proj import SQLiteProjection


class TestSQLiteProjection(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "projection.db"
        self.proj = SQLiteProjection(self.db_path)

    def tearDown(self) -> None:
        self.proj.close()
        self._tmpdir.cleanup()

    def test_pragmas_enforced_on_open(self) -> None:
        pragmas = self.proj.get_pragmas()
        self.assertEqual(str(pragmas["journal_mode"]).lower(), "wal")
        # SQLite reports synchronous=NORMAL as integer 1.
        self.assertEqual(int(pragmas["synchronous"]), 1)
        self.assertEqual(int(pragmas["busy_timeout"]), 5000)
        # SQLite reports temp_store=MEMORY as integer 2.
        self.assertEqual(int(pragmas["temp_store"]), 2)
        self.assertEqual(int(pragmas["cache_size"]), -8000)
        self.assertEqual(int(pragmas["mmap_size"]), 0)
        self.assertEqual(int(pragmas["wal_autocheckpoint"]), 1000)
        self.assertEqual(int(pragmas["foreign_keys"]), 1)

    def test_media_crud_and_fts_search(self) -> None:
        doc = {
            "media_id": "tt0133093",
            "media_type": "movie",
            "tmdb_id": 603,
            "imdb_id": "tt0133093",
            "title": "The Matrix",
            "original_title": "The Matrix",
            "title_english": "The Matrix",
            "auto_tags": ["sci-fi", "cyberpunk", "4k"],
            "release_year": 1999,
        }
        self.assertEqual(self.proj.upsert_media(doc), "tt0133093")
        fetched = self.proj.get_media("tt0133093")
        self.assertIsNotNone(fetched)
        self.assertEqual(fetched["title"], "The Matrix")

        self.proj.upsert_media(
            {
                "media_id": "tt0245429",
                "media_type": "movie",
                "tmdb_id": 129,
                "imdb_id": "tt0245429",
                "title": "Sen to Chihiro no Kamikakushi",
                "original_title": "千と千尋の神隠し",
                "title_english": "Spirited Away",
                "auto_tags": ["anime", "studio-ghibli"],
                "release_year": 2001,
            }
        )

        # Match title, auto_tags, and title_english.
        self.assertEqual(len(self.proj.search_media_fts("matrix")), 1)
        self.assertEqual(self.proj.search_media_fts("cyberpunk")[0]["media_id"], "tt0133093")
        self.assertEqual(self.proj.search_media_fts("Spirited")[0]["media_id"], "tt0245429")
        # Punctuation must not raise an FTS syntax error.
        self.assertEqual(self.proj.search_media_fts("studio-ghibli:")[0]["media_id"], "tt0245429")

        # Update syncs FTS.
        doc["auto_tags"] = ["action", "classic"]
        self.proj.upsert_media(doc)
        self.assertEqual(self.proj.search_media_fts("cyberpunk"), [])
        self.assertEqual(self.proj.search_media_fts("classic")[0]["media_id"], "tt0133093")

        # Delete removes row and FTS entry.
        self.assertTrue(self.proj.delete_media("tt0133093"))
        self.assertFalse(self.proj.delete_media("tt0133093"))
        self.assertIsNone(self.proj.get_media("tt0133093"))
        self.assertEqual(self.proj.search_media_fts("matrix"), [])

    def test_token_mirror(self) -> None:
        self.proj.upsert_token("tok_abc", {"owner": "rohan", "active": True})
        tok = self.proj.get_token("tok_abc")
        self.assertIsNotNone(tok)
        self.assertEqual(tok["owner"], "rohan")
        self.assertTrue(tok["active"])

        self.assertTrue(self.proj.delete_token("tok_abc"))
        self.assertFalse(self.proj.delete_token("tok_abc"))
        self.assertIsNone(self.proj.get_token("tok_abc"))

    def test_continue_watching_and_flush_analytics(self) -> None:
        self.proj.record_watch_progress(
            "tok_1",
            "tt0133093",
            media_type="movie",
            position_sec=1200,
            duration_sec=2400,
            updated_at=100.0,
        )
        self.proj.record_watch_progress(
            "tok_1",
            "tt0944947",
            media_type="tv",
            season=1,
            episode=2,
            position_sec=900,
            duration_sec=3600,
            updated_at=200.0,
        )

        cw = self.proj.get_continue_watching("tok_1")
        self.assertEqual(len(cw), 2)
        self.assertEqual(cw[0]["media_id"], "tt0944947")
        self.assertEqual(cw[0]["progress_pct"], 25.0)
        self.assertTrue(cw[0]["dirty"])

        # Failing sink must leave rows dirty for retry.
        def failing_sink(_rows):
            raise RuntimeError("mongo down")

        with self.assertRaises(RuntimeError):
            self.proj.flush_pending_analytics(sink=failing_sink)

        captured = []
        flushed = self.proj.flush_pending_analytics(sink=captured.extend)
        self.assertEqual(len(flushed), 2)
        self.assertEqual(len(captured), 2)
        self.assertEqual(self.proj.flush_pending_analytics(), [])

        cw_after = self.proj.get_continue_watching("tok_1")
        self.assertFalse(any(row["dirty"] for row in cw_after))

    def test_atomic_rebuild(self) -> None:
        self.proj.upsert_media({"media_id": "old_item", "title": "Stale Movie"})
        self.proj.upsert_token("old_tok", {"owner": "old"})

        counts = self.proj.atomic_rebuild(
            media_items=[
                {"media_id": "new_1", "media_type": "movie", "title": "Inception", "auto_tags": "dream"},
            ],
            tokens=[
                {"token": "new_tok", "owner": "alice", "active": True},
            ],
            continue_watching=[
                {"token": "new_tok", "media_id": "new_1", "position_sec": 30, "duration_sec": 120},
            ],
            watermark="2026-12-25T20:00:00Z",
        )
        self.assertEqual(counts["media"], 1)
        self.assertEqual(counts["tokens"], 1)
        self.assertEqual(counts["continue_watching"], 1)

        self.assertIsNone(self.proj.get_media("old_item"))
        self.assertIsNone(self.proj.get_token("old_tok"))
        self.assertEqual(self.proj.get_media("new_1")["title"], "Inception")
        self.assertEqual(self.proj.search_media_fts("dream")[0]["media_id"], "new_1")
        self.assertEqual(self.proj.get_token("new_tok")["owner"], "alice")
        self.assertEqual(self.proj.get_watermark(), "2026-12-25T20:00:00Z")

        # PRAGMAs remain enforced after atomic swap.
        pragmas = self.proj.get_pragmas()
        self.assertEqual(int(pragmas["mmap_size"]), 0)
        self.assertEqual(int(pragmas["cache_size"]), -8000)

    def test_dataplane_client_graceful_fallback(self) -> None:
        missing_sock = os.path.join(self._tmpdir.name, "nonexistent.sock")

        async def _run():
            async with DataplaneClient(socket_path=missing_sock, secret="test-secret") as client:
                self.assertFalse(client.is_socket_present)
                self.assertIsNone(await client.health())
                self.assertIsNone(await client.get_stats())
                self.assertIsNone(await client.get_metrics())
                self.assertIsNone(await client.probe_file("abc"))
                self.assertIsNone(await client.warm_hint("abc", offset=0, length=1024))

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()

import tempfile
import time
import types
import unittest
from pathlib import Path
from unittest.mock import patch

from Backend.helper import custom_dl, manual_add, spill_cache


class PeakCeilingTests(unittest.IsolatedAsyncioTestCase):
    def test_is_client_healthy_checks_connected_and_dispatcher(self):
        good = types.SimpleNamespace(
            is_connected=True,
            is_initialized=True,
            no_updates=False,
            dispatcher=types.SimpleNamespace(is_started=True),
        )
        dead_conn = types.SimpleNamespace(
            is_connected=False,
            is_initialized=True,
            no_updates=True,
        )
        stopped_disp = types.SimpleNamespace(
            is_connected=True,
            is_initialized=True,
            no_updates=False,
            dispatcher=types.SimpleNamespace(is_started=False),
        )
        worker_no_updates = types.SimpleNamespace(
            is_connected=True,
            is_initialized=True,
            no_updates=True,
            dispatcher=types.SimpleNamespace(is_started=False),
        )
        self.assertTrue(custom_dl._is_client_healthy(good))
        self.assertFalse(custom_dl._is_client_healthy(dead_conn))
        self.assertFalse(custom_dl._is_client_healthy(stopped_disp))
        self.assertTrue(custom_dl._is_client_healthy(worker_no_updates))

    def test_is_editable_channel_message_skips_forwards(self):
        normal = types.SimpleNamespace(
            forward_date=None,
            forward_from=None,
            forward_from_chat=None,
            forward_origin=None,
            forward_sender_name=None,
        )
        fwd_chat = types.SimpleNamespace(
            forward_date=None,
            forward_from=None,
            forward_from_chat=types.SimpleNamespace(id=-100123),
            forward_origin=None,
            forward_sender_name=None,
        )
        fwd_origin = types.SimpleNamespace(
            forward_date=None,
            forward_from=None,
            forward_from_chat=None,
            forward_origin=object(),
            forward_sender_name=None,
        )
        self.assertTrue(manual_add._is_editable_channel_message(normal))
        self.assertFalse(manual_add._is_editable_channel_message(fwd_chat))
        self.assertFalse(manual_add._is_editable_channel_message(fwd_origin))
        self.assertFalse(manual_add._is_editable_channel_message(None))

    async def test_spill_is_range_covered_counts_hits_and_refreshes_lru(self):
        from Backend.config import Telegram
        from Backend.helper import disk_cache

        with tempfile.TemporaryDirectory() as tmp:
            with (
                patch.object(Telegram, "SPILL_CACHE_ENABLED", True),
                patch.object(Telegram, "SPILL_CACHE_MAX_GB", 1.0),
                patch.object(Telegram, "DISK_CACHE_ENABLED", True),
                patch.object(disk_cache.Telegram, "DISK_CACHE_DIR", tmp),
            ):
                spill_cache._extents.clear()
                spill_cache._spill_hits = 0
                spill_cache._spill_misses = 0
                spill_cache._swept_at_startup = True

                await spill_cache._handle_write((-1009, 42, "uid-hit", 0, b"X" * 2048))
                entry = spill_cache._extents[(-1009, 42, "uid-hit")]
                entry["last_touch"] = 1000.0
                before = time.time()

                self.assertTrue(await spill_cache.is_range_covered(-1009, 42, "uid-hit", 0, 1024))
                self.assertGreaterEqual(entry["last_touch"], before - 1.0)
                self.assertEqual(spill_cache._spill_hits, 1)

                self.assertFalse(await spill_cache.is_range_covered(-1009, 42, "uid-hit", 4096, 8192))
                self.assertEqual(spill_cache._spill_misses, 1)


if __name__ == "__main__":
    unittest.main()

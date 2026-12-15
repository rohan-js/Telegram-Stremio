"""Property-based tests for streaming helpers and database identity/dedup keys."""

import json
import random
import time
import unittest
from collections import deque

from fastapi import HTTPException

from Backend.fastapi.routes import stream_routes
from Backend.fastapi.routes.stream_routes import (
    _TITLE_CACHE_MAX,
    _prune_title_cache,
    _title_cache,
    make_json_safe,
    parse_range_header,
)
from Backend.helper.database import Database

try:
    from hypothesis import HealthCheck, given, settings, strategies as st

    HAS_HYPOTHESIS = True
except ImportError:
    HAS_HYPOTHESIS = False


def _make_db_instance() -> Database:
    """Create a bare Database instance without opening MongoDB connections."""
    return Database.__new__(Database)


class StreamRangePropertyTests(unittest.TestCase):
    def _assert_valid_range(self, file_size: int, start: int, end: int):
        s, e = parse_range_header(f"bytes={start}-{end}", file_size)
        self.assertGreaterEqual(s, 0)
        self.assertLessEqual(s, e)
        self.assertLess(e, file_size)
        self.assertEqual(s, start)
        self.assertEqual(e, min(end, file_size - 1))

    def _assert_open_ended_range(self, file_size: int, start: int):
        s, e = parse_range_header(f"bytes={start}-", file_size)
        self.assertEqual(s, start)
        self.assertEqual(e, file_size - 1)

    def _assert_suffix_range(self, file_size: int, suffix: int):
        s, e = parse_range_header(f"bytes=-{suffix}", file_size)
        self.assertEqual(s, max(0, file_size - suffix))
        self.assertEqual(e, file_size - 1)
        self.assertLessEqual(s, e)

    if HAS_HYPOTHESIS:

        @given(
            file_size=st.integers(min_value=1, max_value=10**12),
            raw_a=st.integers(min_value=0, max_value=10**12),
            raw_b=st.integers(min_value=0, max_value=10**12),
        )
        @settings(max_examples=100)
        def test_closed_range_properties(self, file_size: int, raw_a: int, raw_b: int):
            start = raw_a % file_size
            end = start + (raw_b % (file_size * 2))
            self._assert_valid_range(file_size, start, end)

        @given(
            file_size=st.integers(min_value=1, max_value=10**12),
            raw_start=st.integers(min_value=0, max_value=10**12),
        )
        @settings(max_examples=100)
        def test_open_and_suffix_range_properties(self, file_size: int, raw_start: int):
            start = raw_start % file_size
            self._assert_open_ended_range(file_size, start)
            suffix = (raw_start % (file_size * 2)) + 1
            self._assert_suffix_range(file_size, suffix)

    else:

        def test_closed_open_and_suffix_range_properties(self):
            rng = random.Random(42)
            for _ in range(150):
                file_size = rng.randint(1, 10**12)
                start = rng.randint(0, file_size - 1)
                end = start + rng.randint(0, file_size)
                self._assert_valid_range(file_size, start, end)
                self._assert_open_ended_range(file_size, start)
                suffix = rng.randint(1, file_size * 2)
                self._assert_suffix_range(file_size, suffix)

    def test_empty_and_invalid_ranges(self):
        rng = random.Random(99)
        for _ in range(50):
            file_size = rng.randint(1, 10**9)
            self.assertEqual(parse_range_header("", file_size), (0, file_size - 1))
            with self.assertRaises(HTTPException) as ctx:
                parse_range_header(f"bytes={file_size}-{file_size + 10}", file_size)
            self.assertEqual(ctx.exception.status_code, 416)
            with self.assertRaises(HTTPException) as ctx2:
                parse_range_header("bytes=bad-range", file_size)
            self.assertEqual(ctx2.exception.status_code, 416)


class TitleCachePropertyTests(unittest.TestCase):
    def setUp(self):
        self._backup = dict(_title_cache)
        _title_cache.clear()

    def tearDown(self):
        _title_cache.clear()
        _title_cache.update(self._backup)

    def test_prune_title_cache_size_and_expiry_invariant(self):
        rng = random.Random(123)
        now = time.time()
        for trial in range(10):
            _title_cache.clear()
            total = _TITLE_CACHE_MAX + rng.randint(1, 300)
            expired_keys = set()
            for i in range(total):
                if rng.random() < 0.35:
                    exp = now - rng.uniform(1.0, 500.0)
                    expired_keys.add(f"k-{trial}-{i}")
                else:
                    exp = now + rng.uniform(10.0, 1000.0)
                _title_cache[f"k-{trial}-{i}"] = (f"title-{i}", exp)

            _prune_title_cache()
            self.assertLessEqual(len(_title_cache), _TITLE_CACHE_MAX)
            # If unexpired entries >= _TITLE_CACHE_MAX, no expired entries should survive
            unexpired_total = total - len(expired_keys)
            if unexpired_total >= _TITLE_CACHE_MAX:
                self.assertTrue(expired_keys.isdisjoint(_title_cache.keys()))
            self.assertIs(_title_cache, stream_routes._title_cache)


class JsonSafePropertyTests(unittest.TestCase):
    def _assert_json_roundtrip(self, obj):
        safe = make_json_safe(obj)
        dumped = json.dumps(safe)
        self.assertIsInstance(dumped, str)

    if HAS_HYPOTHESIS:

        @given(
            st.recursive(
                st.one_of(
                    st.none(),
                    st.booleans(),
                    st.integers(),
                    st.floats(allow_nan=False, allow_infinity=False),
                    st.text(max_size=12),
                    st.binary(max_size=12),
                ),
                lambda children: st.one_of(
                    st.lists(children, max_size=3),
                    st.tuples(children),
                    st.dictionaries(st.text(max_size=8), children, max_size=3),
                ),
                max_leaves=8,
            )
        )
        @settings(max_examples=50, suppress_health_check=[HealthCheck.too_slow])
        def test_make_json_safe_arbitrary_nested(self, obj):
            self._assert_json_roundtrip(obj)

    else:

        def test_make_json_safe_arbitrary_nested(self):
            rng = random.Random(7)
            samples = [
                deque([1, b"abc", {2, 3}, (4, 5)]),
                {"bytes": b"\xff\xfe\xfd", "set": {"a", "b"}, "tuple": (1, 2), "deque": deque([None, True])},
                [{"nested": deque([(b"x", {1, 2})])}],
            ]
            for _ in range(50):
                samples.append(
                    {
                        "k": deque([rng.randint(0, 100), bytes([rng.randint(0, 255) for _ in range(4)])]),
                        "s": {rng.randint(0, 50), rng.randint(51, 100)},
                        "t": (rng.random(), "ok"),
                    }
                )
            for sample in samples:
                self._assert_json_roundtrip(sample)


class DatabaseIdentityPropertyTests(unittest.TestCase):
    def setUp(self):
        self.db = _make_db_instance()

    def test_same_source_identity_invariants(self):
        rng = random.Random(2026)
        for i in range(60):
            h = f"{rng.getrandbits(160):040x}"
            q1 = {"source_type": "torrent", "info_hash": h.lower(), "file_idx": i % 5}
            q2 = {"source_type": "torrent", "info_hash": h.upper(), "file_idx": i % 5}
            q_diff = {"source_type": "torrent", "info_hash": h.lower(), "file_idx": (i % 5) + 1}
            self.assertTrue(self.db._same_source_identity(q1, q2))
            self.assertEqual(self.db._duplicate_key_for_quality(q1), self.db._duplicate_key_for_quality(q2))
            self.assertFalse(self.db._same_source_identity(q1, q_diff))
            self.assertNotEqual(self.db._duplicate_key_for_quality(q1), self.db._duplicate_key_for_quality(q_diff))

            tg1 = {"source_type": "telegram", "id": f"enc-{i}"}
            tg2 = {"source_type": "telegram", "id": f"enc-{i}"}
            self.assertTrue(self.db._same_source_identity(tg1, tg2))
            self.assertEqual(self.db._duplicate_key_for_quality(tg1), self.db._duplicate_key_for_quality(tg2))

            vps1 = {"source_type": "local_vps", "local_rel_path": f"/movies\\item_{i}.mkv"}
            vps2 = {"source_type": "local_vps", "local_rel_path": f"movies/item_{i}.mkv"}
            self.assertTrue(self.db._same_source_identity(vps1, vps2))

            empty_q = {"source_type": "telegram"}
            self.assertFalse(self.db._same_source_identity(empty_q, empty_q))


if __name__ == "__main__":
    unittest.main()

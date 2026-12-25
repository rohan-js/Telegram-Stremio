import os
import struct
import tempfile
import unittest

from Backend.helper import gemini_matcher
from Backend.helper.db.media import apply_audio_slot_dedupe
from Backend.helper.iptv import _normalize_stream_labels
from Backend.helper.metadata_matcher import (
    MatchCandidate,
    MatchDecision,
    MatchIntent,
    choose_best_candidate,
    collapse_indic_vowels,
    title_similarity,
)
from Backend.helper.modal import QualityDetail
from Backend.helper.oshash import (
    OSHASH_CHUNK_SIZE,
    OSHASH_MIN_FILE_SIZE,
    compute_oshash,
    compute_oshash_from_file,
)


def _pattern_block(seed: int) -> bytes:
    """Create a deterministic non-repeating 64 KiB block."""
    words = [((seed + i * 2654435761) & 0xFFFFFFFFFFFFFFFF) for i in range(OSHASH_CHUNK_SIZE // 8)]
    return struct.pack(f"<{len(words)}Q", *words)


class Phase3OSHashTests(unittest.TestCase):
    def test_valid_hash_matches_reference_algorithm(self):
        head = _pattern_block(1)
        tail = _pattern_block(2)
        file_size = OSHASH_MIN_FILE_SIZE + 4096
        expected = (
            file_size
            + sum(struct.unpack(f"<{OSHASH_CHUNK_SIZE // 8}Q", head))
            + sum(struct.unpack(f"<{OSHASH_CHUNK_SIZE // 8}Q", tail))
        ) & 0xFFFFFFFFFFFFFFFF
        self.assertEqual(compute_oshash(file_size, head, tail), f"{expected:016x}")

    def test_safety_guards(self):
        good_head = _pattern_block(10)
        good_tail = _pattern_block(20)
        # 1. fileSize < 128 KiB
        self.assertIsNone(compute_oshash(OSHASH_MIN_FILE_SIZE - 1, good_head, good_tail))
        # 2. short head/tail blocks
        self.assertIsNone(compute_oshash(OSHASH_MIN_FILE_SIZE, good_head[:-1], good_tail))
        self.assertIsNone(compute_oshash(OSHASH_MIN_FILE_SIZE, good_head, good_tail[:-1]))
        # 3. repeated 8-byte pattern (zeros, 0xFF, arbitrary 8-byte word)
        self.assertIsNone(compute_oshash(OSHASH_MIN_FILE_SIZE, b"\x00" * OSHASH_CHUNK_SIZE, good_tail))
        self.assertIsNone(compute_oshash(OSHASH_MIN_FILE_SIZE, good_head, b"\xff" * OSHASH_CHUNK_SIZE))
        repeated = b"\x01\x02\x03\x04\x05\x06\x07\x08" * (OSHASH_CHUNK_SIZE // 8)
        self.assertIsNone(compute_oshash(OSHASH_MIN_FILE_SIZE, repeated, good_tail))

    def test_compute_oshash_from_file_slices_larger_buffers(self):
        head = _pattern_block(3)
        tail = _pattern_block(4)
        self.assertEqual(
            compute_oshash(OSHASH_MIN_FILE_SIZE + 100, head + b"EXTRA", b"PRE" + tail),
            compute_oshash(OSHASH_MIN_FILE_SIZE + 100, head, tail),
        )
        with tempfile.NamedTemporaryFile(delete=False) as tf:
            tf.write(head)
            tf.write(b"\xaa" * 1024)
            tf.write(tail)
            path = tf.name
        try:
            self.assertEqual(
                compute_oshash_from_file(path),
                compute_oshash(len(head) + 1024 + len(tail), head, tail),
            )
        finally:
            os.unlink(path)

    def test_quality_detail_accepts_optional_video_hash(self):
        qd = QualityDetail(
            quality="1080p",
            id="abc",
            name="Movie.1080p.mkv",
            size="1.5 GB",
            video_hash="0123456789abcdef",
        )
        self.assertEqual(qd.video_hash, "0123456789abcdef")


class Phase3IndicMatchingTests(unittest.TestCase):
    def test_indic_vowel_collapsing_boosts_transliteration_variants(self):
        self.assertEqual(collapse_indic_vowels("Maalakha"), "malakha")
        self.assertEqual(collapse_indic_vowels("Premam"), "premam")
        self.assertEqual(collapse_indic_vowels("Koode"), "kude")
        self.assertEqual(collapse_indic_vowels("Poomaram"), "pumaram")
        self.assertEqual(collapse_indic_vowels("Neelakasham"), "nilakasham")
        self.assertGreaterEqual(title_similarity("Machante Maalakha", "Machante Malakha"), 96.0)
        self.assertGreaterEqual(title_similarity("Neela", "Nila"), 96.0)

    def test_container_languages_and_forced_llm_rerank_hint(self):
        intent = MatchIntent(
            raw_title="Title.2024.1080p.mkv",
            clean_title="title",
            year=2024,
            media_type="movie",
            title_variants=["title"],
            container_languages=["ml"],
        )
        decision = choose_best_candidate(
            intent,
            [
                MatchCandidate("tmdb", "Title", 2024, "movie", tmdb_id=1, original_language="ml"),
                MatchCandidate("tmdb", "Title", 2024, "movie", tmdb_id=2, original_language="ta"),
            ],
        )
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.tmdb_id, 1)
        self.assertTrue((decision.extra or {}).get("force_llm_rerank"))

    def test_should_use_gemini_escalates_on_indic_language_mismatch(self):
        old_enabled = gemini_matcher.Telegram.GEMINI_MATCHER_ENABLED
        old_key = gemini_matcher.Telegram.GEMINI_API_KEY
        old_model = gemini_matcher.Telegram.GEMINI_MATCHER_MODEL
        gemini_matcher.Telegram.GEMINI_MATCHER_ENABLED = True
        gemini_matcher.Telegram.GEMINI_API_KEY = "test-key"
        gemini_matcher.Telegram.GEMINI_MATCHER_MODEL = "gemini-test"
        try:
            decision = MatchDecision(
                True,
                MatchCandidate("tmdb", "Same", 2024, "movie", tmdb_id=1, original_language="ml"),
                130.0,
                "accepted",
                [
                    {"source": "tmdb", "title": "Same", "year": 2024, "media_type": "movie", "tmdb_id": 1, "original_language": "ml", "score": 130.0},
                    {"source": "tmdb", "title": "Same", "year": 2024, "media_type": "movie", "tmdb_id": 2, "original_language": "hi", "score": 90.0},
                ],
            )
            self.assertTrue(gemini_matcher.should_use_gemini(decision))
        finally:
            gemini_matcher.Telegram.GEMINI_MATCHER_ENABLED = old_enabled
            gemini_matcher.Telegram.GEMINI_API_KEY = old_key
            gemini_matcher.Telegram.GEMINI_MATCHER_MODEL = old_model


class Phase3IptvAndDedupeTests(unittest.TestCase):
    def test_normalize_stream_labels_prefers_array_with_singular_fallback(self):
        self.assertEqual(_normalize_stream_labels({"labels": ["Geo-blocked", "Not 24/7", "Geo-blocked"]}), ["Geo-blocked", "Not 24/7"])
        self.assertEqual(_normalize_stream_labels({"label": "Legacy"}), ["Legacy"])
        self.assertEqual(_normalize_stream_labels({}), [])

    def test_audio_slot_dedupe_protects_regional_audio_and_is_non_destructive(self):
        qualities = [
            {
                "id": "eng_best",
                "quality": "1080p",
                "filename": "Movie.2024.1080p.English.WEB-DL.mkv",
                "video_size": 5_000_000_000,
                "recommended": True,
                "source_type": "telegram",
            },
            {
                "id": "ml_keep",
                "quality": "1080p",
                "filename": "Movie.2024.1080p.Malayalam.WEB-DL.mkv",
                "video_size": 2_000_000_000,
                "source_type": "telegram",
            },
            {
                "id": "ml_dup_smaller",
                "quality": "1080p",
                "filename": "Movie.2024.1080p.Malayalam.x265.mkv",
                "video_size": 1_000_000_000,
                "source_type": "telegram",
            },
        ]
        result = apply_audio_slot_dedupe(qualities)
        self.assertEqual(len(qualities), 3)  # never deletes
        self.assertIn("eng_best", result["kept_ids"])
        self.assertIn("ml_keep", result["kept_ids"])
        self.assertEqual(result["hidden_ids"], ["ml_dup_smaller"])
        self.assertFalse(qualities[1].get("hidden_from_stremio", False))
        self.assertTrue(qualities[2].get("hidden_from_stremio", False))
        self.assertTrue(qualities[2].get("flagged_duplicate", False))


if __name__ == "__main__":
    unittest.main()

import os
import struct
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from Backend.helper import episode_maps, metadata as meta_mod, requests_manager, subtitles
from Backend.pyrofork.plugins.reciever import parse_container_media_info


def _ebml_elem(eid_bytes: bytes, payload: bytes) -> bytes:
    n = len(payload)
    if n < 0x7F:
        size_bytes = bytes([0x80 | n])
    elif n < 0x3FFF:
        size_bytes = struct.pack(">H", 0x4000 | n)
    else:
        size_bytes = struct.pack(">I", 0x10000000 | n)
    return eid_bytes + size_bytes + payload


def _build_synthetic_mkv() -> bytes:
    ebml_hdr = _ebml_elem(b"\x1a\x45\xdf\xa3", _ebml_elem(b"\x42\x82", b"matroska"))
    info = _ebml_elem(
        b"\x15\x49\xa9\x66",
        _ebml_elem(b"\x2a\xd7\xb1", struct.pack(">I", 1_000_000))
        + _ebml_elem(b"\x44\x89", struct.pack(">f", 125000.0)),
    )
    colour = _ebml_elem(b"\x55\xb0", _ebml_elem(b"\x55\xbb", bytes([16])))
    video_tbl = _ebml_elem(
        b"\xe0",
        _ebml_elem(b"\xb0", struct.pack(">H", 1920))
        + _ebml_elem(b"\xba", struct.pack(">H", 1080))
        + colour,
    )
    v_track = _ebml_elem(
        b"\xae",
        _ebml_elem(b"\x83", bytes([1]))
        + _ebml_elem(b"\x86", b"V_MPEGH/ISO/HEVC")
        + _ebml_elem(b"\x22\xb5\x9c", b"jpn")
        + video_tbl,
    )
    audio_tbl = _ebml_elem(b"\xe1", _ebml_elem(b"\x9f", bytes([6])))
    a_track = _ebml_elem(
        b"\xae",
        _ebml_elem(b"\x83", bytes([2]))
        + _ebml_elem(b"\x86", b"A_EAC3")
        + _ebml_elem(b"\x22\xb5\x9c", b"eng")
        + audio_tbl,
    )
    tracks = _ebml_elem(b"\x16\x54\xae\x6b", v_track + a_track)
    segment = _ebml_elem(b"\x18\x53\x80\x67", info + tracks)
    return ebml_hdr + segment


def _mp4_box(btype: bytes, payload: bytes) -> bytes:
    return struct.pack(">I", 8 + len(payload)) + btype + payload


def _encode_mp4_lang(lang: str) -> int:
    c1, c2, c3 = (ord(ch) - 0x60 for ch in lang[:3])
    return (c1 << 10) | (c2 << 5) | c3


def _build_synthetic_mp4() -> tuple[bytes, bytes]:
    ftyp = _mp4_box(b"ftyp", b"isom\x00\x00\x02\x00isom")
    # mvhd version 0: 4 bytes ver/flags + 8 bytes ctime/mtime + timescale(4) + duration(4)
    mvhd_payload = b"\x00" * 12 + struct.pack(">II", 1000, 90500) + b"\x00" * 76
    mvhd = _mp4_box(b"mvhd", mvhd_payload)

    # Video track
    v_mdhd = _mp4_box(b"mdhd", b"\x00" * 20 + struct.pack(">H", _encode_mp4_lang("jpn")) + b"\x00\x00")
    v_hdlr = _mp4_box(b"hdlr", b"\x00" * 8 + b"vide" + b"\x00" * 12)
    colr = _mp4_box(b"colr", b"nclx" + struct.pack(">HHH", 9, 18, 9))
    avc1_body = b"\x00" * 24 + struct.pack(">HH", 1280, 720) + b"\x00" * 50 + colr
    avc1 = _mp4_box(b"avc1", avc1_body)
    v_stsd = _mp4_box(b"stsd", b"\x00" * 4 + struct.pack(">I", 1) + avc1)
    v_stbl = _mp4_box(b"stbl", v_stsd)
    v_minf = _mp4_box(b"minf", v_stbl)
    v_mdia = _mp4_box(b"mdia", v_mdhd + v_hdlr + v_minf)
    v_trak = _mp4_box(b"trak", v_mdia)

    # Audio track
    a_mdhd = _mp4_box(b"mdhd", b"\x00" * 20 + struct.pack(">H", _encode_mp4_lang("eng")) + b"\x00\x00")
    a_hdlr = _mp4_box(b"hdlr", b"\x00" * 8 + b"soun" + b"\x00" * 12)
    mp4a_body = b"\x00" * 16 + struct.pack(">H", 2) + b"\x00" * 10
    mp4a = _mp4_box(b"mp4a", mp4a_body)
    a_stsd = _mp4_box(b"stsd", b"\x00" * 4 + struct.pack(">I", 1) + mp4a)
    a_stbl = _mp4_box(b"stbl", a_stsd)
    a_minf = _mp4_box(b"minf", a_stbl)
    a_mdia = _mp4_box(b"mdia", a_mdhd + a_hdlr + a_minf)
    a_trak = _mp4_box(b"trak", a_mdia)

    moov = _mp4_box(b"moov", mvhd + v_trak + a_trak)
    return ftyp, moov


class CeilingContentTests(unittest.IsolatedAsyncioTestCase):
    def test_ebml_header_parser(self):
        mkv = _build_synthetic_mkv()
        info = parse_container_media_info(mkv)
        self.assertIsNotNone(info)
        self.assertEqual(info["width"], 1920)
        self.assertEqual(info["height"], 1080)
        self.assertEqual(info["video_codec"], "hevc")
        self.assertTrue(info["hdr"])
        self.assertEqual(info["audio_codec"], "eac3")
        self.assertEqual(info["audio_channels"], 6)
        self.assertEqual(info["languages"], ["jpn", "eng"])
        self.assertEqual(info["duration_sec"], 125.0)

    def test_isobmff_header_and_tail_moov_parser(self):
        ftyp, moov = _build_synthetic_mp4()
        info_head = parse_container_media_info(ftyp + moov)
        self.assertIsNotNone(info_head)
        self.assertEqual(info_head["width"], 1280)
        self.assertEqual(info_head["height"], 720)
        self.assertEqual(info_head["video_codec"], "h264")
        self.assertTrue(info_head["hdr"])
        self.assertEqual(info_head["audio_codec"], "aac")
        self.assertEqual(info_head["audio_channels"], 2)
        self.assertEqual(info_head["languages"], ["jpn", "eng"])
        self.assertEqual(info_head["duration_sec"], 90.5)

        info_tail = parse_container_media_info(ftyp, b"\x00\x00\x00\x00" + moov)
        self.assertIsNotNone(info_tail)
        self.assertEqual(info_tail["width"], 1280)
        self.assertEqual(info_tail["video_codec"], "h264")

    def test_episode_maps_idle_eviction(self):
        episode_maps._anime_lists[1] = episode_maps.AnimeListEntry(anidb_id=1, name="One Piece")
        episode_maps._anime_lists_by_imdb["tt0388629"] = [episode_maps._anime_lists[1]]
        episode_maps._anime_lists_loaded_at = 1000.0
        episode_maps._anime_lists_last_used_at = 1000.0
        episode_maps._anibridge["anidb:1"] = {"tvdb_show:81797:s23": {"1172": "17"}}
        episode_maps._anibridge_loaded_at = 1000.0
        episode_maps._anibridge_last_used_at = 1000.0

        before = episode_maps.evict_idle_caches(now=1500.0)
        self.assertFalse(before["anime_lists"])
        self.assertFalse(before["anibridge"])
        self.assertEqual(len(episode_maps._anime_lists), 1)

        after = episode_maps.evict_idle_caches(now=1901.0)
        self.assertTrue(after["anime_lists"])
        self.assertTrue(after["anibridge"])
        self.assertEqual(len(episode_maps._anime_lists), 0)
        self.assertEqual(len(episode_maps._anime_lists_by_imdb), 0)
        self.assertEqual(len(episode_maps._anibridge), 0)

    async def test_absolute_episode_routing_to_anime_branch(self):
        self.assertEqual(meta_mod.extract_absolute_episode("One Piece - 1172 1080p.mkv"), 1172)
        self.assertTrue(meta_mod.is_absolute_episode({}, "One Piece - 1172 1080p.mkv"))
        self.assertEqual(meta_mod.clean_anime_search_title("One Piece - 1172", 1172), "One Piece")

        anime_payload = {
            "tmdb_id": 37854,
            "imdb_id": "tt0388629",
            "title": "One Piece",
            "media_type": "tv",
            "season_number": 23,
            "episode_number": 17,
            "is_anime": True,
        }
        with patch.object(meta_mod, "_is_anime_channel", return_value=True), \
             patch.object(meta_mod, "encode_string", AsyncMock(return_value="enc")), \
             patch.object(meta_mod, "fetch_anime_metadata", AsyncMock(return_value=anime_payload)) as mock_anime, \
             patch.object(meta_mod, "fetch_movie_metadata", AsyncMock()) as mock_movie:
            res = await meta_mod.metadata("One Piece - 1172 1080p.mkv", 12345, 99)
        self.assertIsNotNone(res)
        self.assertEqual(res["media_type"], "tv")
        self.assertEqual(res["season_number"], 23)
        self.assertEqual(res["episode_number"], 17)
        mock_anime.assert_awaited_once()
        mock_movie.assert_not_awaited()

    def test_audio_channel_tokens_not_parsed_as_absolute_episode(self):
        fn = "Ramayana_2026_Malayalam_DS4K_1080p_JHS_WEB_Rip_E_AC3_5_1_10bit_HEVC.mkv"
        self.assertIsNone(meta_mod.extract_absolute_episode(fn))
        self.assertFalse(meta_mod.is_absolute_episode({}, fn))

    async def test_requester_user_ids_notification_dedupe(self):
        fake_docs = []

        class FakeCursor:
            def __init__(self, items):
                self._items = items

            async def to_list(self, _):
                return list(self._items)

        class FakeColl:
            def find(self, _query):
                return FakeCursor(fake_docs)

            async def find_one(self, _query):
                return fake_docs[0] if fake_docs else None

            async def insert_one(self, doc):
                doc["_id"] = "req-1"
                fake_docs.append(doc)

            async def update_many(self, _query, update):
                for d in fake_docs:
                    d.update(update.get("$set", {}))

            async def update_one(self, _query, update):
                for d in fake_docs:
                    if "$addToSet" in update:
                        for k, v in update["$addToSet"].items():
                            arr = d.setdefault(k, [])
                            vals = v.get("$each", [v]) if isinstance(v, dict) and "$each" in v else [v]
                            for item in vals:
                                if item not in arr:
                                    arr.append(item)

        fake_coll = FakeColl()
        fake_bot = MagicMock()
        fake_bot.send_message = AsyncMock()
        with patch.object(requests_manager, "requests_enabled", return_value=True), \
             patch.object(requests_manager, "_rate_ok", return_value=True), \
             patch.object(requests_manager, "media_exists", AsyncMock(return_value=False)), \
             patch.object(requests_manager, "_coll", return_value=fake_coll), \
             patch("Backend.pyrofork.bot.StreamBot", fake_bot):
            res1 = await requests_manager.submit_request(
                media_type="movie",
                tmdb_id=100,
                imdb_id="tt0100000",
                title="Test Movie",
                year=2024,
                poster="",
                client_ip="1.2.3.4",
                user_id=777,
            )
            self.assertTrue(res1["ok"])
            self.assertEqual(fake_docs[0]["requester_user_ids"], [777])

            await requests_manager.mark_uploaded_for_media(
                {"media_type": "movie", "imdb_id": "tt0100000", "title": "Test Movie", "year": 2024}
            )
            await requests_manager.mark_uploaded_for_media(
                {"media_type": "movie", "imdb_id": "tt0100000", "title": "Test Movie", "year": 2024}
            )
            self.assertEqual(fake_bot.send_message.await_count, 1)
            self.assertEqual(fake_docs[0]["notified_user_ids"], [777])

    async def test_external_subtitles_bounded_dict_fallback(self):
        subtitles._EXTERNAL_SUB_CACHE.clear()
        with patch.dict(os.environ, {"OPENSUBTITLES_API_KEY": "", "SUBDL_API_KEY": ""}, clear=False):
            empty = await subtitles.fetch_external_subtitles("tt0133093", "movie")
            self.assertEqual(empty, [])

        subtitles._EXTERNAL_SUB_CACHE[("tt0133093", "movie", None, None)] = (
            time.time(),
            [{"id": "os-1", "url": "https://example.com/1.srt", "lang": "en", "source": "opensubtitles"}],
        )
        cached = await subtitles.fetch_external_subtitles("tt0133093", "movie")
        self.assertEqual(len(cached), 1)
        self.assertEqual(cached[0]["id"], "os-1")


if __name__ == "__main__":
    unittest.main()

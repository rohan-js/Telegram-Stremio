import time
import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import HTTPException
from starlette.requests import Request
from starlette.responses import Response

from Backend.config import Telegram
from Backend.fastapi.routes import nuvio_collections, stremio_routes
from Backend.fastapi.security import tokens as token_security
from Backend.helper import analytics
from Backend.helper.database import Database
from Backend.helper.settings_manager import DEFAULTS, Settings, SettingsManager


def _dummy_request(path: str = "/stremio/tok/manifest.json") -> Request:
    scope = {
        "type": "http",
        "method": "GET",
        "path": path,
        "headers": [(b"user-agent", b"Stremio/4.4")],
        "client": ("203.0.113.10", 12345),
    }
    return Request(scope)


class SignedUrlTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._prev_settings = SettingsManager._current
        SettingsManager._current = Settings({"session_secret": "test-secret-xyz"})

    async def asyncTearDown(self):
        SettingsManager._current = self._prev_settings

    def test_hmac_sign_and_verify_valid_expired_tampered(self):
        exp = int(time.time()) + 300
        sig = token_security.sign_stream_url("dl", "tok1", "item9", exp, "sec1")
        self.assertTrue(token_security.verify_stream_signature("dl", "tok1", "item9", exp, sig, "sec1"))
        # Tampered item or sig
        self.assertFalse(token_security.verify_stream_signature("dl", "tok1", "itemX", exp, sig, "sec1"))
        self.assertFalse(token_security.verify_stream_signature("dl", "tok1", "item9", exp, "0" * 64, "sec1"))
        # Expired
        past = int(time.time()) - 10
        past_sig = token_security.sign_stream_url("dl", "tok1", "item9", past, "sec1")
        self.assertFalse(token_security.verify_stream_signature("dl", "tok1", "item9", past, past_sig, "sec1"))

    def test_verify_stream_signature_if_present_backwards_compat(self):
        # Unsigned allowed when require_signed_urls is False
        SettingsManager._current = Settings({"session_secret": "s1", "require_signed_urls": False})
        token_security.verify_stream_signature_if_present("dl", "tok1", "item1", None, None)

        # Unsigned rejected when require_signed_urls is True
        SettingsManager._current = Settings({"session_secret": "s1", "require_signed_urls": True})
        with self.assertRaises(HTTPException) as ctx:
            token_security.verify_stream_signature_if_present("dl", "tok1", "item1", None, None)
        self.assertEqual(ctx.exception.status_code, 403)

        # Valid signature passes even when require_signed_urls is True
        exp = int(time.time()) + 120
        sig = token_security.sign_stream_url("dl", "tok1", "item1", exp, "s1")
        token_security.verify_stream_signature_if_present("dl", "tok1", "item1", exp, sig)

        # Expired or tampered rejected with 403 even when require_signed_urls is False
        SettingsManager._current = Settings({"session_secret": "s1", "require_signed_urls": False})
        with self.assertRaises(HTTPException) as ctx2:
            token_security.verify_stream_signature_if_present("dl", "tok1", "item1", exp, "bad")
        self.assertEqual(ctx2.exception.status_code, 403)

    async def test_streams_and_subtitles_signing_toggle(self):
        fake_media = {
            "imdb_id": "tt0111161",
            "title": "Test Movie",
            "media_type": "movie",
            "visibility": "public",
            "telegram": [{"id": "enc123", "name": "Movie.1080p.mkv", "quality": "1080p", "size": "2 GB"}],
        }
        fake_subs = [
            {"msg_id": 11, "name": "eng.srt", "lang_label": "English", "lang_code": "eng", "encoded": "subenc1"}
        ]
        fake_db = SimpleNamespace(
            get_media_details=AsyncMock(return_value=fake_media),
        )
        token_data = {"token": "tokA", "name": "Alice", "user_id": 10}

        with patch.object(stremio_routes, "db", fake_db), patch.object(
            stremio_routes, "get_subtitles_for", AsyncMock(return_value=fake_subs)
        ), patch.object(stremio_routes, "record_client", AsyncMock()):
            SettingsManager._current = Settings({"session_secret": "s1", "signed_urls_enabled": False})
            res_plain = await stremio_routes.get_streams(_dummy_request(), "tokA", "movie", "tt0111161", Response(), token_data)
            self.assertNotIn("sig=", res_plain["streams"][0]["url"])
            subs_plain = await stremio_routes.get_subtitles("tokA", "movie", "tt0111161", None, token_data)
            self.assertNotIn("sig=", subs_plain["subtitles"][0]["url"])

            SettingsManager._current = Settings({"session_secret": "s1", "signed_urls_enabled": True, "signed_urls_ttl_sec": 600})
            res_signed = await stremio_routes.get_streams(_dummy_request(), "tokA", "movie", "tt0111161", Response(), token_data)
            self.assertIn("exp=", res_signed["streams"][0]["url"])
            self.assertIn("sig=", res_signed["streams"][0]["url"])
            subs_signed = await stremio_routes.get_subtitles("tokA", "movie", "tt0111161", None, token_data)
            self.assertIn("exp=", subs_signed["subtitles"][0]["url"])
            self.assertIn("sig=", subs_signed["subtitles"][0]["url"])


class ContinueWatchingTests(unittest.IsolatedAsyncioTestCase):
    async def test_database_continue_watching_aggregates_and_hydrates(self):
        agg_rows = [
            {"_id": {"tmdb_id": 101, "db_index": 1, "media_type": "movie"}, "max_completion": 0.45},
            {"_id": {"tmdb_id": 202, "db_index": 1, "media_type": "movie"}, "max_completion": 0.12},
        ]

        class _Cursor:
            async def to_list(self, _limit):
                return agg_rows

        class _Coll:
            def __init__(self):
                self.pipelines = []

            async def aggregate(self, pipeline):
                self.pipelines.append(pipeline)
                return _Cursor()

        coll = _Coll()
        db_obj = Database()
        db_obj.dbs = {"tracking": {"stream_analytics": coll}}
        hydrated = [{"tmdb_id": 101, "title": "M1"}, {"tmdb_id": 202, "title": "M2"}]
        db_obj.get_documents = AsyncMock(return_value=hydrated)

        res = await db_obj.get_continue_watching("personal-tok", media_type="movie", limit=15)
        self.assertEqual(res, hydrated)
        self.assertEqual(coll.pipelines[0][0]["$match"]["token"], "personal-tok")
        self.assertEqual(coll.pipelines[0][3]["$match"]["max_completion"], {"$gte": 0.02, "$lt": 0.90})
        db_obj.get_documents.assert_awaited_once_with([
            {"tmdb_id": 101, "db_index": 1, "media_type": "movie"},
            {"tmdb_id": 202, "db_index": 1, "media_type": "movie"},
        ])

    async def test_continue_watching_skipped_for_shared_tokens(self):
        fake_db = SimpleNamespace(
            get_custom_catalogs=AsyncMock(return_value=[]),
            get_hidden_catalogs=AsyncMock(return_value=[]),
            get_catalog_order=AsyncMock(return_value=[]),
            get_continue_watching=AsyncMock(return_value=[{"imdb_id": "tt1", "title": "In Progress", "media_type": "movie"}]),
        )
        with patch.object(stremio_routes, "db", fake_db), patch.object(
            stremio_routes, "get_iptv_settings", AsyncMock(return_value={"enabled": False})
        ), patch.object(stremio_routes, "record_client", AsyncMock()):
            # Personal token sees continue_watching
            personal = {"token": "ptok", "name": "Alice", "user_id": 42}
            manifest_p = await stremio_routes.get_manifest(_dummy_request(), "ptok", Response(), personal)
            self.assertTrue(any(c["id"] == "continue_watching" for c in manifest_p["catalogs"]))
            cat_p = await stremio_routes.get_catalog("ptok", "movie", "continue_watching", Response(), None, personal)
            self.assertEqual(len(cat_p["metas"]), 1)

            # Shared token (user_id=None) does NOT see continue_watching
            shared = {"token": "stok", "name": "Shared", "user_id": None}
            manifest_s = await stremio_routes.get_manifest(_dummy_request(), "stok", Response(), shared)
            self.assertFalse(any(c["id"] == "continue_watching" for c in manifest_s["catalogs"]))
            cat_s = await stremio_routes.get_catalog("stok", "movie", "continue_watching", Response(), None, shared)
            self.assertEqual(cat_s["metas"], [])


class ParentalFilterTests(unittest.IsolatedAsyncioTestCase):
    async def test_parental_filtering_and_config_save(self):
        token_data = {
            "token": "kidtok",
            "config": {
                "max_certification": "PG",
                "exclude_genres": ["Horror"],
                "kids_only": True,
            },
        }
        kids_movie = {"title": "Toy Story", "genres": ["Animation", "Family"], "certification": "G", "visibility": "public"}
        horror_movie = {"title": "Saw", "genres": ["Horror", "Family"], "certification": "R", "visibility": "public"}
        pg13_movie = {"title": "Action Hero", "genres": ["Family", "Action"], "certification": "PG-13", "visibility": "public"}

        self.assertTrue(stremio_routes._media_visible_to_token(kids_movie, token_data))
        self.assertFalse(stremio_routes._media_visible_to_token(horror_movie, token_data))
        self.assertFalse(stremio_routes._media_visible_to_token(pg13_movie, token_data))
        self.assertFalse(nuvio_collections._nuvio_item_visible({"visibility": "public"}, horror_movie, token_data))
        self.assertTrue(nuvio_collections._nuvio_item_visible({"visibility": "public"}, kids_movie, token_data))

        saved = {}

        async def _set_cfg(tok, cfg):
            saved[tok] = cfg
            return True

        fake_db = SimpleNamespace(set_token_config=_set_cfg)
        with patch.object(stremio_routes, "db", fake_db):
            resp = await stremio_routes.save_addon_config(
                "kidtok",
                {"max_certification": "pg-13", "exclude_genres": ["Horror", "Thriller"], "kids_only": True},
                token_data,
            )
            self.assertTrue(resp["ok"])
            self.assertEqual(saved["kidtok"]["max_certification"], "PG-13")
            self.assertEqual(saved["kidtok"]["exclude_genres"], ["Horror", "Thriller"])
            self.assertTrue(saved["kidtok"]["kids_only"])


class InviteClaimTests(unittest.IsolatedAsyncioTestCase):
    async def test_invite_code_atomic_claim_and_exhaustion(self):
        invite_state = {
            "_id": "inv1",
            "code": "INVITE42",
            "name_prefix": "Guest",
            "max_uses": 1,
            "uses": 0,
            "revoked": False,
            "expires_at": datetime.utcnow() + timedelta(days=2),
            "daily_limit_gb": 10,
            "monthly_limit_gb": 100,
            "subscription_exempt": False,
        }

        class _InviteColl:
            async def find_one_and_update(self, filt, upd, return_document=True):
                if filt.get("code") == invite_state["code"] and not invite_state["revoked"] and invite_state["uses"] < invite_state["max_uses"]:
                    invite_state["uses"] += upd["$inc"]["uses"]
                    return dict(invite_state)
                return None

            async def update_one(self, *_args, **_kwargs):
                return SimpleNamespace(matched_count=1)

        db_obj = Database()
        db_obj.dbs = {"tracking": {"invite_codes": _InviteColl()}}
        db_obj.add_api_token = AsyncMock(return_value={"token": "new-personal-token", "name": "Bob"})

        first = await db_obj.claim_invite_code("INVITE42", viewer_name="Bob")
        self.assertIsNotNone(first)
        self.assertEqual(first["token"]["token"], "new-personal-token")

        second = await db_obj.claim_invite_code("INVITE42", viewer_name="Eve")
        self.assertIsNone(second)

    async def test_invite_api_route(self):
        fake_db = SimpleNamespace(
            claim_invite_code=AsyncMock(
                side_effect=[
                    {"invite": {"code": "C1"}, "token": {"token": "tok999", "name": "Sam"}},
                    None,
                ]
            )
        )
        with patch.object(stremio_routes, "db", fake_db):
            ok = await stremio_routes.claim_invite_api({"code": "C1", "name": "Sam"})
            self.assertTrue(ok["ok"])
            self.assertEqual(ok["token"], "tok999")
            self.assertIn("/stremio/tok999/manifest.json", ok["manifest_url"])

            with self.assertRaises(HTTPException) as ctx:
                await stremio_routes.claim_invite_api({"code": "C1", "name": "Sam"})
            self.assertEqual(ctx.exception.status_code, 404)


class AnomalyGatingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._prev_settings = SettingsManager._current
        SettingsManager._current = Settings({"anomaly_alerts_enabled": True})
        analytics._TOKEN_GEO_HISTORY.clear()

    async def asyncTearDown(self):
        SettingsManager._current = self._prev_settings
        analytics._TOKEN_GEO_HISTORY.clear()

    async def test_household_safe_asn_and_country_gating(self):
        personal_tok = {"token": "ptok1", "name": "Alice", "user_id": 55}
        shared_tok = {"token": "stok1", "name": "Shared", "user_id": None}
        exempt_tok = {"token": "etok1", "name": "autotest-temp", "user_id": 55}

        async def _get_tok(tok):
            return {"ptok1": personal_tok, "stok1": shared_tok, "etok1": exempt_tok}.get(tok)

        fake_db = SimpleNamespace(get_api_token=_get_tok)
        with patch.object(analytics, "db", fake_db), patch.object(
            analytics, "schedule_owner_alert"
        ) as alert_mock:
            # Shared and exempt tokens never alert even on multiple countries/ASNs
            await analytics._check_playback_anomaly("stok1", {"country_code": "US", "asn": "AS1"})
            await analytics._check_playback_anomaly("stok1", {"country_code": "GB", "asn": "AS2"})
            await analytics._check_playback_anomaly("etok1", {"country_code": "US", "asn": "AS1"})
            await analytics._check_playback_anomaly("etok1", {"country_code": "DE", "asn": "AS2"})
            alert_mock.assert_not_called()

            # Personal token: same country with 2 ASNs (e.g. Wi-Fi + mobile) stays quiet
            await analytics._check_playback_anomaly("ptok1", {"country_code": "IN", "asn": "AS100"}, known_country="IN")
            await analytics._check_playback_anomaly("ptok1", {"country_code": "IN", "asn": "AS200"})
            alert_mock.assert_not_called()

            # 3rd distinct ASN within 2h triggers alert
            await analytics._check_playback_anomaly("ptok1", {"country_code": "IN", "asn": "AS300"})
            self.assertEqual(alert_mock.call_count, 1)
            self.assertEqual(alert_mock.call_args.kwargs["key"], "geo-anomaly:ptok1:IN")
            self.assertEqual(alert_mock.call_args.kwargs["cooldown_sec"], 21600)

            # New country also triggers alert
            await analytics._check_playback_anomaly("ptok1", {"country_code": "SG", "asn": "AS400"})
            self.assertEqual(alert_mock.call_count, 2)
            self.assertEqual(alert_mock.call_args.kwargs["key"], "geo-anomaly:ptok1:SG")


class SettingsHotReloadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._prev_settings = SettingsManager._current
        self._saved = {
            "PARALLEL": Telegram.PARALLEL,
            "PRE_FETCH": Telegram.PRE_FETCH,
            "SMART_ROUTING_HEDGE_MAX_CONCURRENT": Telegram.SMART_ROUTING_HEDGE_MAX_CONCURRENT,
            "STREAM_LIST_CACHE_TTL_SEC": Telegram.STREAM_LIST_CACHE_TTL_SEC,
        }

    async def asyncTearDown(self):
        SettingsManager._current = self._prev_settings
        for k, v in self._saved.items():
            setattr(Telegram, k, v)

    async def test_hot_reload_clamping_and_cdn_exclusion(self):
        self.assertNotIn("TELEGRAM_CDN_ENABLED", DEFAULTS)
        self.assertNotIn("telegram_cdn_enabled", DEFAULTS)

        stored = {}

        class _FakeDB:
            async def save_settings(self, data):
                stored.update(data)

        SettingsManager._current = Settings({"admin_username": "admin"})
        await SettingsManager.update(
            _FakeDB(),
            {
                "parallel": 99,
                "pre_fetch": 99,
                "smart_routing_hedge_max_concurrent": 50,
                "stream_list_cache_ttl_sec": 0,
                "signed_urls_ttl_sec": 10,
                "TELEGRAM_CDN_ENABLED": True,
                "telegram_cdn_enabled": True,
            },
        )
        self.assertEqual(stored["parallel"], 4)
        self.assertEqual(stored["pre_fetch"], 2)
        self.assertEqual(stored["smart_routing_hedge_max_concurrent"], 16)
        self.assertEqual(stored["stream_list_cache_ttl_sec"], 1)
        self.assertEqual(stored["signed_urls_ttl_sec"], 60)
        self.assertNotIn("TELEGRAM_CDN_ENABLED", stored)
        self.assertNotIn("telegram_cdn_enabled", stored)
        self.assertEqual(Telegram.PARALLEL, 4)
        self.assertEqual(Telegram.PRE_FETCH, 2)


if __name__ == "__main__":
    unittest.main()

import base64
import os
import unittest
from unittest.mock import AsyncMock, patch

from Backend.helper import encrypt, session_auth
from Backend.helper.manual_session import ManualSessionManager, is_personal_media, max_episode


class ManualSessionManagerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.manager = ManualSessionManager()
        self.document = {
            "tmdb_id": -100,
            "seasons": [{
                "season_number": 1,
                "episodes": [{"episode_number": 1}, {"episode_number": 3}],
            }],
        }

    async def test_session_is_copied_and_cleared(self):
        source = {"tmdb_id": -100, "kind": "personal"}
        await self.manager.activate(source)
        source["kind"] = "changed"
        self.assertEqual(self.manager.current()["kind"], "personal")

        await self.manager.clear()
        self.assertIsNone(self.manager.current())

    async def test_personal_episode_assignment_is_sequential(self):
        first = await self.manager.assign_episode(self.document, 1)
        second = await self.manager.assign_episode(self.document, 1)
        self.assertEqual((first, second), (4, 5))

    async def test_split_parts_share_one_reserved_episode(self):
        first = await self.manager.assign_episode(self.document, 1, split_key="show.s01.mkv")
        second = await self.manager.assign_episode(self.document, 1, split_key="show.s01.mkv")
        next_file = await self.manager.assign_episode(self.document, 1)
        self.assertEqual((first, second, next_file), (4, 4, 5))

    async def test_explicit_episode_is_preserved(self):
        episode = await self.manager.assign_episode(self.document, 1, explicit_episode=12)
        self.assertEqual(episode, 12)

    def test_personal_helpers(self):
        self.assertTrue(is_personal_media(-1))
        self.assertFalse(is_personal_media(1))
        self.assertEqual(max_episode(self.document, 1), 3)


class SessionAuthTests(unittest.IsolatedAsyncioTestCase):
    def test_encrypt_decrypt_round_trip_with_master_key(self):
        secret = "1BQANOTEuMTA4LjU2LjEzMA-test-session-string"
        with patch.dict(os.environ, {"USERBOT_KEY_MASTER": "master-secret-key", "SESSION_SECRET": "fallback-key"}, clear=False):
            blob = session_auth._encrypt_session_blob(secret)
            self.assertTrue(blob.startswith("v2:aesgcm:"))
            self.assertNotIn(secret, blob)
            recovered = session_auth._decrypt_session_blob(blob)
            self.assertEqual(recovered, secret)

    def test_fallback_to_session_secret_warns(self):
        secret = "session-fallback-test"
        with patch.dict(os.environ, {"USERBOT_KEY_MASTER": "", "SESSION_SECRET": "only-session-secret"}, clear=False):
            with patch.object(session_auth.LOGGER, "warning") as warn_mock:
                blob = session_auth._encrypt_session_blob(secret, warn_fallback=True)
            warn_mock.assert_called_once()
            self.assertTrue(blob.startswith("v2:aesgcm:"))
            self.assertEqual(session_auth._decrypt_session_blob(blob), secret)

    def test_missing_keys_raises(self):
        with patch.dict(os.environ, {"USERBOT_KEY_MASTER": "", "SESSION_SECRET": ""}, clear=False):
            with self.assertRaises(RuntimeError):
                session_auth._encrypt_session_blob("secret")

    def test_tampered_ciphertext_rejected(self):
        secret = "tamper-test-session"
        with patch.dict(os.environ, {"USERBOT_KEY_MASTER": "master-key"}, clear=False):
            blob = session_auth._encrypt_session_blob(secret)
            raw = bytearray(base64.urlsafe_b64decode(blob[len("v2:aesgcm:"):].encode("ascii")))
            raw[-1] ^= 0xFF
            tampered = "v2:aesgcm:" + base64.urlsafe_b64encode(bytes(raw)).decode("ascii")
            with self.assertRaises(Exception):
                session_auth._decrypt_session_blob(tampered)

    def test_wrong_key_rejected(self):
        secret = "wrong-key-test-session"
        with patch.dict(os.environ, {"USERBOT_KEY_MASTER": "key-one"}, clear=False):
            blob = session_auth._encrypt_session_blob(secret)
        with patch.dict(os.environ, {"USERBOT_KEY_MASTER": "key-two"}, clear=False):
            with self.assertRaises(Exception):
                session_auth._decrypt_session_blob(blob)

    async def test_store_session_never_writes_keyless_blob(self):
        fake_state = AsyncMock()
        fake_db = type("FakeDB", (), {"dbs": {"tracking": {"state": fake_state}}})()
        secret = "stored-secret-session"
        with (
            patch.dict(os.environ, {"USERBOT_KEY_MASTER": "store-master-key"}, clear=False),
            patch.object(session_auth, "db", fake_db),
        ):
            await session_auth._store_session(secret, {"name": "Owner", "user_id": 1})
        fake_state.update_one.assert_awaited_once()
        written = fake_state.update_one.call_args.args[1]["$set"]["session"]
        self.assertTrue(written.startswith("v2:aesgcm:"))
        self.assertNotIn(secret, written)

    async def test_legacy_blob_auto_migrates_on_read(self):
        secret = "legacy-plain-session"
        legacy_blob = await encrypt.encode_string(secret)
        fake_state = AsyncMock()
        fake_state.find_one = AsyncMock(return_value={"_id": "user_session", "active": True, "session": legacy_blob})
        fake_db = type("FakeDB", (), {"dbs": {"tracking": {"state": fake_state}}})()
        with (
            patch.dict(os.environ, {"USERBOT_KEY_MASTER": "migrate-master-key"}, clear=False),
            patch.object(session_auth, "db", fake_db),
        ):
            result = await session_auth.get_active_session_string()
        self.assertEqual(result, secret)
        fake_state.update_one.assert_awaited_once()
        migrated = fake_state.update_one.call_args.args[1]["$set"]["session"]
        self.assertTrue(migrated.startswith("v2:aesgcm:"))
        with patch.dict(os.environ, {"USERBOT_KEY_MASTER": "migrate-master-key"}, clear=False):
            self.assertEqual(session_auth._decrypt_session_blob(migrated), secret)


if __name__ == "__main__":
    unittest.main()

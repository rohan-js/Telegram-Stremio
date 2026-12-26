"""Tests for Backend.helper.tgstream_client.warm_hint."""

import json
import os
import tempfile
import unittest
from unittest.mock import patch

import httpx

from Backend.helper import tgstream_client


class TestTgstreamWarmHint(unittest.IsolatedAsyncioTestCase):
    async def test_warm_hint_returns_false_when_socket_missing(self):
        missing = os.path.join(tempfile.gettempdir(), "does-not-exist-tgstream.sock")
        if os.path.exists(missing):
            os.remove(missing)
        with patch.dict(os.environ, {"TGSTREAM_UNIX_SOCKET": missing}):
            ok = await tgstream_client.warm_hint(-100123456, 42, "q-abc")
        self.assertFalse(ok)

    async def test_warm_hint_posts_exact_payload_and_returns_true_on_202(self):
        captured = {}

        async def handler(request: httpx.Request) -> httpx.Response:
            captured["method"] = request.method
            captured["url"] = str(request.url)
            captured["body"] = json.loads(request.content.decode("utf-8"))
            return httpx.Response(202, json={"status": "queued"})

        real_async_client = httpx.AsyncClient

        def fake_async_client(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(handler)
            return real_async_client(*args, **kwargs)

        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            fake_sock = tmp.name
        try:
            with (
                patch.dict(os.environ, {"TGSTREAM_UNIX_SOCKET": fake_sock}),
                patch("Backend.helper.tgstream_client.httpx.AsyncClient", side_effect=fake_async_client),
            ):
                ok = await tgstream_client.warm_hint(-100999888, 77, "qual-xyz")
        finally:
            os.remove(fake_sock)

        self.assertTrue(ok)
        self.assertEqual(captured["method"], "POST")
        self.assertEqual(captured["url"], "http://localhost/internal/warm")
        self.assertEqual(
            captured["body"],
            {"chat_id": -100999888, "msg_id": 77, "quality_id": "qual-xyz"},
        )


if __name__ == "__main__":
    unittest.main()

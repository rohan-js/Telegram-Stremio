import socket
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import HTTPException
from fastapi.testclient import TestClient

from Backend.fastapi import main as fastapi_main
from Backend.fastapi.routes import iptv_routes


def _fake_request(method: str = "GET", headers: dict | None = None):
    return SimpleNamespace(method=method, headers=headers or {}, client=SimpleNamespace(host="1.2.3.4"))


class IptvSsrfTests(unittest.IsolatedAsyncioTestCase):
    async def test_blocks_disallowed_literal_ips(self):
        blocked = [
            "http://127.0.0.1/live.m3u8",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.77.0.2/admin",
            "http://100.64.0.1/internal",
            "http://0.0.0.0/stream",
            "http://[::1]/stream",
            "http://[fc00::1]/stream",
            "http://[fe80::1]/stream",
            "http://[::ffff:127.0.0.1]/stream",
            "http://localhost/stream",
        ]
        for url in blocked:
            with self.subTest(url=url):
                with self.assertRaises(HTTPException) as ctx:
                    await iptv_routes._validate_target_url(url)
                self.assertEqual(ctx.exception.status_code, 400)

    async def test_blocks_hostname_resolving_to_private_ip(self):
        def fake_getaddrinfo(host, port, type=0):
            return [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", port)),
            ]

        with patch("Backend.fastapi.routes.iptv_routes.socket.getaddrinfo", side_effect=fake_getaddrinfo):
            with self.assertRaises(HTTPException) as ctx:
                await iptv_routes._validate_target_url("https://rebind.example.test/live.m3u8")
        self.assertEqual(ctx.exception.status_code, 400)

    async def test_allows_hostname_resolving_to_public_ip(self):
        def fake_getaddrinfo(host, port, type=0):
            return [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port)),
            ]

        with patch("Backend.fastapi.routes.iptv_routes.socket.getaddrinfo", side_effect=fake_getaddrinfo):
            validated = await iptv_routes._validate_target_url("https://public.example.test/live.m3u8")
        self.assertEqual(validated, "https://public.example.test/live.m3u8")

    async def test_redirect_to_metadata_is_blocked(self):
        def fake_getaddrinfo(host, port, type=0):
            return [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port)),
            ]

        redirect_resp = httpx.Response(
            302,
            headers={"Location": "http://169.254.169.254/latest/meta-data/"},
            request=httpx.Request("GET", "https://public.example.test/start"),
        )

        mock_client = AsyncMock()
        mock_client.build_request = lambda method, url, headers=None: httpx.Request(method, url, headers=headers)
        mock_client.send = AsyncMock(return_value=redirect_resp)
        mock_client.aclose = AsyncMock()

        with (
            patch("Backend.fastapi.routes.iptv_routes.socket.getaddrinfo", side_effect=fake_getaddrinfo),
            patch("Backend.fastapi.routes.iptv_routes.httpx.AsyncClient", return_value=mock_client),
        ):
            with self.assertRaises(HTTPException) as ctx:
                await iptv_routes._proxy(
                    _fake_request(),
                    token="tok",
                    stream_id="s1",
                    target_url="https://public.example.test/start",
                    source={},
                )
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertEqual(mock_client.send.await_count, 1)


class CsrfAndCookieTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(fastapi_main.app, base_url="http://testserver")

    def test_blocks_cross_origin_mutating_admin_request_with_cookie(self):
        resp = self.client.post(
            "/api/admin/settings",
            json={},
            headers={
                "Origin": "https://evil.example",
                "Cookie": "session=dummy",
            },
        )
        self.assertEqual(resp.status_code, 403)

    def test_blocks_cross_site_referer_when_origin_absent(self):
        resp = self.client.post(
            "/api/admin/settings",
            json={},
            headers={
                "Referer": "https://evil.example/page",
                "Cookie": "session=dummy",
            },
        )
        self.assertEqual(resp.status_code, 403)

    def test_blocks_sec_fetch_site_cross_site_when_origin_and_referer_absent(self):
        resp = self.client.post(
            "/api/admin/settings",
            json={},
            headers={
                "Sec-Fetch-Site": "cross-site",
                "Cookie": "session=dummy",
            },
        )
        self.assertEqual(resp.status_code, 403)

    def test_allows_same_origin_mutating_admin_request(self):
        # Unauthenticated same-origin request should pass CSRF (401/405/etc., not 403).
        resp = self.client.post(
            "/api/admin/settings",
            json={},
            headers={
                "Origin": "http://testserver",
                "Cookie": "session=dummy",
            },
        )
        self.assertNotEqual(resp.status_code, 403)

    def test_set_theme_cookie_sets_httponly_false_and_samesite_lax(self):
        with patch.object(fastapi_main.Telegram, "BASE_URL", "https://telegram-stremio.duckdns.org"):
            resp = self.client.post("/set-theme", data={"theme": "ink"}, follow_redirects=False)
        cookies = [c.lower() for c in resp.headers.get_list("set-cookie")]
        theme_cookies = [c for c in cookies if c.startswith("theme=ink")]
        session_cookies = [c for c in cookies if c.startswith("session=")]
        self.assertEqual(len(theme_cookies), 1)
        self.assertIn("samesite=lax", theme_cookies[0])
        self.assertNotIn("httponly", theme_cookies[0])
        if session_cookies:
            self.assertIn("httponly", session_cookies[0])
            self.assertIn("samesite=lax", session_cookies[0])


if __name__ == "__main__":
    unittest.main()

import base64
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from Backend.fastapi.routes import stream_routes
from Backend.helper.exceptions import FIleNotFound


def _make_app() -> FastAPI:
    app = FastAPI()
    app.include_router(stream_routes.router)
    return app


def _make_fake_file_id() -> SimpleNamespace:
    return SimpleNamespace(
        media_id=123456,
        access_hash=789012,
        file_reference=b"\x01\x02\x03\x04",
        dc_id=4,
        file_size=2716002624,
        mime_type="video/x-matroska",
        file_name="video.mkv",
    )


class InternalFileRefTests(unittest.TestCase):
    def test_x_forwarded_for_header_returns_403(self):
        app = _make_app()
        with TestClient(app, client=("127.0.0.1", 50000)) as client:
            resp = client.get(
                "/internal/file-ref?chat_id=-1001234567890&msg_id=123",
                headers={"X-Forwarded-For": "203.0.113.10"},
            )
        self.assertEqual(resp.status_code, 403)

    def test_public_client_ip_returns_403(self):
        app = _make_app()
        with TestClient(app, client=("203.0.113.10", 50000)) as client:
            resp = client.get("/internal/file-ref?chat_id=-1001234567890&msg_id=123")
        self.assertEqual(resp.status_code, 403)

    def test_loopback_returns_200_with_expected_schema(self):
        fake_file_id = _make_fake_file_id()
        fake_streamer = SimpleNamespace(
            client=object(),
            client_index=0,
            _file_id_cache={},
            get_file_properties=AsyncMock(return_value=fake_file_id),
        )
        app = _make_app()
        with (
            patch.dict(stream_routes.multi_clients, {0: object()}, clear=True),
            patch.object(stream_routes, "get_streamer", return_value=fake_streamer),
        ):
            with TestClient(app, client=("127.0.0.1", 50000)) as client:
                resp = client.get("/internal/file-ref?chat_id=-1001234567890&msg_id=123")

        self.assertEqual(resp.status_code, 200)
        expected = {
            "chat_id": -1001234567890,
            "msg_id": 123,
            "client_idx": 0,
            "media_id": 123456,
            "access_hash": 789012,
            "file_reference_b64": base64.b64encode(b"\x01\x02\x03\x04").decode("ascii"),
            "dc_id": 4,
            "file_size": 2716002624,
            "mime_type": "video/x-matroska",
            "file_name": "video.mkv",
        }
        self.assertEqual(resp.json(), expected)
        fake_streamer.get_file_properties.assert_awaited_once_with(
            chat_id=-1001234567890, message_id=123
        )

    def test_force_refresh_bypasses_cache_and_calls_get_file_ids(self):
        fake_file_id = _make_fake_file_id()
        fake_streamer = SimpleNamespace(
            client=object(),
            client_index=0,
            _file_id_cache={(-1001234567890, 123): object()},
            get_file_properties=AsyncMock(),
        )
        app = _make_app()
        with (
            patch.dict(stream_routes.multi_clients, {0: object()}, clear=True),
            patch.object(stream_routes, "get_streamer", return_value=fake_streamer),
            patch.object(stream_routes, "get_file_ids", new=AsyncMock(return_value=fake_file_id)) as mock_get_ids,
            patch.object(stream_routes, "_save_persisted_file_ref") as mock_save,
        ):
            with TestClient(app, client=("127.0.0.1", 50000)) as client:
                resp = client.get(
                    "/internal/file-ref?chat_id=-1001234567890&msg_id=123&force_refresh=true"
                )

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["file_reference_b64"], base64.b64encode(b"\x01\x02\x03\x04").decode("ascii"))
        fake_streamer.get_file_properties.assert_not_called()
        mock_get_ids.assert_awaited_once_with(fake_streamer.client, -1001234567890, 123)
        mock_save.assert_called_once_with(0, -1001234567890, 123, fake_file_id)

    def test_missing_media_returns_404(self):
        fake_streamer = SimpleNamespace(
            client=object(),
            client_index=0,
            _file_id_cache={},
            get_file_properties=AsyncMock(side_effect=FIleNotFound("missing")),
        )
        app = _make_app()
        with (
            patch.dict(stream_routes.multi_clients, {0: object()}, clear=True),
            patch.object(stream_routes, "get_streamer", return_value=fake_streamer),
        ):
            with TestClient(app, client=("172.17.0.2", 50000)) as client:
                resp = client.get("/internal/file-ref?chat_id=-1001234567890&msg_id=999")
        self.assertEqual(resp.status_code, 404)

    def test_unavailable_client_returns_503(self):
        app = _make_app()
        with (
            patch.dict(stream_routes.multi_clients, {}, clear=True),
            patch.object(stream_routes, "StreamBot", None),
        ):
            with TestClient(app, client=("127.0.0.1", 50000)) as client:
                resp = client.get("/internal/file-ref?chat_id=-1001234567890&msg_id=123")
        self.assertEqual(resp.status_code, 503)

    def test_client_idx_selects_matching_streamer(self):
        fake_file_id = _make_fake_file_id()
        fake_streamer = SimpleNamespace(
            client=object(),
            client_index=1,
            _file_id_cache={},
            get_file_properties=AsyncMock(return_value=fake_file_id),
        )
        app = _make_app()
        with (
            patch.dict(stream_routes.multi_clients, {0: object(), 1: object()}, clear=True),
            patch.object(stream_routes, "get_streamer", return_value=fake_streamer) as mock_get_streamer,
        ):
            with TestClient(app, client=("127.0.0.1", 50000)) as client:
                resp = client.get("/internal/file-ref?chat_id=-1001234567890&msg_id=123&client_idx=1")

        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["client_idx"], 1)
        mock_get_streamer.assert_called_once_with(1)
        fake_streamer.get_file_properties.assert_awaited_once_with(
            chat_id=-1001234567890, message_id=123
        )

    def test_invalid_client_idx_returns_404(self):
        app = _make_app()
        with (
            patch.dict(stream_routes.multi_clients, {0: object()}, clear=True),
            patch.object(stream_routes, "get_streamer") as mock_get_streamer,
        ):
            with TestClient(app, client=("127.0.0.1", 50000)) as client:
                resp = client.get("/internal/file-ref?chat_id=-1001234567890&msg_id=123&client_idx=99")

        self.assertEqual(resp.status_code, 404)
        self.assertEqual(resp.json(), {"detail": "client_idx 99 not available"})
        mock_get_streamer.assert_not_called()


if __name__ == "__main__":
    unittest.main()

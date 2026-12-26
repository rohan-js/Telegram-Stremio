"""Async httpx client for sending advisory warm hints to ``tgstream`` over Unix socket.

Provides graceful fallback when the socket is absent, unreachable, or times out
so the existing Python streaming path keeps running with zero disruption during
rollout and local development (including Windows).
"""

from __future__ import annotations

import logging
import os

import httpx

DEFAULT_TGSTREAM_SOCKET_PATH = "/run/tgstream/app.sock"
DEFAULT_TGSTREAM_BASE_URL = "http://localhost"
DEFAULT_WARM_TIMEOUT_SEC = 0.5

LOGGER = logging.getLogger(__name__)


def resolve_socket_path() -> str:
    return os.getenv("TGSTREAM_UNIX_SOCKET", DEFAULT_TGSTREAM_SOCKET_PATH)


async def warm_hint(
    chat_id: int,
    msg_id: int,
    quality_id: str | None = None,
) -> bool:
    """Send a best-effort ``POST /internal/warm`` hint to ``tgstream``.

    Returns ``True`` on HTTP 200/202, and ``False`` on missing socket, timeout,
    non-200/202 status, or any transport error. Never raises.
    """
    socket_path = resolve_socket_path()
    if not os.path.exists(socket_path):
        LOGGER.debug("tgstream warm_hint skipped: socket not found at %s", socket_path)
        return False

    payload = {
        "chat_id": int(chat_id),
        "msg_id": int(msg_id),
        "quality_id": quality_id,
    }
    try:
        transport = httpx.AsyncHTTPTransport(uds=socket_path)
        async with httpx.AsyncClient(
            transport=transport,
            base_url=DEFAULT_TGSTREAM_BASE_URL,
            timeout=DEFAULT_WARM_TIMEOUT_SEC,
        ) as client:
            resp = await client.post("/internal/warm", json=payload)
        if resp.status_code in (200, 202):
            LOGGER.debug(
                "tgstream warm_hint accepted (%s) for (%s, %s)",
                resp.status_code,
                payload["chat_id"],
                payload["msg_id"],
            )
            return True
        LOGGER.debug(
            "tgstream warm_hint rejected (%s) for (%s, %s)",
            resp.status_code,
            payload["chat_id"],
            payload["msg_id"],
        )
        return False
    except (httpx.HTTPError, OSError, ValueError) as exc:
        LOGGER.debug(
            "tgstream warm_hint failed for (%s, %s): %s",
            payload["chat_id"],
            payload["msg_id"],
            exc,
        )
        return False

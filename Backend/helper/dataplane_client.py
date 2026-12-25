"""Async httpx client for communicating with ``tg-dataplane`` over Unix socket.

Provides graceful fallback when the socket is absent or unreachable so the
existing Python streaming path keeps running with zero disruption during
rollout and local development (including Windows).
"""

from __future__ import annotations

import base64
import os
from typing import Any, Dict, Optional

import httpx

DEFAULT_DATAPLANE_SOCKET_PATH = "/run/tg-stremio/dataplane.sock"
DEFAULT_SECRET_HEADER = "X-Internal-Secret"
DEFAULT_BASE_URL = "http://tg-dataplane.local"


def resolve_socket_path(socket_path: Optional[str] = None) -> str:
    if socket_path:
        return socket_path
    return (
        os.getenv("DATAPLANE_SOCKET_PATH")
        or os.getenv("TG_DATAPLANE_SOCK")
        or DEFAULT_DATAPLANE_SOCKET_PATH
    )


class DataplaneClient:
    """Unix-socket async HTTP client for the Go ``tg-dataplane`` sidecar."""

    def __init__(
        self,
        socket_path: Optional[str] = None,
        secret: Optional[str] = None,
        timeout: float = 2.0,
    ) -> None:
        self.socket_path = resolve_socket_path(socket_path)
        self.secret = secret if secret is not None else os.getenv("TG_INTERNAL_SECRET", "")
        self.timeout = float(timeout)
        self._client: Optional[httpx.AsyncClient] = None

    @property
    def is_socket_present(self) -> bool:
        return os.path.exists(self.socket_path)

    def _headers(self) -> Dict[str, str]:
        if self.secret:
            return {DEFAULT_SECRET_HEADER: self.secret}
        return {}

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            transport = httpx.AsyncHTTPTransport(uds=self.socket_path)
            self._client = httpx.AsyncClient(
                transport=transport,
                base_url=DEFAULT_BASE_URL,
                timeout=self.timeout,
                headers=self._headers(),
            )
        return self._client

    async def close(self) -> None:
        if self._client is not None:
            client = self._client
            self._client = None
            await client.aclose()

    async def __aenter__(self) -> "DataplaneClient":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def _request_json(
        self,
        method: str,
        path: str,
        *,
        json_body: Optional[Dict[str, Any]] = None,
        params: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        if not self.is_socket_present:
            return None
        try:
            resp = await self._get_client().request(
                method,
                path,
                json=json_body,
                params=params,
                timeout=timeout if timeout is not None else self.timeout,
            )
            if resp.status_code >= 400:
                return None
            data = resp.json()
            return data if isinstance(data, dict) else {"value": data}
        except (httpx.HTTPError, OSError, ValueError):
            return None

    async def _request_text(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
    ) -> Optional[str]:
        if not self.is_socket_present:
            return None
        try:
            resp = await self._get_client().request(method, path, params=params)
            if resp.status_code >= 400:
                return None
            return resp.text
        except (httpx.HTTPError, OSError):
            return None

    async def health(self) -> Optional[Dict[str, Any]]:
        """Return ``tg-dataplane`` ``/health`` JSON, or ``None`` if unavailable."""
        return await self._request_json("GET", "/health")

    async def get_stats(self) -> Optional[Dict[str, Any]]:
        """Return ``/internal/stats`` JSON, or ``None`` if unavailable."""
        return await self._request_json("GET", "/internal/stats")

    async def stats(self) -> Optional[Dict[str, Any]]:
        """Alias for ``get_stats()`` returning ``/internal/stats`` JSON."""
        return await self.get_stats()

    async def get_metrics(self) -> Optional[str]:
        """Return Prometheus/text ``/internal/metrics``, or ``None`` if unavailable."""
        return await self._request_text("GET", "/internal/metrics")

    async def probe_bytes(
        self,
        head: bytes,
        tail: bytes = b"",
        file_size: int = 0,
        *,
        timeout: Optional[float] = 1.5,
    ) -> Optional[Dict[str, Any]]:
        """Send raw head/tail bytes to ``/internal/probe`` over Unix socket.

        Returns ``None`` gracefully when the socket is absent, unreachable, or
        returns an error so callers can fall back to the Python prober.
        """
        if not self.is_socket_present:
            return None
        payload: Dict[str, Any] = {
            "head_b64": base64.b64encode(head or b"").decode("ascii"),
            "tail_b64": base64.b64encode(tail or b"").decode("ascii"),
            "file_size": max(0, int(file_size or 0)),
        }
        req_timeout = min(self.timeout, float(timeout)) if timeout is not None else self.timeout
        return await self._request_json(
            "POST",
            "/internal/probe",
            json_body=payload,
            timeout=req_timeout,
        )

    async def probe_file(
        self,
        file_id: str,
        *,
        chat_id: Optional[int] = None,
        message_id: Optional[int] = None,
        offset: int = 0,
        limit: int = 0,
    ) -> Optional[Dict[str, Any]]:
        """Ask ``tg-dataplane`` to probe a file; returns ``None`` on fallback."""
        payload: Dict[str, Any] = {"file_id": file_id, "offset": offset, "limit": limit}
        if chat_id is not None:
            payload["chat_id"] = chat_id
        if message_id is not None:
            payload["message_id"] = message_id
        return await self._request_json("POST", f"/probe/{file_id}", json_body=payload)

    async def warm_hint(
        self,
        file_id: str,
        *,
        offset: int = 0,
        length: int = 0,
        priority: str = "normal",
    ) -> Optional[Dict[str, Any]]:
        """Send an advisory pre-warm hint to ``tg-dataplane``; ``None`` on fallback."""
        payload: Dict[str, Any] = {
            "file_id": file_id,
            "offset": max(0, int(offset)),
            "length": max(0, int(length)),
            "priority": priority,
        }
        return await self._request_json("POST", "/internal/warm", json_body=payload)

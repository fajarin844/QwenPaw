# -*- coding: utf-8 -*-
"""Minimal WAHA (WhatsApp HTTP API) REST client."""

from __future__ import annotations

import base64
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import quote, unquote, urlsplit

import httpx

from .formatting import to_whatsapp_markdown

_SEND_ENDPOINTS = {
    "image": "sendImage",
    "video": "sendVideo",
    "audio": "sendVoice",
    "file": "sendFile",
}


class WahaError(Exception):
    """A failed gateway call with retry semantics the host can act on."""

    def __init__(
        self,
        code: str,
        message: str = "",
        *,
        side_effect_possible: bool = False,
        retryable: bool = False,
        status: int | None = None,
    ) -> None:
        self.code = code
        self.message = message
        self.side_effect_possible = side_effect_possible
        self.retryable = retryable
        self.status = status
        super().__init__(f"{code}: {message}" if message else code)


class WahaUnavailable(WahaError):
    """The gateway could not be reached; no response was received."""


def message_id(payload: Any) -> str:
    """Read a message identifier from the shapes WAHA engines return."""
    if not isinstance(payload, Mapping):
        return ""
    value = payload.get("id")
    if isinstance(value, str):
        return value
    if isinstance(value, Mapping):
        for key in ("_serialized", "id", "value"):
            candidate = value.get(key)
            if isinstance(candidate, str) and candidate:
                return candidate
    data = payload.get("_data")
    if isinstance(data, Mapping):
        nested = data.get("id")
        if isinstance(nested, str):
            return nested
    serialized = payload.get("_serialized")
    return serialized if isinstance(serialized, str) else ""


def _status_code(status: int) -> tuple[str, bool, bool]:
    """Map HTTP status to reason code, side-effect risk and retryability."""
    if status == 401 or status == 403:
        return "WAHA_UNAUTHORIZED", False, False
    if status == 404:
        return "WAHA_NOT_FOUND", False, False
    if status == 429:
        return "WAHA_RATE_LIMITED", False, True
    if status >= 500:
        return "WAHA_SERVER_ERROR", True, True
    return "WAHA_REJECTED", True, False


def _attachment_bytes(url: str) -> bytes | None:
    """Read a local attachment locator; remote files are handed to WAHA."""
    if not url:
        return None
    parts = urlsplit(url)
    if parts.scheme == "file":
        return Path(unquote(parts.path)).read_bytes()
    if parts.scheme in {"http", "https"}:
        return None
    return Path(url).read_bytes()


class WahaClient:
    """Thin async wrapper over the documented WAHA endpoints."""

    def __init__(
        self,
        base_url: str,
        api_key: str = "",
        *,
        timeout: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        headers = {"Accept": "application/json"}
        if api_key:
            headers["X-Api-Key"] = api_key
        self._api_key = api_key
        self._http = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            headers=headers,
            timeout=httpx.Timeout(timeout, connect=min(timeout, 15.0)),
            transport=transport,
            follow_redirects=False,
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _json(
        self,
        method: str,
        path: str,
        *,
        side_effect_possible: bool = False,
        **kwargs: Any,
    ) -> Any:
        try:
            response = await self._http.request(method, path, **kwargs)
        except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
            raise WahaUnavailable(
                "WAHA_UNREACHABLE",
                str(exc),
                side_effect_possible=side_effect_possible,
                retryable=True,
            ) from exc
        except httpx.TimeoutException as exc:
            raise WahaError(
                "WAHA_TIMEOUT",
                str(exc),
                side_effect_possible=side_effect_possible,
                retryable=True,
            ) from exc
        except httpx.HTTPError as exc:
            raise WahaError(
                "WAHA_TRANSPORT_ERROR",
                str(exc),
                side_effect_possible=side_effect_possible,
                retryable=True,
            ) from exc
        if response.status_code >= 400:
            code, uncertain, retryable = _status_code(response.status_code)
            raise WahaError(
                code,
                _error_text(response),
                side_effect_possible=side_effect_possible and uncertain,
                retryable=retryable,
                status=response.status_code,
            )
        if not response.content:
            return {}
        try:
            return response.json()
        except ValueError:
            return {}

    async def get_session(self, session: str) -> dict[str, Any] | None:
        """Return the session description, or ``None`` when it is unknown."""
        try:
            value = await self._json(
                "GET",
                f"/api/sessions/{quote(session, safe='')}",
            )
        except WahaError as exc:
            if exc.status == 404:
                return None
            raise
        return value if isinstance(value, dict) else None

    async def create_session(self, session: str, *, start: bool) -> None:
        await self._json(
            "POST",
            "/api/sessions",
            side_effect_possible=True,
            json={"name": session, "start": start},
        )

    async def start_session(self, session: str) -> None:
        await self._json(
            "POST",
            f"/api/sessions/{quote(session, safe='')}/start",
            side_effect_possible=True,
        )

    async def pairing_qr(self, session: str) -> str:
        """Return the raw linked-device pairing payload for *session*.

        WAHA only serves a payload while the session waits for a scan, so a
        404 here means "not pairing yet", not "session unknown".
        """
        value = await self._json(
            "GET",
            f"/api/{quote(session, safe='')}/auth/qr",
            params={"format": "raw"},
        )
        payload = value.get("value") if isinstance(value, Mapping) else None
        if not isinstance(payload, str) or not payload.strip():
            raise WahaError("WAHA_QR_UNAVAILABLE", "empty QR payload")
        return payload.strip()

    async def send_text(
        self,
        session: str,
        chat_id: str,
        text: str,
    ) -> dict[str, Any]:
        return await self._json(
            "POST",
            "/api/sendText",
            side_effect_possible=True,
            json={
                "session": session,
                "chatId": chat_id,
                "text": to_whatsapp_markdown(text),
            },
        )

    async def send_media(
        self,
        session: str,
        chat_id: str,
        kind: str,
        *,
        url: str,
        mime_type: str = "",
        filename: str = "",
        caption: str = "",
    ) -> dict[str, Any]:
        """Send one attachment; local files travel as base64 to WAHA."""
        endpoint = _SEND_ENDPOINTS.get(kind, "sendFile")
        file: dict[str, Any] = {}
        local = _attachment_bytes(url)
        if local is not None:
            file["data"] = base64.b64encode(local).decode("ascii")
        else:
            file["url"] = url
        if mime_type:
            file["mimetype"] = mime_type
        if filename:
            file["filename"] = filename
        payload: dict[str, Any] = {
            "session": session,
            "chatId": chat_id,
            "file": file,
        }
        if caption:
            payload["caption"] = to_whatsapp_markdown(caption)
        return await self._json(
            "POST",
            f"/api/{endpoint}",
            side_effect_possible=True,
            json=payload,
        )

    async def edit_text(
        self,
        session: str,
        chat_id: str,
        target_id: str,
        text: str,
    ) -> dict[str, Any]:
        return await self._json(
            "PUT",
            f"/api/{quote(session, safe='')}/chats/"
            f"{quote(chat_id, safe='@.-_')}/messages/"
            f"{quote(target_id, safe='@.-_')}",
            side_effect_possible=True,
            json={"text": to_whatsapp_markdown(text)},
        )

    async def download(self, url: str, max_bytes: int) -> bytes:
        """Download platform media with the gateway API key attached."""
        headers = {"X-Api-Key": self._api_key} if self._api_key else {}
        chunks: list[bytes] = []
        total = 0
        try:
            async with self._http.stream(
                "GET",
                url,
                headers=headers,
            ) as response:
                if response.status_code >= 400:
                    raise WahaError(
                        "WAHA_MEDIA_UNAVAILABLE",
                        f"HTTP {response.status_code}",
                        status=response.status_code,
                    )
                async for chunk in response.aiter_bytes():
                    total += len(chunk)
                    if total > max_bytes:
                        raise WahaError(
                            "WAHA_MEDIA_TOO_LARGE",
                            f"media exceeds {max_bytes} bytes",
                        )
                    chunks.append(chunk)
        except httpx.HTTPError as exc:
            raise WahaUnavailable(
                "WAHA_MEDIA_UNREACHABLE",
                str(exc),
                retryable=True,
            ) from exc
        return b"".join(chunks)


def _error_text(response: httpx.Response) -> str:
    try:
        value = response.json()
    except ValueError:
        return response.text[:300]
    if isinstance(value, Mapping):
        for key in ("message", "error", "detail"):
            text = value.get(key)
            if isinstance(text, str) and text:
                return text[:300]
    return str(value)[:300]

# -*- coding: utf-8 -*-
"""Validated view of the WhatsApp channel configuration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping
from urllib.parse import quote, urlsplit

DEFAULT_WAHA_URL = "http://127.0.0.1:3000"


def _text(values: Mapping[str, Any], name: str, default: str = "") -> str:
    value = values.get(name, default)
    if value is None:
        return default
    if not isinstance(value, str):
        raise ValueError(f"{name} must be a string")
    return value.strip()


def _flag(values: Mapping[str, Any], name: str, default: bool) -> bool:
    value = values.get(name, default)
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a boolean")
    return value


def _number(
    values: Mapping[str, Any],
    name: str,
    default: int,
    low: int,
    high: int,
) -> int:
    value = values.get(name, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number")
    if not low <= value <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return int(value)


def _names(values: Mapping[str, Any], name: str) -> tuple[str, ...]:
    value = values.get(name, ())
    if value is None:
        return ()
    if not isinstance(value, (list, tuple)):
        raise ValueError(f"{name} must be a list")
    names = []
    for item in value:
        if not isinstance(item, str):
            raise ValueError(f"{name} must contain strings")
        if item.strip():
            names.append(item.strip())
    return tuple(names)


@dataclass(frozen=True)
class WhatsAppConfig:
    """Settings resolved from the channel descriptor, without platform I/O."""

    waha_url: str = DEFAULT_WAHA_URL
    api_key: str = ""
    session: str = "default"
    auto_start: bool = True
    download_media: bool = True
    max_media_bytes: int = 25 * 1024 * 1024
    request_timeout: float = 30.0
    reconnect_max_seconds: float = 60.0
    require_mention: bool = True
    dm_disabled: bool = False
    group_disabled: bool = False

    def __post_init__(self) -> None:
        if not self.waha_url:
            raise ValueError("waha_url is required")
        parts = urlsplit(self.waha_url)
        if parts.scheme not in {"http", "https"} or not parts.hostname:
            raise ValueError("waha_url must be an http(s) URL")
        if not self.session:
            raise ValueError("session is required")
        if "/" in self.session:
            raise ValueError("session must not contain '/'")

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any] | None) -> WhatsAppConfig:
        """Normalize host-supplied configuration values."""
        values = values or {}
        return cls(
            waha_url=_text(values, "waha_url", DEFAULT_WAHA_URL).rstrip("/"),
            api_key=_text(values, "waha_api_key"),
            session=_text(values, "session", "default") or "default",
            auto_start=_flag(values, "auto_start", True),
            download_media=_flag(values, "download_media", True),
            max_media_bytes=_number(
                values,
                "max_media_mb",
                25,
                1,
                100,
            )
            * 1024
            * 1024,
            request_timeout=float(
                _number(values, "request_timeout_seconds", 30, 5, 120),
            ),
            reconnect_max_seconds=float(
                _number(values, "reconnect_max_seconds", 60, 5, 300),
            ),
            require_mention=_flag(values, "require_mention", True),
            dm_disabled=_flag(values, "dm_disabled", False),
            group_disabled=_flag(values, "group_disabled", False),
        )

    @property
    def dashboard_url(self) -> str:
        """Where a human scans the pairing QR code."""
        return f"{self.waha_url}/dashboard"

    @property
    def events_url(self) -> str:
        """WAHA WebSocket endpoint for one session and two event types."""
        parts = urlsplit(self.waha_url)
        scheme = "wss" if parts.scheme == "https" else "ws"
        query = [
            f"session={quote(self.session, safe='')}",
            "events=message",
            "events=session.status",
        ]
        if self.api_key:
            query.append(f"x-api-key={quote(self.api_key, safe='')}")
        return f"{scheme}://{parts.netloc}{parts.path}/ws?{'&'.join(query)}"

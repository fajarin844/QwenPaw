# -*- coding: utf-8 -*-
"""Resilient WAHA WebSocket event consumption."""

from __future__ import annotations

import asyncio
import json
from typing import Any, Awaitable, Callable

EventHandler = Callable[[dict[str, Any]], Awaitable[None]]
Logger = Any


def _connect():
    """Import lazily so the descriptor loads without the transport extra."""
    from websockets.asyncio.client import connect

    return connect


def decode_event(raw: bytes | str) -> dict[str, Any] | None:
    """Parse one frame; ignore frames that are not JSON objects."""
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(value, dict):
        return None
    name = value.get("event")
    if not isinstance(name, str):
        return None
    return value


class WahaEventStream:
    """One long-lived event subscription with bounded exponential retries."""

    def __init__(
        self,
        url: str,
        on_event: EventHandler,
        *,
        logger: Logger | None = None,
        max_backoff_seconds: float = 60.0,
        connect: Callable[..., Any] | None = None,
    ) -> None:
        self._url = url
        self._on_event = on_event
        self._logger = logger
        self._max_backoff = max(5.0, float(max_backoff_seconds))
        self._connect = connect or _connect()
        self._stopped = asyncio.Event()
        self._backoff = 1.0

    def stop(self) -> None:
        """Ask the loop to exit; an open socket is closed by the host stop."""
        self._stopped.set()

    def _warn(self, message: str, **fields: Any) -> None:
        if self._logger is None:
            return
        self._logger.warning(message, fields=fields or None)

    async def run(self) -> None:
        """Consume events until stopped; every failure is retried."""
        while not self._stopped.is_set():
            try:
                await self._consume()
                self._backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # transport and protocol failures alike
                self._warn(
                    "WhatsApp event stream failed",
                    reason=type(exc).__name__,
                    detail=str(exc)[:200],
                    retry_in_seconds=round(self._backoff, 1),
                )
            if self._stopped.is_set():
                return
            await self._wait(self._backoff)
            self._backoff = min(self._backoff * 2, self._max_backoff)

    async def _wait(self, delay: float) -> None:
        try:
            await asyncio.wait_for(self._stopped.wait(), delay)
        except asyncio.TimeoutError:
            return

    async def _consume(self) -> None:
        async with self._connect(
            self._url,
            open_timeout=15,
            ping_interval=20,
            ping_timeout=20,
            max_size=8 * 1024 * 1024,
        ) as socket:
            if self._logger is not None:
                self._logger.info("WhatsApp event stream connected")
            async for raw in socket:
                event = decode_event(raw)
                if event is None:
                    continue
                self._backoff = 1.0
                try:
                    await self._on_event(event)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._warn(
                        "WhatsApp event handler failed",
                        event=str(event.get("event", ""))[:64],
                        reason=type(exc).__name__,
                        detail=str(exc)[:200],
                    )
                if self._stopped.is_set():
                    return

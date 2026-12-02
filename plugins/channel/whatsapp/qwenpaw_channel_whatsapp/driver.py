# -*- coding: utf-8 -*-
"""WhatsApp channel driver over a WAHA gateway.

The host owns agent execution, access policy, queues and delivery receipts.
This driver owns exactly two things: the WAHA transport, and the mapping
between platform payloads and the public channel values.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
import re
from secrets import token_urlsafe
import time
from typing import Any, Callable, Mapping, Sequence

from qwenpaw.plugins.channel_management import (
    ChannelAuthorization,
    ChannelManagementFailure,
    ChannelManagementRequest,
    ChannelManagementResult,
    ChannelQRCode,
    ChannelVerification,
)
from qwenpaw.plugins.channel_workers import (
    ChannelDeliveryError,
    ChannelDriver,
    ChannelResponse,
    ChannelSendResult,
    ChannelWorkerContext,
    ReplyTarget,
    ResponsePolicy,
)
from qwenpaw.plugins.channels import ChannelMessage
from qwenpaw.plugins.messages import Attachment, ContentBlock

from .config import WhatsAppConfig
from .events import WahaEventStream
from .inbound import Inbound, build_inbound
from .outbound import Part, plan_parts
from .waha import WahaClient, WahaError, message_id

SESSION_PREFIX = "whatsapp:"
_STATUS_BY_PLATFORM = {
    "WORKING": "connected",
    "STOPPED": "disconnected",
    "FAILED": "failed",
    "STARTING": "connecting",
    "SCAN_QR_CODE": "connecting",
    "PASSKEY_REQUIRED": "connecting",
    "PASSKEY_CONFIRMATION_REQUIRED": "connecting",
}
_UNSAFE_NAME = re.compile(r"[^A-Za-z0-9._-]+")


def _delivery_error(exc: WahaError) -> ChannelDeliveryError:
    return ChannelDeliveryError(
        exc.code,
        side_effect_possible=exc.side_effect_possible,
        retryable=exc.retryable,
    )


class WhatsAppDriver(ChannelDriver):
    """Runner-process driver; every platform effect goes through WAHA."""

    response_policy = ResponsePolicy(
        streaming=False,
        prepare=False,
        content_source="rendered",
    )

    def __init__(
        self,
        client: WahaClient | None = None,
        stream_factory: Callable[..., WahaEventStream] | None = None,
    ) -> None:
        self._client = client
        self._stream_factory = stream_factory or WahaEventStream
        self._stream: WahaEventStream | None = None
        self._task: asyncio.Task | None = None
        self._config: WhatsAppConfig | None = None
        self._bot_ids: tuple[str, ...] = ()
        self._status = ""

    async def start(self, ch: ChannelWorkerContext) -> None:
        if ch.config.get("enabled") is False:
            await self._report(ch, "disconnected")
            return
        config = WhatsAppConfig.from_mapping(dict(ch.config))
        self._config = config
        if self._client is None:
            self._client = ch.resources.connection(
                WahaClient(
                    config.waha_url,
                    config.api_key,
                    timeout=config.request_timeout,
                ),
                "waha-http",
            )
        await self._report(ch, "connecting")
        await self._prepare_session(ch, config)
        self._stream = self._stream_factory(
            config.events_url,
            lambda event: self._handle_event(ch, event),
            logger=ch.logger,
            max_backoff_seconds=config.reconnect_max_seconds,
        )
        self._task = ch.resources.task(self._stream.run(), "waha-events")

    async def stop(self, ch: ChannelWorkerContext) -> None:
        if self._stream is not None:
            self._stream.stop()
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _report(self, ch: ChannelWorkerContext, status: str) -> None:
        if status == self._status:
            return
        self._status = status
        await ch.report_status(status)

    async def _prepare_session(
        self,
        ch: ChannelWorkerContext,
        config: WhatsAppConfig,
    ) -> None:
        """Create or start the WAHA session so events can flow."""
        client = self._require_client()
        try:
            info = await client.get_session(config.session)
        except WahaError as exc:
            await self._report(ch, "failed")
            raise RuntimeError(f"{exc.code}: {exc.message}") from exc
        if info is None:
            if not config.auto_start:
                ch.logger.warning(
                    "WhatsApp session is missing and auto start is off",
                    fields={"session": config.session},
                )
                await self._report(ch, "disconnected")
                return
            await client.create_session(config.session, start=True)
            ch.logger.info(
                "Created WhatsApp session; scan the QR code to pair",
                fields={"dashboard": config.dashboard_url},
            )
            return
        status = str(info.get("status") or "")
        me = info.get("me")
        if isinstance(me, Mapping):
            self._remember_bot({"me": me})
        if status == "WORKING":
            await self._report(ch, "connected")
            return
        if status in {"STOPPED", "FAILED"} and config.auto_start:
            try:
                await client.start_session(config.session)
            except WahaError as exc:
                ch.logger.warning(
                    "WhatsApp session could not be started",
                    fields={"status": status, "reason": exc.code},
                )
                await self._report(ch, "failed")
                return
            await self._report(ch, "connecting")
            return
        if status == "SCAN_QR_CODE":
            ch.logger.info(
                "WhatsApp is waiting for a QR scan",
                fields={"dashboard": config.dashboard_url},
            )
        await self._report(ch, _STATUS_BY_PLATFORM.get(status, "connecting"))

    def _remember_bot(self, event: Mapping[str, Any]) -> None:
        me = event.get("me")
        if not isinstance(me, Mapping):
            return
        identifier = me.get("id")
        if isinstance(identifier, str) and identifier:
            if identifier not in self._bot_ids:
                self._bot_ids = (*self._bot_ids, identifier)

    async def _handle_event(
        self,
        ch: ChannelWorkerContext,
        event: Mapping[str, Any],
    ) -> None:
        self._remember_bot(event)
        name = event.get("event")
        if name == "session.status":
            await self._on_status(ch, event)
        elif name == "message":
            await self._on_message(ch, event)

    async def _on_status(
        self,
        ch: ChannelWorkerContext,
        event: Mapping[str, Any],
    ) -> None:
        payload = event.get("payload")
        raw = ""
        if isinstance(payload, Mapping):
            raw = str(payload.get("status") or "")
        if not raw:
            return
        await self._report(ch, _STATUS_BY_PLATFORM.get(raw, "connecting"))

    async def _on_message(
        self,
        ch: ChannelWorkerContext,
        event: Mapping[str, Any],
    ) -> None:
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            return
        config = self._require_config()
        inbound = build_inbound(payload, bot_ids=self._bot_ids)
        if inbound is None:
            return
        if inbound.is_group and config.group_disabled:
            return
        if not inbound.is_group and config.dm_disabled:
            return
        if (
            inbound.is_group
            and config.require_mention
            and not inbound.mentioned
        ):
            return
        blocks = await self._blocks(ch, inbound)
        if not blocks:
            return
        message = ChannelMessage(
            sender_id=inbound.sender_id,
            content=tuple(blocks),
            session_id=SESSION_PREFIX + inbound.chat_id,
            reply_to=inbound.reply_to,
            metadata={
                "chat_id": inbound.chat_id,
                "message_id": inbound.message_id,
                "is_group": inbound.is_group,
            },
            is_group=inbound.is_group,
            mentioned=inbound.mentioned,
            message_id=inbound.message_id,
            acl_sender_id=inbound.sender_id,
            session_scope="group" if inbound.is_group else "sender",
            sender_name=inbound.sender_name,
        )
        result = await ch.receive(message)
        if result.status not in {"accepted", "duplicate"}:
            ch.logger.warning(
                "WhatsApp message was not admitted",
                fields={
                    "status": result.status,
                    "reason": result.reason_code or "",
                },
            )

    async def _blocks(
        self,
        ch: ChannelWorkerContext,
        inbound: Inbound,
    ) -> list[ContentBlock]:
        blocks: list[ContentBlock] = []
        if inbound.text:
            blocks.append(ContentBlock("text", text=inbound.text))
        if inbound.media_url:
            attachment = await self._attachment(ch, inbound)
            if attachment is not None:
                blocks.append(
                    ContentBlock(inbound.media_kind, attachment=attachment),
                )
        return blocks

    async def _attachment(
        self,
        ch: ChannelWorkerContext,
        inbound: Inbound,
    ) -> Attachment | None:
        config = self._require_config()
        remote = Attachment(
            inbound.media_url,
            inbound.media_mime or "application/octet-stream",
            inbound.media_name,
        )
        if not config.download_media:
            return remote
        client = self._require_client()
        try:
            data = await client.download(
                inbound.media_url,
                config.max_media_bytes,
            )
        except WahaError as exc:
            ch.logger.warning(
                "WhatsApp media could not be downloaded",
                fields={
                    "reason": exc.code,
                    "message_id": inbound.message_id,
                },
            )
            return remote
        name = self._media_name(inbound)
        return await ch.media.awrite(
            name,
            data,
            mime_type=remote.mime_type,
        )

    @staticmethod
    def _media_name(inbound: Inbound) -> str:
        stem = (
            Path(inbound.media_name).name
            if inbound.media_name
            else inbound.media_kind or "media"
        )
        cleaned = _UNSAFE_NAME.sub("-", stem).strip("-.") or "media"
        prefix = _UNSAFE_NAME.sub("-", inbound.message_id)[-64:]
        return f"{prefix}-{cleaned}"[:180] if prefix else cleaned[:180]

    def _require_client(self) -> WahaClient:
        if self._client is None:
            raise ChannelDeliveryError(
                "CHANNEL_NOT_STARTED",
                side_effect_possible=False,
            )
        return self._client

    def _require_config(self) -> WhatsAppConfig:
        if self._config is None:
            raise ChannelDeliveryError(
                "CHANNEL_NOT_STARTED",
                side_effect_possible=False,
            )
        return self._config

    @staticmethod
    def _chat(target: ReplyTarget) -> str:
        value = target.metadata.get("chat_id") or target.key
        if not isinstance(value, str) or "@" not in value:
            raise ChannelDeliveryError(
                "OUTBOUND_TARGET_UNKNOWN",
                side_effect_possible=False,
            )
        return value

    async def send(
        self,
        ch: ChannelWorkerContext,
        response: ChannelResponse,
    ) -> ChannelSendResult:
        self._require_client()
        config = self._require_config()
        chat = self._chat(response.target)
        parts = plan_parts(response.content)
        if not parts:
            raise ChannelDeliveryError(
                "EMPTY_CONTENT",
                side_effect_possible=False,
            )
        if response.operation == "message.update":
            return await self._update(ch, response, chat, parts)
        if response.operation != "message.create":
            raise ChannelDeliveryError(
                "OPERATION_UNSUPPORTED",
                side_effect_possible=False,
            )
        result = ChannelSendResult("")
        for index, part in enumerate(parts):
            step = await ch.delivery.prepare_step(f"part-{index}")
            if step.completed and step.result is not None:
                result = step.result
                continue
            try:
                payload = await self._deliver(config, chat, part)
            except WahaError as exc:
                raise _delivery_error(exc) from exc
            result = ChannelSendResult(
                message_id(payload), {"kind": part.kind}
            )
            await ch.delivery.record_progress(step, result)
        return result

    async def _deliver(
        self,
        config: WhatsAppConfig,
        chat: str,
        part: Part,
    ) -> Mapping[str, Any]:
        client = self._require_client()
        if part.kind == "text":
            return await client.send_text(
                config.session,
                chat,
                part.text,
            )
        if part.attachment is None:
            raise WahaError("ATTACHMENT_MISSING", side_effect_possible=False)
        return await client.send_media(
            config.session,
            chat,
            part.kind,
            url=part.attachment.url,
            mime_type=part.attachment.mime_type,
            filename=part.attachment.name,
            caption=part.caption,
        )

    async def _update(
        self,
        ch: ChannelWorkerContext,
        response: ChannelResponse,
        chat: str,
        parts: Sequence[Part],
    ) -> ChannelSendResult:
        client = self._require_client()
        config = self._require_config()
        target_id = response.target_delivery_id or ""
        if not target_id and response.previous is not None:
            target_id = response.previous.message_id
        if not target_id:
            raise ChannelDeliveryError(
                "UPDATE_TARGET_UNKNOWN",
                side_effect_possible=False,
            )
        if len(parts) != 1 or parts[0].kind != "text":
            raise ChannelDeliveryError(
                "UPDATE_UNSUPPORTED",
                side_effect_possible=False,
            )
        step = await ch.delivery.prepare_step("edit")
        if step.completed and step.result is not None:
            return step.result
        try:
            payload = await client.edit_text(
                config.session,
                chat,
                target_id,
                parts[0].text,
            )
        except WahaError as exc:
            raise _delivery_error(exc) from exc
        result = ChannelSendResult(message_id(payload) or target_id)
        await ch.delivery.record_progress(step, result)
        return result

    @staticmethod
    async def manage(
        request: ChannelManagementRequest,
    ) -> ChannelManagementResult:
        """Support console pairing flows and the "verify connection" action."""
        handler = _MANAGEMENT_OPERATIONS.get(request.operation)
        if handler is None:
            return ChannelManagementFailure(
                "MANAGEMENT_UNSUPPORTED",
                unsupported=True,
            )
        try:
            config = WhatsAppConfig.from_mapping(dict(request.config))
        except ValueError:
            return ChannelManagementFailure("CONFIG_INVALID")
        client = request.resources.connection(
            WahaClient(
                config.waha_url,
                config.api_key,
                timeout=config.request_timeout,
            ),
            f"waha-{request.operation.replace('.', '-')}",
        )
        return await handler(request, config, client)


async def _manage_verify(
    request: ChannelManagementRequest,
    config: WhatsAppConfig,
    client: WahaClient,
) -> ChannelManagementResult:
    level = request.verification_level or "reachability"
    try:
        info = await client.get_session(config.session)
    except WahaError as exc:
        return ChannelVerification(
            level,
            "failed",
            reason_code=exc.code,
            notes=(exc.message[:200],),
        )
    if info is None:
        return ChannelVerification(
            level,
            "failed",
            reason_code="WAHA_SESSION_MISSING",
            notes=(
                f"Create session '{config.session}' at {config.dashboard_url}",
            ),
        )
    status = _session_status(info)
    if level == "credentials" and status != "WORKING":
        return ChannelVerification(
            level,
            "failed",
            reason_code="WAHA_SESSION_NOT_WORKING",
            notes=(f"Session status: {status}",),
        )
    return ChannelVerification(
        level,
        "passed",
        notes=(f"Session status: {status}",),
    )


async def _manage_qr_fetch(
    request: ChannelManagementRequest,
    config: WhatsAppConfig,
    client: WahaClient,
) -> ChannelManagementResult:
    """Start the WAHA session if needed, then hand back its pairing payload."""
    try:
        info = await client.get_session(config.session)
        status = _session_status(info) if info is not None else ""
        if info is None:
            if not config.auto_start:
                return ChannelManagementFailure("WAHA_SESSION_MISSING")
            await client.create_session(config.session, start=True)
        elif status == "WORKING":
            return ChannelManagementFailure("WAHA_ALREADY_PAIRED")
        elif status not in _PAIRING_STATUSES:
            if not config.auto_start:
                return ChannelManagementFailure("WAHA_SESSION_NOT_STARTED")
            await client.start_session(config.session)
        return await _pairing_payload(request, config, client)
    except WahaError as exc:
        return ChannelManagementFailure(exc.code)


async def _pairing_payload(
    request: ChannelManagementRequest,
    config: WhatsAppConfig,
    client: WahaClient,
) -> ChannelManagementResult:
    """Retry briefly: WAHA serves a payload only once it wants a scan."""
    reason = "WAHA_QR_UNAVAILABLE"
    for delay in _QR_RETRY_DELAYS:
        if delay:
            if request.remaining_timeout() <= delay:
                break
            await asyncio.sleep(delay)
        try:
            value = await client.pairing_qr(config.session)
        except WahaError as exc:
            if exc.status not in _QR_PENDING_STATUSES:
                raise
            reason = exc.code
            continue
        return ChannelQRCode(
            value,
            f"{int(time.time())}.{token_urlsafe(_CONTINUATION_BYTES)}",
            _QR_TTL_SECONDS,
        )
    return ChannelManagementFailure(reason)


async def _manage_qr_poll(
    request: ChannelManagementRequest,
    config: WhatsAppConfig,
    client: WahaClient,
) -> ChannelManagementResult:
    """Map the WAHA session status onto the console QR poll vocabulary."""
    try:
        info = await client.get_session(config.session)
    except WahaError as exc:
        return ChannelAuthorization("fail", {"fail_reason": exc.code})
    if info is None:
        return ChannelAuthorization(
            "fail",
            {"fail_reason": "WAHA_SESSION_MISSING"},
        )
    status = _session_status(info)
    if status == "WORKING":
        return ChannelAuthorization("success", {"status": status})
    if status in _PAIRING_FAILURES:
        return ChannelAuthorization(
            "fail",
            {"fail_reason": f"WAHA_SESSION_{status}"},
        )
    if status == "SCAN_QR_CODE":
        if _qr_is_stale(request.continuation):
            return ChannelAuthorization(
                "expired",
                {"fail_reason": "WAHA_QR_EXPIRED"},
            )
        return ChannelAuthorization("waiting")
    return ChannelAuthorization(status.lower() if status else "waiting")


def _session_status(info: Mapping[str, Any]) -> str:
    return str(info.get("status") or "UNKNOWN").upper()


def _qr_is_stale(continuation: str | None) -> bool:
    """A parked QR code is dead after WAHA's first 60 second window."""
    if not continuation:
        return False
    stamp, _, _ = continuation.partition(".")
    try:
        fetched = float(stamp)
    except ValueError:
        return False
    return time.time() - fetched >= _QR_TTL_SECONDS - 5


_MANAGEMENT_OPERATIONS = {
    "connection.verify": _manage_verify,
    "qrcode.fetch": _manage_qr_fetch,
    "qrcode.poll": _manage_qr_poll,
}
_PAIRING_STATUSES = {
    "SCAN_QR_CODE",
    "PASSKEY_REQUIRED",
    "PASSKEY_CONFIRMATION_REQUIRED",
}
_PAIRING_FAILURES = {
    "FAILED",
    "STOPPED",
    "PASSKEY_REQUIRED",
    "PASSKEY_CONFIRMATION_REQUIRED",
}
_QR_PENDING_STATUSES = {404, 409, 422}
_QR_RETRY_DELAYS = (0.0, 0.4, 0.8, 1.2)
_QR_TTL_SECONDS = 60
_CONTINUATION_BYTES = 24

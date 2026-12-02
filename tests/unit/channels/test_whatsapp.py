# -*- coding: utf-8 -*-
"""Driver behaviour with fake host callbacks and a mock WAHA transport."""

import asyncio
import json
from pathlib import Path

import httpx
import pytest

from qwenpaw.plugins.channel_management import ChannelManagementRequest
from qwenpaw.plugins.channel_workers import (
    ChannelContent,
    ChannelDeliveryError,
    ChannelDeliveryStep,
    ChannelReceiveResult,
    ChannelResponse,
    ChannelSendResult,
    ReplyTarget,
)
from qwenpaw.plugins.messages import Attachment

from plugins.channel.whatsapp.qwenpaw_channel_whatsapp.config import (
    WhatsAppConfig,
)
from plugins.channel.whatsapp.qwenpaw_channel_whatsapp import driver as mod
from plugins.channel.whatsapp.qwenpaw_channel_whatsapp.driver import (
    WhatsAppDriver,
)
from plugins.channel.whatsapp.qwenpaw_channel_whatsapp.waha import (
    WahaClient,
)

BASE = "http://waha.test"


class FakeStream:
    """Stream double that records its subscription and never blocks stop."""

    instances: list["FakeStream"] = []

    def __init__(self, url, on_event, **kwargs):
        self.url = url
        self.on_event = on_event
        self.kwargs = kwargs
        self.stopped = False
        FakeStream.instances.append(self)

    def stop(self) -> None:
        self.stopped = True

    async def run(self) -> None:
        await asyncio.Event().wait()


class FakeResources:
    def __init__(self) -> None:
        self.tasks: list[asyncio.Task] = []
        self.connections: list[object] = []

    def connection(self, client, description="connection", timeout=None):
        self.connections.append(client)
        return client

    def task(self, coroutine, description="task"):
        task = asyncio.create_task(coroutine)
        self.tasks.append(task)
        return task


class FakeDelivery:
    def __init__(self) -> None:
        self.steps: dict[str, ChannelDeliveryStep] = {}
        self.effects: list[str] = []

    async def prepare_step(self, name):
        step = self.steps.get(name)
        if step is not None:
            return step
        self.effects.append(name)
        return ChannelDeliveryStep(f"step-{name}", name, False, None)

    async def record_progress(self, step, result):
        self.steps[step.name] = ChannelDeliveryStep(
            step.id,
            step.name,
            True,
            result,
        )


class FakeMedia:
    def __init__(self, root: Path) -> None:
        self.root = root

    async def awrite(
        self, name, data, *, mime_type="application/octet-stream"
    ):
        path = self.root / name
        path.write_bytes(data)
        return Attachment(path.as_uri(), mime_type, path.name)


class FakeLogger:
    def __init__(self) -> None:
        self.lines: list[tuple[str, str]] = []

    def info(self, message, *, fields=None):
        self.lines.append(("info", message))

    def warning(self, message, *, fields=None):
        self.lines.append(("warning", message))


class FakeChannel:
    def __init__(self, config: dict, root: Path) -> None:
        self.config = config
        self.resources = FakeResources()
        self.delivery = FakeDelivery()
        self.media = FakeMedia(root)
        self.logger = FakeLogger()
        self.statuses: list[str] = []
        self.messages = []

    async def report_status(self, status):
        self.statuses.append(status)

    async def receive(self, message):
        self.messages.append(message)
        return ChannelReceiveResult("accepted", "response-handle")


def _client(handler) -> WahaClient:
    return WahaClient(BASE, transport=httpx.MockTransport(handler))


def _driver(handler, **kwargs) -> WhatsAppDriver:
    return WhatsAppDriver(
        client=_client(handler),
        stream_factory=FakeStream,
        **kwargs,
    )


def _config(**overrides) -> dict:
    values = {
        "waha_url": BASE,
        "session": "default",
        "require_mention": True,
    }
    values.update(overrides)
    return values


def _working(request: httpx.Request) -> httpx.Response:
    if request.url.path == "/api/sessions/default":
        return httpx.Response(
            200,
            json={
                "name": "default",
                "status": "WORKING",
                "me": {"id": "6281234567890@c.us"},
            },
        )
    raise AssertionError(f"unexpected request: {request.method} {request.url}")


async def _started(handler, tmp_path, **overrides):
    FakeStream.instances.clear()
    ch = FakeChannel(_config(**overrides), tmp_path)
    driver = _driver(handler)
    await driver.start(ch)
    return driver, ch, FakeStream.instances[-1]


async def test_start_reports_connected_and_subscribes(tmp_path):
    driver, ch, stream = await _started(_working, tmp_path)
    try:
        assert ch.statuses == ["connecting", "connected"]
        assert stream.url == (
            f"ws://waha.test/ws?session=default"
            f"&events=message&events=session.status"
        )
        assert ch.resources.tasks
    finally:
        await driver.stop(ch)


async def test_start_creates_a_missing_session(tmp_path):
    created = []

    def handler(request):
        if request.url.path == "/api/sessions/default":
            return httpx.Response(404, json={"message": "missing"})
        if request.url.path == "/api/sessions" and request.method == "POST":
            created.append(json.loads(request.content))
            return httpx.Response(201, json={"name": "default"})
        raise AssertionError(f"unexpected request: {request.method}")

    driver, ch, _ = await _started(handler, tmp_path)
    try:
        assert created == [{"name": "default", "start": True}]
        assert ch.statuses == ["connecting"]
    finally:
        await driver.stop(ch)


async def test_unreachable_gateway_fails_the_start(tmp_path):
    def handler(request):
        raise httpx.ConnectError("down", request=request)

    ch = FakeChannel(_config(), tmp_path)
    driver = _driver(handler)
    with pytest.raises(RuntimeError):
        await driver.start(ch)
    assert ch.statuses[-1] == "failed"


async def test_direct_message_is_admitted_with_its_chat_identity(tmp_path):
    driver, ch, stream = await _started(_working, tmp_path)
    try:
        await stream.on_event(
            {
                "event": "message",
                "me": {"id": "6281234567890@c.us"},
                "payload": {
                    "id": "false_628111@c.us_ABC",
                    "from": "628111@c.us",
                    "fromMe": False,
                    "body": "halo",
                    "notifyName": "Budi",
                },
            },
        )
    finally:
        await driver.stop(ch)
    assert len(ch.messages) == 1
    message = ch.messages[0]
    assert message.content[0].text == "halo"
    assert message.sender_id == "628111@c.us"
    assert message.session_id == "whatsapp:628111@c.us"
    assert message.session_scope == "sender"
    assert message.message_id == "false_628111@c.us_ABC"


async def test_group_message_needs_a_mention_when_required(tmp_path):
    driver, ch, stream = await _started(_working, tmp_path)
    payload = {
        "event": "message",
        "me": {"id": "6281234567890@c.us"},
        "payload": {
            "id": "false_120@g.us_1",
            "from": "1203630@g.us",
            "participant": "628111@c.us",
            "fromMe": False,
            "body": "halo semua",
        },
    }
    try:
        await stream.on_event(payload)
        assert ch.messages == []
        payload["payload"]["body"] = "@6281234567890 halo"
        await stream.on_event(payload)
    finally:
        await driver.stop(ch)
    assert len(ch.messages) == 1
    assert ch.messages[0].is_group is True
    assert ch.messages[0].session_scope == "group"
    assert ch.messages[0].sender_id == "628111@c.us"


async def test_group_message_is_admitted_when_mention_is_not_required(
    tmp_path,
):
    driver, ch, stream = await _started(
        _working,
        tmp_path,
        require_mention=False,
    )
    try:
        await stream.on_event(
            {
                "event": "message",
                "payload": {
                    "id": "false_120@g.us_2",
                    "from": "1203630@g.us",
                    "participant": "628111@c.us",
                    "body": "tanpa mention",
                },
            },
        )
    finally:
        await driver.stop(ch)
    assert len(ch.messages) == 1


async def test_media_is_downloaded_into_plugin_media(tmp_path):
    def handler(request):
        if request.url.path == "/api/sessions/default":
            return httpx.Response(200, json={"status": "WORKING"})
        if request.url.path == "/api/files/photo.jpg":
            return httpx.Response(200, content=b"jpeg-bytes")
        raise AssertionError(f"unexpected request: {request.url}")

    driver, ch, stream = await _started(handler, tmp_path)
    try:
        await stream.on_event(
            {
                "event": "message",
                "payload": {
                    "id": "false_628111@c.us_IMG",
                    "from": "628111@c.us",
                    "body": "",
                    "media": {
                        "url": f"{BASE}/api/files/photo.jpg",
                        "mimetype": "image/jpeg",
                        "filename": "photo.jpg",
                    },
                },
            },
        )
    finally:
        await driver.stop(ch)
    blocks = ch.messages[0].content
    assert blocks[0].type == "image"
    attachment = blocks[0].attachment
    assert attachment is not None
    assert attachment.url.startswith("file://")
    assert Path(attachment.url[7:]).read_bytes() == b"jpeg-bytes"


def _response(content, operation="message.create", **kwargs):
    return ChannelResponse(
        delivery_id="delivery-1",
        target=ReplyTarget(
            "628111@c.us",
            user_id="628111@c.us",
            session_id="whatsapp:628111@c.us",
            metadata={"chat_id": "628111@c.us"},
        ),
        operation=operation,
        content=content,
        **kwargs,
    )


def _text_channel(tmp_path, handler=None):
    calls = []

    def default_handler(request):
        calls.append(
            (request.method, request.url.path, json.loads(request.content))
        )
        if request.url.path == "/api/sendText":
            return httpx.Response(200, json={"id": "sent-1"})
        raise AssertionError(f"unexpected request: {request.url}")

    ch = FakeChannel(_config(), tmp_path)
    driver = _driver(handler or default_handler)
    driver._config = WhatsAppConfig.from_mapping(ch.config)
    driver._client = _client(handler or default_handler)
    return driver, ch, calls


async def test_send_text_is_journaled_once(tmp_path):
    driver, ch, calls = _text_channel(tmp_path)
    result = await driver.send(
        ch,
        _response((ChannelContent("text", text="**halo**"),)),
    )
    assert result == ChannelSendResult("sent-1", {"kind": "text"})
    assert calls == [
        (
            "POST",
            "/api/sendText",
            {
                "session": "default",
                "chatId": "628111@c.us",
                "text": "*halo*",
            },
        ),
    ]
    assert ch.delivery.steps["part-0"].completed is True


async def test_send_skips_steps_already_confirmed(tmp_path):
    driver, ch, calls = _text_channel(tmp_path)
    ch.delivery.steps["part-0"] = ChannelDeliveryStep(
        "step-part-0",
        "part-0",
        True,
        ChannelSendResult("sent-1"),
    )
    result = await driver.send(
        ch,
        _response((ChannelContent("text", text="halo"),)),
    )
    assert result.message_id == "sent-1"
    assert calls == []


async def test_partial_send_reports_unknown_side_effects(tmp_path):
    state = {"image_attempts": 0}

    def handler(request):
        if request.url.path == "/api/sendText":
            return httpx.Response(200, json={"id": "text-1"})
        if request.url.path == "/api/sendImage":
            state["image_attempts"] += 1
            if state["image_attempts"] == 1:
                return httpx.Response(500, json={"message": "boom"})
            return httpx.Response(200, json={"id": "image-1"})
        raise AssertionError(f"unexpected request: {request.url}")

    driver, ch, _ = _text_channel(tmp_path, handler)
    content = (
        ChannelContent("text", text="lihat ini"),
        ChannelContent(
            "image",
            attachment=Attachment(
                "https://cdn.example.com/a.png", "image/png"
            ),
        ),
    )
    with pytest.raises(ChannelDeliveryError) as caught:
        await driver.send(ch, _response(content))
    assert caught.value.reason_code == "WAHA_SERVER_ERROR"
    assert caught.value.side_effect_possible is True
    retried = await driver.send(ch, _response(content))
    assert retried.message_id == "image-1"
    assert state["image_attempts"] == 2


async def test_empty_content_is_rejected_without_effects(tmp_path):
    driver, ch, calls = _text_channel(tmp_path)
    with pytest.raises(ChannelDeliveryError) as caught:
        await driver.send(ch, _response(()))
    assert caught.value.reason_code == "EMPTY_CONTENT"
    assert caught.value.side_effect_possible is False
    assert calls == []


async def test_send_requires_a_chat_target(tmp_path):
    driver, ch, _ = _text_channel(tmp_path)
    response = ChannelResponse(
        delivery_id="delivery-1",
        target=ReplyTarget("", user_id="", session_id="whatsapp:"),
        operation="message.create",
        content=(ChannelContent("text", text="halo"),),
    )
    with pytest.raises(ChannelDeliveryError) as caught:
        await driver.send(ch, response)
    assert caught.value.reason_code == "OUTBOUND_TARGET_UNKNOWN"


def _management(
    resources,
    operation="connection.verify",
    level="credentials",
    continuation=None,
    **config,
):
    return ChannelManagementRequest(
        request_id="request-1",
        plugin_id="whatsapp",
        workspace_id="default",
        channel_key="whatsapp",
        operation=operation,
        config=_config(**config),
        resources=resources,
        deadline=asyncio.get_running_loop().time() + 30,
        continuation=continuation,
        verification_level=level,
    )


async def test_verify_passes_for_a_working_session(monkeypatch):
    def handler(request):
        return httpx.Response(200, json={"status": "WORKING"})

    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(handler))
    result = await WhatsAppDriver.manage(_management(FakeResources()))
    assert result.verdict == "passed"
    assert result.notes == ("Session status: WORKING",)


async def test_verify_reports_a_missing_session(monkeypatch):
    def handler(request):
        return httpx.Response(404, json={"message": "missing"})

    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(handler))
    result = await WhatsAppDriver.manage(_management(FakeResources()))
    assert result.verdict == "failed"
    assert result.reason_code == "WAHA_SESSION_MISSING"


async def test_unsupported_management_operation_is_declared():
    result = await WhatsAppDriver.manage(
        _management(FakeResources(), operation="qrcode.cancel"),
    )
    assert result.unsupported is True


def _pairing(request):
    if request.url.path == "/api/sessions/default":
        return httpx.Response(
            200,
            json={"name": "default", "status": "SCAN_QR_CODE"},
        )
    if request.url.path == "/api/default/auth/qr":
        assert request.url.params.get("format") == "raw"
        return httpx.Response(200, json={"value": "2@pairing-payload"})
    raise AssertionError(f"unexpected request: {request.method} {request.url}")


async def test_qrcode_fetch_returns_the_pairing_payload(monkeypatch):
    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(_pairing))
    result = await WhatsAppDriver.manage(
        _management(FakeResources(), operation="qrcode.fetch"),
    )
    assert result.scan_url == "2@pairing-payload"
    assert result.continuation
    assert result.expires_in_seconds == 60


async def test_qrcode_fetch_starts_a_missing_session(monkeypatch):
    seen: list[str] = []

    def handler(request):
        seen.append(f"{request.method} {request.url.path}")
        if request.url.path == "/api/sessions/default":
            return httpx.Response(404, json={"message": "missing"})
        if request.url.path == "/api/sessions":
            return httpx.Response(201, json={"status": "STARTING"})
        if request.url.path == "/api/default/auth/qr":
            return httpx.Response(200, json={"value": "2@fresh"})
        raise AssertionError(f"unexpected request: {request.url}")

    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(handler))
    result = await WhatsAppDriver.manage(
        _management(FakeResources(), operation="qrcode.fetch"),
    )
    assert result.scan_url == "2@fresh"
    assert seen[:2] == ["GET /api/sessions/default", "POST /api/sessions"]


async def test_qrcode_fetch_without_auto_start_needs_a_session(monkeypatch):
    def handler(request):
        return httpx.Response(404, json={"message": "missing"})

    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(handler))
    result = await WhatsAppDriver.manage(
        _management(
            FakeResources(), operation="qrcode.fetch", auto_start=False
        ),
    )
    assert result.reason_code == "WAHA_SESSION_MISSING"


async def test_qrcode_fetch_reports_an_already_paired_session(monkeypatch):
    def handler(request):
        return httpx.Response(200, json={"status": "WORKING"})

    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(handler))
    result = await WhatsAppDriver.manage(
        _management(FakeResources(), operation="qrcode.fetch"),
    )
    assert result.reason_code == "WAHA_ALREADY_PAIRED"


async def test_qrcode_poll_reports_a_paired_session(monkeypatch):
    def handler(request):
        return httpx.Response(
            200,
            json={"status": "WORKING", "me": {"id": "628@c.us"}},
        )

    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(handler))
    result = await WhatsAppDriver.manage(
        _management(FakeResources(), operation="qrcode.poll"),
    )
    assert result.status == "success"
    assert result.credentials == {"status": "WORKING"}


async def test_qrcode_poll_waits_while_the_qr_is_unscanned(monkeypatch):
    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(_pairing))
    result = await WhatsAppDriver.manage(
        _management(FakeResources(), operation="qrcode.poll"),
    )
    assert result.status == "waiting"


async def test_qrcode_poll_expires_a_qr_that_waited_too_long(monkeypatch):
    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(_pairing))
    result = await WhatsAppDriver.manage(
        _management(
            FakeResources(),
            operation="qrcode.poll",
            continuation="1.deadbeef",
        ),
    )
    assert result.status == "expired"
    assert result.credentials == {"fail_reason": "WAHA_QR_EXPIRED"}


async def test_qrcode_poll_reports_a_failed_session(monkeypatch):
    def handler(request):
        return httpx.Response(200, json={"status": "FAILED"})

    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(handler))
    result = await WhatsAppDriver.manage(
        _management(FakeResources(), operation="qrcode.poll"),
    )
    assert result.status == "fail"
    assert result.credentials == {"fail_reason": "WAHA_SESSION_FAILED"}


async def test_qrcode_poll_reports_a_missing_session(monkeypatch):
    def handler(request):
        return httpx.Response(404, json={"message": "missing"})

    monkeypatch.setattr(mod, "WahaClient", lambda *a, **k: _client(handler))
    result = await WhatsAppDriver.manage(
        _management(FakeResources(), operation="qrcode.poll"),
    )
    assert result.status == "fail"
    assert result.credentials == {"fail_reason": "WAHA_SESSION_MISSING"}


async def test_stop_cancels_the_event_task(tmp_path):
    driver, ch, stream = await _started(_working, tmp_path)
    task = ch.resources.tasks[0]
    await driver.stop(ch)
    assert stream.stopped is True
    assert task.cancelled() or task.done()


async def test_disabled_channel_does_not_contact_the_gateway(tmp_path):
    def handler(request):
        raise AssertionError("no request expected when disabled")

    ch = FakeChannel(_config(enabled=False), tmp_path)
    driver = _driver(handler)
    await driver.start(ch)
    assert ch.statuses == ["disconnected"]
    assert ch.resources.tasks == []


async def test_send_without_start_is_rejected(tmp_path):
    ch = FakeChannel(_config(), tmp_path)
    driver = _driver(lambda request: httpx.Response(500))
    with pytest.raises(ChannelDeliveryError) as caught:
        await driver.send(ch, _response((ChannelContent("text", text="x"),)))
    assert caught.value.reason_code == "CHANNEL_NOT_STARTED"
    assert caught.value.side_effect_possible is False


async def test_disabled_direct_messages_are_ignored(tmp_path):
    driver, ch, stream = await _started(_working, tmp_path, dm_disabled=True)
    try:
        await stream.on_event(
            {
                "event": "message",
                "payload": {
                    "id": "false_628111@c.us_1",
                    "from": "628111@c.us",
                    "body": "halo",
                },
            },
        )
    finally:
        await driver.stop(ch)
    assert ch.messages == []


async def test_status_events_without_a_status_are_ignored(tmp_path):
    driver, ch, stream = await _started(_working, tmp_path)
    before = list(ch.statuses)
    try:
        await stream.on_event({"event": "session.status", "payload": {}})
    finally:
        await driver.stop(ch)
    assert ch.statuses == before

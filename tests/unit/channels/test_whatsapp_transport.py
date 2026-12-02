# -*- coding: utf-8 -*-
"""WAHA REST client tests against a mock transport."""

import base64
import json

import httpx
import pytest

from plugins.channel.whatsapp.qwenpaw_channel_whatsapp.waha import (
    WahaClient,
    WahaError,
    WahaUnavailable,
    message_id,
)

BASE = "http://waha.test"


def _client(handler, **kwargs) -> WahaClient:
    return WahaClient(
        BASE,
        kwargs.pop("api_key", ""),
        transport=httpx.MockTransport(handler),
        **kwargs,
    )


async def test_get_session_returns_none_when_absent():
    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/sessions/default"
        return httpx.Response(404, json={"message": "not found"})

    client = _client(handler)
    try:
        assert await client.get_session("default") is None
    finally:
        await client.aclose()


async def test_unauthorized_is_reported_without_a_retry():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"message": "invalid key"})

    client = _client(handler, api_key="secret")
    try:
        with pytest.raises(WahaError) as caught:
            await client.get_session("default")
    finally:
        await client.aclose()
    assert caught.value.code == "WAHA_UNAUTHORIZED"
    assert caught.value.retryable is False
    assert caught.value.side_effect_possible is False


async def test_api_key_is_sent_as_a_header():
    seen = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        seen["key"] = request.headers.get("x-api-key")
        return httpx.Response(
            200, json={"name": "default", "status": "WORKING"}
        )

    client = _client(handler, api_key="secret")
    try:
        assert await client.get_session("default") == {
            "name": "default",
            "status": "WORKING",
        }
    finally:
        await client.aclose()
    assert seen["key"] == "secret"


async def test_connect_failures_are_retryable_and_unavailable():
    async def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    client = _client(handler)
    try:
        with pytest.raises(WahaUnavailable) as caught:
            await client.get_session("default")
    finally:
        await client.aclose()
    assert caught.value.retryable is True


async def test_send_text_converts_markdown_and_parses_the_id():
    bodies = []

    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/sendText"
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"id": "true_628111@c.us_XYZ"})

    client = _client(handler)
    try:
        payload = await client.send_text(
            "default",
            "628111@c.us",
            "**halo** dunia",
        )
    finally:
        await client.aclose()
    assert bodies == [
        {
            "session": "default",
            "chatId": "628111@c.us",
            "text": "*halo* dunia",
        },
    ]
    assert message_id(payload) == "true_628111@c.us_XYZ"


async def test_send_media_keeps_remote_urls_remote():
    bodies = []

    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/sendImage"
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"id": "img"})

    client = _client(handler)
    try:
        await client.send_media(
            "default",
            "628111@c.us",
            "image",
            url="https://cdn.example.com/a.png",
            mime_type="image/png",
            filename="a.png",
            caption="**caption**",
        )
    finally:
        await client.aclose()
    assert bodies[0]["file"] == {
        "url": "https://cdn.example.com/a.png",
        "mimetype": "image/png",
        "filename": "a.png",
    }
    assert bodies[0]["caption"] == "*caption*"


async def test_send_media_reads_local_files_as_base64(tmp_path):
    local = tmp_path / "report.pdf"
    local.write_bytes(b"%PDF-1.4 test")
    bodies = []

    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/sendFile"
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={"id": "doc"})

    client = _client(handler)
    try:
        await client.send_media(
            "default",
            "628111@c.us",
            "file",
            url=local.as_uri(),
            mime_type="application/pdf",
            filename="report.pdf",
        )
    finally:
        await client.aclose()
    assert base64.b64decode(bodies[0]["file"]["data"]) == b"%PDF-1.4 test"
    assert "url" not in bodies[0]["file"]


async def test_edit_text_targets_the_existing_message():
    seen = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"id": "true_1@c.us_XYZ"})

    client = _client(handler)
    try:
        await client.edit_text(
            "default",
            "1203630@g.us",
            "true_1203630@g.us_ABC",
            "updated",
        )
    finally:
        await client.aclose()
    assert seen["method"] == "PUT"
    assert seen["path"] == (
        "/api/default/chats/1203630@g.us/messages/true_1203630@g.us_ABC"
    )
    assert seen["body"] == {"text": "updated"}


async def test_download_enforces_the_size_limit():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"x" * 64)

    client = _client(handler)
    try:
        with pytest.raises(WahaError) as caught:
            await client.download("http://waha.test/api/files/a.jpg", 32)
    finally:
        await client.aclose()
    assert caught.value.code == "WAHA_MEDIA_TOO_LARGE"


async def test_download_returns_the_body():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"binary")

    client = _client(handler)
    try:
        data = await client.download("http://waha.test/api/files/a.jpg", 1024)
    finally:
        await client.aclose()
    assert data == b"binary"

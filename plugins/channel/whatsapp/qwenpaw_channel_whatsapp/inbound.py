# -*- coding: utf-8 -*-
"""Translate WAHA ``message`` events into channel values, without I/O."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

_GROUP_SUFFIXES = ("@g.us",)
_IGNORED_SUFFIXES = ("@newsletter", "@broadcast")
_IGNORED_CHATS = {"status@broadcast"}
_IMAGE_TYPES = ("image/",)
_VIDEO_TYPES = ("video/",)
_AUDIO_TYPES = ("audio/", "application/ogg")
_NUMBER = re.compile(r"\D+")

MEDIA_KIND_BY_TYPE = {
    "image": "image",
    "video": "video",
    "audio": "audio",
    "file": "file",
}


@dataclass(frozen=True)
class Inbound:
    """One inbound WhatsApp message, independent of the host callbacks."""

    message_id: str
    chat_id: str
    sender_id: str
    sender_name: str = ""
    text: str = ""
    is_group: bool = False
    mentioned: bool = False
    reply_to: str = ""
    media_url: str = ""
    media_mime: str = ""
    media_name: str = ""
    media_kind: str = ""


def chat_id(payload: Mapping[str, Any]) -> str:
    """Return the conversation WAHA would address when replying."""
    value = payload.get("chatId") or payload.get("from") or payload.get("to")
    return value if isinstance(value, str) else ""


def is_group(chat: str) -> bool:
    return chat.endswith(_GROUP_SUFFIXES)


def media_kind(mime_type: str) -> str:
    """Classify an attachment so the host can pick a content block."""
    value = (mime_type or "").lower()
    if value.startswith(_IMAGE_TYPES):
        return "image"
    if value.startswith(_VIDEO_TYPES):
        return "video"
    if value.startswith(_AUDIO_TYPES):
        return "audio"
    return "file"


def _sender(payload: Mapping[str, Any], chat: str, group: bool) -> str:
    if group:
        for key in ("participant", "author", "senderId"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value
        data = payload.get("_data")
        if isinstance(data, Mapping):
            key = data.get("key")
            if isinstance(key, Mapping):
                value = key.get("participant")
                if isinstance(value, str) and value:
                    return value
    return chat


def _sender_name(payload: Mapping[str, Any]) -> str:
    for key in ("notifyName", "pushName", "senderName"):
        value = payload.get(key)
        if isinstance(value, str) and value:
            return value[:128]
    data = payload.get("_data")
    if isinstance(data, Mapping):
        value = data.get("notifyName")
        if isinstance(value, str) and value:
            return value[:128]
    return ""


def _body(payload: Mapping[str, Any]) -> str:
    for key in ("body", "caption", "text"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return ""


def _media(payload: Mapping[str, Any]) -> Mapping[str, Any]:
    value = payload.get("media")
    return value if isinstance(value, Mapping) else {}


def identifies(text: str, identifiers: Sequence[str]) -> bool:
    """Whether ``text`` mentions any configured bot identity."""
    lowered = text.lower()
    for identifier in identifiers:
        value = (identifier or "").strip()
        if not value:
            continue
        if value.lower() in lowered:
            return True
        local = value.split("@", 1)[0]
        digits = _NUMBER.sub("", local)
        if len(digits) >= 6 and re.search(rf"@{digits}\b", lowered):
            return True
    return False


def _mentioned(
    payload: Mapping[str, Any],
    text: str,
    bot_ids: Sequence[str],
) -> bool:
    if identifies(text, bot_ids):
        return True
    reply_to = payload.get("replyTo")
    if isinstance(reply_to, Mapping):
        participant = reply_to.get("participant")
        if isinstance(participant, str) and participant in bot_ids:
            return True
    return False


def _identifier(payload: Mapping[str, Any], chat: str, text: str) -> str:
    value = payload.get("id")
    if isinstance(value, str) and value:
        return value
    stamp = payload.get("timestamp")
    material = f"{chat}|{stamp}|{text}|{payload.get('participant', '')}"
    return "whatsapp-" + hashlib.sha256(material.encode()).hexdigest()


def build_inbound(
    payload: Mapping[str, Any],
    *,
    bot_ids: Sequence[str] = (),
) -> Inbound | None:
    """Return the message worth admitting, or ``None`` when it is ignored."""
    if not isinstance(payload, Mapping):
        return None
    if payload.get("fromMe") is True:
        return None
    chat = chat_id(payload)
    if not chat or chat in _IGNORED_CHATS:
        return None
    if chat.endswith(_IGNORED_SUFFIXES):
        return None
    text = _body(payload)
    media = _media(payload)
    media_url = media.get("url") if isinstance(media, Mapping) else ""
    if not text and not media_url:
        return None
    group = is_group(chat)
    sender = _sender(payload, chat, group)
    reply_to = ""
    quoted = payload.get("replyTo")
    if isinstance(quoted, Mapping):
        value = quoted.get("id")
        if isinstance(value, str):
            reply_to = value
    mime_type = str(media.get("mimetype") or "") if media_url else ""
    filename = str(media.get("filename") or "") if media_url else ""
    return Inbound(
        message_id=_identifier(payload, chat, text),
        chat_id=chat,
        sender_id=sender,
        sender_name=_sender_name(payload),
        text=text,
        is_group=group,
        mentioned=_mentioned(payload, text, bot_ids),
        reply_to=reply_to,
        media_url=str(media_url or ""),
        media_mime=mime_type,
        media_name=filename,
        media_kind=media_kind(mime_type) if media_url else "",
    )

# -*- coding: utf-8 -*-
"""Plan the WAHA effects for one host response, without doing them."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Sequence

from qwenpaw.plugins.messages import Attachment, ContentBlock

from .formatting import DEFAULT_CHUNK_LIMIT, split_text

CAPTION_LIMIT = 1024
_MEDIA_TYPES = {"image", "video", "audio", "file"}
_IGNORED_TYPES = {"thinking", "tool_call", "tool_result"}


@dataclass(frozen=True)
class Part:
    """One platform effect: a text message or one attachment."""

    kind: str
    text: str = ""
    attachment: Attachment | None = None
    caption: str = ""


def _text_blocks(blocks: Sequence[ContentBlock]) -> Iterable[ContentBlock]:
    for block in blocks:
        if block.type == "text" and block.text.strip():
            yield block


def _media_block(block: ContentBlock) -> bool:
    return block.type in _MEDIA_TYPES and block.attachment is not None


def plan_parts(
    content: Sequence[ContentBlock],
    *,
    limit: int = DEFAULT_CHUNK_LIMIT,
) -> list[Part]:
    """Collapse response content into the smallest correct effect list.

    Text is chunked on paragraph boundaries. A short trailing text block is
    attached to the preceding media item as its caption, because WhatsApp
    shows captions inside the bubble instead of as a second message.
    """
    blocks = list(content)
    parts: list[Part] = []
    index = 0
    while index < len(blocks):
        block = blocks[index]
        index += 1
        if block.type in _IGNORED_TYPES:
            continue
        if _media_block(block):
            caption = ""
            if index + 1 == len(blocks) and blocks[index].type == "text":
                candidate = blocks[index].text.strip()
                if candidate and len(candidate) <= CAPTION_LIMIT:
                    caption = candidate
                    index += 1
            parts.append(
                Part(
                    kind=block.type,
                    attachment=block.attachment,
                    caption=caption,
                ),
            )
            continue
        if block.type != "text":
            continue
        for chunk in split_text(block.text, limit):
            parts.append(Part(kind="text", text=chunk))
    return parts

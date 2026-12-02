# -*- coding: utf-8 -*-
"""WhatsApp text formatting and chunking, without platform I/O."""

from __future__ import annotations

import re

# WhatsApp keeps this well under the protocol limit while leaving room for
# prefixes and formatting characters added by the client.
DEFAULT_CHUNK_LIMIT = 4000

_FENCE = re.compile(r"```([^\n`]*)\n?(.*?)```", re.S)
_LINK = re.compile(r"\[([^\]\n]+)\]\((https?://[^)\s]+)\)")
_HEADING = re.compile(r"^#{1,6}\s+(.*)$", re.M)
_BOLD = re.compile(r"\*\*(?!\s)(.+?)(?<!\s)\*\*", re.S)
_ITALIC_STAR = re.compile(r"(?<!\*)\*(?!\s)([^*\n]+?)(?<!\s)\*(?!\*)")
_ITALIC_UNDER = re.compile(r"(?<!\w)__(?!\s)(.+?)(?<!\s)__(?!\w)")
_STRIKE = re.compile(r"~~(?!\s)(.+?)(?<!\s)~~")
_BULLET = re.compile(r"^(\s*)[-*+]\s+", re.M)
_STASH = "\x00{}\x00"


def _fenced(match: re.Match[str]) -> str:
    language, body = match.group(1).strip(), match.group(2)
    if not body.endswith("\n"):
        body += "\n"
    return "```" + (language + "\n" if language else "") + body + "```"


def to_whatsapp_markdown(text: str) -> str:
    """Translate the Markdown QwenPaw models emit into WhatsApp markup.

    WhatsApp recognises ``*bold*``, ``_italic_``, ``~strike~`` and fenced
    monospace blocks, so double markers are folded into single ones. Fenced
    code is stashed first so its contents are never rewritten. Anything the
    converter does not recognise is delivered verbatim rather than dropped.
    """
    if not text:
        return ""
    converted = text.replace("\r\n", "\n")
    fenced: list[str] = []

    def stash(match: re.Match[str]) -> str:
        fenced.append(_fenced(match))
        return _STASH.format(len(fenced) - 1)

    converted = _FENCE.sub(stash, converted)
    converted = _LINK.sub(r"\1 (\2)", converted)
    # Single-star italics run before bold so `**bold**` keeps its shape.
    converted = _ITALIC_STAR.sub(r"_\1_", converted)
    converted = _BOLD.sub(r"*\1*", converted)
    converted = _ITALIC_UNDER.sub(r"_\1_", converted)
    converted = _STRIKE.sub(r"~\1~", converted)
    converted = _HEADING.sub(r"*\1*", converted)
    converted = _BULLET.sub(r"\1• ", converted)
    for index, block in enumerate(fenced):
        converted = converted.replace(_STASH.format(index), block)
    return converted


def split_text(text: str, limit: int = DEFAULT_CHUNK_LIMIT) -> list[str]:
    """Split text into chunks below ``limit`` on the best boundary found."""
    if limit < 64:
        raise ValueError("limit must be at least 64 characters")
    remaining = text.strip()
    if not remaining:
        return []
    chunks: list[str] = []
    while len(remaining) > limit:
        window = remaining[:limit]
        cut = window.rfind("\n\n")
        if cut < limit // 3:
            cut = window.rfind("\n")
        if cut < limit // 3:
            cut = window.rfind(" ")
        if cut < limit // 3:
            cut = limit
        chunks.append(remaining[:cut].rstrip())
        remaining = remaining[cut:].lstrip()
    if remaining:
        chunks.append(remaining)
    return [chunk for chunk in chunks if chunk]

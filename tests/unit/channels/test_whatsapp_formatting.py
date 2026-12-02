# -*- coding: utf-8 -*-
"""Pure formatting and chunking tests."""

from plugins.channel.whatsapp.qwenpaw_channel_whatsapp.formatting import (
    split_text,
    to_whatsapp_markdown,
)


def test_markdown_markers_become_whatsapp_markers():
    source = (
        "# Title\n\n"
        "Use **bold** and _italic_ and ~~strike~~ here.\n"
        "See [docs](https://example.com/docs).\n"
        "- first\n- second\n"
    )
    assert to_whatsapp_markdown(source) == (
        "*Title*\n\n"
        "Use *bold* and _italic_ and ~strike~ here.\n"
        "See docs (https://example.com/docs).\n"
        "• first\n• second\n"
    )


def test_links_keep_the_target_inside_the_text():
    assert (
        to_whatsapp_markdown("Read [the guide](https://example.com/a?b=1)")
        == "Read the guide (https://example.com/a?b=1)"
    )


def test_fenced_code_is_preserved():
    source = "```python\nprint('**x**')\n```"
    assert to_whatsapp_markdown(source) == "```python\nprint('**x**')\n```"


def test_plain_text_is_unchanged():
    assert to_whatsapp_markdown("plain text") == "plain text"
    assert to_whatsapp_markdown("2 * 3 = 6") == "2 * 3 = 6"


def test_split_text_prefers_paragraph_boundaries():
    text = "\n\n".join(["a" * 40] * 10)
    chunks = split_text(text, limit=100)
    assert all(len(chunk) <= 100 for chunk in chunks)
    assert "\n\n".join(chunks) == text


def test_split_text_handles_a_single_long_paragraph():
    text = " ".join(["word"] * 200)
    chunks = split_text(text, limit=120)
    assert all(len(chunk) <= 120 for chunk in chunks)
    assert " ".join(chunks) == text


def test_split_text_rejects_a_tiny_limit():
    try:
        split_text("x", limit=10)
    except ValueError as exc:
        assert "at least 64" in str(exc)
    else:  # pragma: no cover - the guard must raise
        raise AssertionError("split_text accepted an unsafe limit")

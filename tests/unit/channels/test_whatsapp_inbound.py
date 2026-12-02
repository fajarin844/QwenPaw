# -*- coding: utf-8 -*-
"""Inbound event parsing tests."""

from plugins.channel.whatsapp.qwenpaw_channel_whatsapp.inbound import (
    build_inbound,
    identifies,
    media_kind,
)

BOT = ("6281234567890@c.us",)


def _dm(from_=None, **overrides):
    payload = {
        "id": "false_628111@c.us_ABC",
        "from": "628111@c.us",
        "to": "6281234567890@c.us",
        "fromMe": False,
        "body": "halo",
        "timestamp": 1_700_000_000,
        "notifyName": "Budi",
    }
    if from_ is not None:
        payload["from"] = from_
    payload.update(overrides)
    return payload


def test_dm_is_addressed_to_the_sender():
    message = build_inbound(_dm())
    assert message is not None
    assert message.chat_id == "628111@c.us"
    assert message.sender_id == "628111@c.us"
    assert message.text == "halo"
    assert message.sender_name == "Budi"
    assert message.is_group is False
    assert message.message_id == "false_628111@c.us_ABC"


def test_own_messages_are_ignored():
    assert build_inbound(_dm(fromMe=True)) is None


def test_status_broadcast_and_newsletters_are_ignored():
    assert build_inbound(_dm(from_="status@broadcast")) is None
    assert build_inbound(_dm(from_="1203630@newsletter")) is None


def test_empty_messages_are_ignored():
    assert build_inbound(_dm(body="   ")) is None


def test_group_message_uses_the_participant_as_sender():
    payload = _dm(
        id="false_120@g.us_XYZ",
        from_="1203630@g.us",
        participant="628999@c.us",
        body="@6281234567890 halo bot",
    )
    message = build_inbound(payload, bot_ids=BOT)
    assert message is not None
    assert message.is_group is True
    assert message.sender_id == "628999@c.us"
    assert message.mentioned is True


def test_group_message_without_a_mention_is_marked_unmentioned():
    payload = _dm(
        id="false_120@g.us_XYZ",
        from_="1203630@g.us",
        participant="628999@c.us",
        body="halo semua",
    )
    message = build_inbound(payload, bot_ids=BOT)
    assert message is not None
    assert message.mentioned is False


def test_reply_to_the_bot_counts_as_a_mention():
    payload = _dm(
        from_="1203630@g.us",
        participant="628999@c.us",
        body="lanjut",
        replyTo={"id": "false_x", "participant": "6281234567890@c.us"},
    )
    message = build_inbound(payload, bot_ids=BOT)
    assert message is not None
    assert message.mentioned is True


def test_media_message_carries_kind_and_remote_url():
    payload = _dm(
        body="",
        media={
            "url": "http://waha:3000/api/files/photo.jpg",
            "mimetype": "image/jpeg",
            "filename": "photo.jpg",
        },
    )
    message = build_inbound(payload)
    assert message is not None
    assert message.media_kind == "image"
    assert message.media_url.endswith("photo.jpg")
    assert message.media_mime == "image/jpeg"
    assert message.media_name == "photo.jpg"


def test_missing_message_id_is_derived_deterministically():
    payload = _dm()
    payload.pop("id")
    first = build_inbound(payload)
    second = build_inbound(dict(payload))
    assert first is not None and second is not None
    assert first.message_id == second.message_id
    assert first.message_id.startswith("whatsapp-")


def test_identifier_matching_uses_the_phone_number():
    assert identifies("hey @6281234567890", BOT) is True
    assert identifies("hey @62899", BOT) is False


def test_media_kind_classifies_common_types():
    assert media_kind("image/png") == "image"
    assert media_kind("video/mp4") == "video"
    assert media_kind("audio/ogg; codecs=opus") == "audio"
    assert media_kind("application/pdf") == "file"

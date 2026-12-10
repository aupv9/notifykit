"""The stream parser, fed in every possible way."""

from notifykit import SseFrame, SseParser

# What NotifyKit sends: position, heartbeat, a durable and an ephemeral
# notification, expiry.
STREAM = "\n".join(
    [
        "retry: 1234",
        "id: 100",
        "",
        ":heartbeat",
        "",
        "event: ORDER_COMPLETED",
        'data: {"id":"a","cursor":"101","type":"ORDER_COMPLETED","created_at":"2026-01-01T00:00:00Z","payload":{"text":"héllo ✓ 🎉"}}',
        "id: 101",
        "",
        "event: TYPING",
        'data: {"id":"b","type":"TYPING","created_at":"2026-01-01T00:00:01Z","payload":null}',
        "",
        "event: notifykit.reauthenticate",
        'data: {"reason":"token_expired"}',
        "",
        "",
    ]
)

EXPECTED = [
    SseFrame(retry=1234, id="100"),
    SseFrame(
        event="ORDER_COMPLETED",
        data='{"id":"a","cursor":"101","type":"ORDER_COMPLETED","created_at":"2026-01-01T00:00:00Z","payload":{"text":"héllo ✓ 🎉"}}',
        id="101",
    ),
    SseFrame(event="TYPING", data='{"id":"b","type":"TYPING","created_at":"2026-01-01T00:00:01Z","payload":null}'),
    SseFrame(event="notifykit.reauthenticate", data='{"reason":"token_expired"}'),
]


def parse(*chunks: str) -> list[SseFrame]:
    parser = SseParser()
    frames: list[SseFrame] = []
    for chunk in chunks:
        frames.extend(parser.feed(chunk))
    return frames


def test_whole_stream() -> None:
    assert parse(STREAM) == EXPECTED


def test_split_at_every_position_in_every_line_ending() -> None:
    for ending in ("\n", "\r\n", "\r"):
        text = STREAM.replace("\n", ending)
        for at in range(len(text) + 1):
            assert parse(text[:at], text[at:]) == EXPECTED, (ending, at)
        assert parse(*text) == EXPECTED, (ending, "one character at a time")


def test_multi_line_data_no_space_after_colon_bare_field_names() -> None:
    assert parse("data:one\ndata: two\ndata\n\n") == [SseFrame(data="one\ntwo\n")]
    assert parse("event\ndata: x\n\n") == [SseFrame(event="", data="x")]


def test_ignores_what_the_spec_ignores() -> None:
    assert parse("﻿data: bom\n\n", "foo: bar\nretry: soon\nretry: ²\nid: a\0b\n\n", ": only a comment\n\n") == [
        SseFrame(data="bom")
    ]


def test_an_unfinished_frame_at_the_end_is_not_dispatched() -> None:
    assert parse("data: complete\n\ndata: cut off\n") == [SseFrame(data="complete")]

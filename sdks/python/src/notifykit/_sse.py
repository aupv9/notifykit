"""Incremental Server-Sent Events parser (WHATWG HTML, "event stream
interpretation"), fed text as it arrives in arbitrary chunks.

Unlike a browser's ``EventSource`` it reports every frame, including those
without ``data``: NotifyKit's first frame carries only ``retry`` and ``id``,
the stream's starting position.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Optional

_DIGITS = re.compile(r"[0-9]+")


@dataclass(frozen=True)
class SseFrame:
    event: Optional[str] = None
    """``event:``; ``None`` means "message"."""
    data: Optional[str] = None
    """``data:`` lines joined by "\\n"; ``None`` when the frame had none."""
    id: Optional[str] = None
    """``id:``, when the frame set one."""
    retry: Optional[int] = None
    """``retry:`` in milliseconds, when valid."""


class SseParser:
    def __init__(self) -> None:
        self._pending = ""
        self._at_start = True
        self._after_cr = False
        self._reset()

    def _reset(self) -> None:
        self._event: Optional[str] = None
        self._data: Optional[list[str]] = None
        self._id: Optional[str] = None
        self._retry: Optional[int] = None
        self._fields = 0

    def feed(self, chunk: str) -> list[SseFrame]:
        """Returns the frames that ``chunk`` completes."""
        frames: list[SseFrame] = []
        text = self._pending + chunk
        self._pending = ""
        if not text:
            return frames
        if self._at_start:
            self._at_start = False
            if text[0] == "﻿":
                text = text[1:]
        start = 0
        # A CR ending the previous chunk may be the first half of CRLF.
        if self._after_cr:
            self._after_cr = False
            if text.startswith("\n"):
                start = 1
        i = start
        length = len(text)
        while i < length:
            ch = text[i]
            if ch == "\n" or ch == "\r":
                self._line(text[start:i], frames)
                if ch == "\r":
                    if i + 1 == length:
                        self._after_cr = True
                    elif text[i + 1] == "\n":
                        i += 1
                start = i + 1
            i += 1
        self._pending = text[start:]
        return frames

    def _line(self, line: str, frames: list[SseFrame]) -> None:
        if not line:
            if self._fields:
                data = None if self._data is None else "\n".join(self._data)
                frames.append(SseFrame(self._event, data, self._id, self._retry))
                self._reset()
            return
        if line[0] == ":":
            return  # comment (heartbeats)
        field, colon, value = line.partition(":")
        if colon and value.startswith(" "):
            value = value[1:]
        if field == "data":
            if self._data is None:
                self._data = []
            self._data.append(value)
        elif field == "event":
            self._event = value
        elif field == "id":
            if "\0" in value:
                return
            self._id = value
        elif field == "retry":
            if not _DIGITS.fullmatch(value):
                return
            self._retry = int(value)
        else:
            return
        self._fields += 1

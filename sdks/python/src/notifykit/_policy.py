"""Decisions shared by the sync and async clients: what is retried, how long
to wait, and how a stream reacts to each way a connection ends. No I/O."""

from __future__ import annotations

import email.utils
import json
import random
import time
from dataclasses import dataclass
from typing import Literal, Optional, Union

from ._errors import ApiError, NotifyKitConnectionError, NotifyKitError
from ._sse import SseFrame
from ._types import Notification, OpenInfo, ReconnectInfo, decode_notification

REAUTHENTICATE = "notifykit.reauthenticate"
STREAM_HEADERS = {"accept": "text/event-stream", "cache-control": "no-cache"}

_RETRY_BASE = 0.5
_RETRY_MAX = 8.0
_RETRY_AFTER_MAX = 60.0


def describe(err: BaseException) -> str:
    text = str(err) or type(err).__name__
    cause = err.__cause__ or err.__context__
    if cause is not None and str(cause) and str(cause) not in text:
        text = f"{text}: {cause}"
    return text


def equal_jitter(ceiling: float) -> float:
    """Half fixed, half random."""
    return ceiling / 2 + random.random() * ceiling / 2


def parse_retry_after(value: Optional[str]) -> Optional[float]:
    """Seconds, or an HTTP date; capped at 60 s."""
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            seconds = email.utils.parsedate_to_datetime(value).timestamp() - time.time()
        except (TypeError, ValueError):
            return None
    if seconds != seconds or seconds < 0:  # NaN or in the past
        return None
    return min(seconds, _RETRY_AFTER_MAX)


class RequestPolicy:
    """One call's retries. Safe-to-repeat calls are retried up to
    ``max_retries`` times on no answer, 408, 429 and 5xx; a 401 with a token
    provider is repeated once with a fresh token (not counted)."""

    def __init__(self, *, idempotent: bool, max_retries: int, refreshable: bool) -> None:
        self._idempotent = idempotent
        self._max_retries = max_retries
        self._refreshable = refreshable
        self._attempt = 0
        self._refreshed = False
        self.force_refresh = False

    def after_failure(self, error: NotifyKitError, retry_after: Optional[float]) -> Optional[float]:
        """Seconds to wait before trying again, or ``None`` to give up."""
        if isinstance(error, ApiError) and error.status == 401 and self._refreshable and not self._refreshed:
            self._refreshed = self.force_refresh = True
            return 0.0
        retryable = isinstance(error, NotifyKitConnectionError) or (
            isinstance(error, ApiError) and error.retryable
        )
        if not self._idempotent or not retryable or self._attempt >= self._max_retries:
            return None
        delay = retry_after if retry_after is not None else equal_jitter(min(_RETRY_MAX, _RETRY_BASE * 2**self._attempt))
        self._attempt += 1
        return delay


OutcomeKind = Literal["retry", "reauthenticate", "unauthorized", "cursor_rejected", "fatal", "closed"]


@dataclass(frozen=True)
class Outcome:
    """How one stream connection ended."""

    kind: OutcomeKind
    error: Optional[NotifyKitError] = None
    opened: bool = False
    """For ``retry``: the connection had opened, so the backoff starts over."""


CLOSED = Outcome("closed")


def outcome_for_status(error: ApiError) -> Outcome:
    if error.status == 401:
        return Outcome("unauthorized", error)
    if error.status == 400 and error.code == "invalid_last_event_id":
        return Outcome("cursor_rejected", error)
    if error.retryable:
        return Outcome("retry", error)
    return Outcome("fatal", error)


@dataclass(frozen=True)
class Step:
    """What a stream does after a connection ends: stop with ``fatal``, or
    report ``info`` and reconnect after ``info.delay``."""

    fatal: Optional[NotifyKitError] = None
    info: Optional[ReconnectInfo] = None
    force_refresh: bool = False


class StreamPolicy:
    """A subscription's state across connections: cursor, server retry hint,
    and the backoff counters."""

    def __init__(self, cursor: Optional[str], initial_delay: float, max_delay: float) -> None:
        self.cursor: Optional[str] = cursor or None
        self.retry_hint: Optional[float] = None
        self._initial_delay = initial_delay
        self._max_delay = max_delay
        self._failures = 0  # consecutive attempts that never opened: drives the backoff
        self._attempts = 0  # reconnects since the last open, for ReconnectInfo.attempt
        self._rejected_once = False

    def opened(self) -> None:
        self._failures = 0
        self._attempts = 0

    def backoff(self, failures: int) -> float:
        base = self.retry_hint if self.retry_hint is not None else self._initial_delay
        return equal_jitter(min(self._max_delay, base * 2 ** min(failures, 20)))

    def next_step(self, outcome: Outcome, *, refreshable: bool) -> Step:
        rejected_once, self._rejected_once = self._rejected_once, outcome.kind == "unauthorized"
        delay = 0.0
        force_refresh = False
        error = outcome.error
        if outcome.kind == "fatal":
            assert error is not None
            return Step(fatal=error)
        if outcome.kind == "unauthorized":
            # Once with a fresh token; twice in a row means it won't work.
            assert error is not None
            if rejected_once or not refreshable:
                return Step(fatal=error)
            force_refresh = True
        elif outcome.kind == "reauthenticate":
            force_refresh = True
            error = NotifyKitError("credentials expired; reconnecting with a fresh token")
        elif outcome.kind == "cursor_rejected":
            self.cursor = None
        elif outcome.kind == "retry":
            if outcome.opened:
                self._failures = 0
            delay = self.backoff(self._failures)
            self._failures += 1
        assert error is not None, outcome
        self._attempts += 1
        return Step(info=ReconnectInfo(self._attempts, delay, error), force_refresh=force_refresh)

    def connection(self) -> FrameHandler:
        return FrameHandler(self)


class FrameHandler:
    """Applies one connection's frames to the policy: cursor, retry hint,
    opening, reauthentication."""

    def __init__(self, policy: StreamPolicy) -> None:
        self._policy = policy
        self.resumed_from = policy.cursor
        self.opened = False
        self.reauthenticate = False
        self.failure: Optional[NotifyKitError] = None

    @property
    def done(self) -> bool:
        return self.reauthenticate or self.failure is not None

    def handle(self, frame: SseFrame) -> list[Union[OpenInfo, Notification]]:
        """What to report for ``frame``, in order."""
        if self.done:
            return []
        if frame.retry is not None:
            self._policy.retry_hint = frame.retry / 1000
        notification: Optional[Notification] = None
        if frame.data is not None and frame.event != REAUTHENTICATE:
            try:
                notification = decode_notification(json.loads(frame.data))
            except (ValueError, NotifyKitError) as err:
                self.failure = NotifyKitError(f"undecodable notification: {err}")
                return []
        if frame.id:
            self._policy.cursor = frame.id
        events: list[Union[OpenInfo, Notification]] = []
        if not self.opened:
            self.opened = True
            self._policy.opened()
            events.append(OpenInfo(self._policy.cursor or "", self.resumed_from))
        if frame.event == REAUTHENTICATE and frame.data is not None:
            self.reauthenticate = True
        elif notification is not None:
            events.append(notification)
        return events

    def ended(self) -> Outcome:
        """The outcome once the frames stopped coming."""
        if self.reauthenticate:
            return Outcome("reauthenticate")
        if self.failure is not None:
            return Outcome("retry", self.failure, self.opened)
        return Outcome("retry", NotifyKitConnectionError("the server ended the stream"), self.opened)

    def failed(self, err: BaseException, idle_timeout: Optional[float]) -> Outcome:
        """The outcome of a transport error; ``idle_timeout`` when it was a read timeout."""
        if idle_timeout is not None:
            error = NotifyKitConnectionError(f"no data for {round(idle_timeout * 1000)} ms")
        else:
            error = NotifyKitConnectionError(f"stream failed: {describe(err)}")
        error.__cause__ = err
        return Outcome("retry", error, self.opened)


def unexpected_stream(content_type: str) -> Outcome:
    return Outcome("retry", NotifyKitConnectionError(f"expected an event stream, got {content_type or 'no body'}"))


def is_event_stream(content_type: str) -> bool:
    return "text/event-stream" in content_type

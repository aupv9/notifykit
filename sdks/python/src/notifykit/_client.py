"""The synchronous client."""

from __future__ import annotations

import codecs
import json
import socket
import threading
import time
from types import TracebackType
from typing import Any, Callable, Generator, Iterator, List, Mapping, Optional, Sequence, Union

import httpx

from ._base import (
    JSON_BODY_HEADERS,
    JSON_HEADERS,
    Config,
    device_body,
    device_path,
    inbox_query,
    mark_read_path,
    publish_body,
    read_all_body,
    report_path,
    rotate_body,
    safely,
    webhook_body,
    webhook_path,
)
from ._errors import ApiError, NotifyKitConnectionError, NotifyKitError
from ._policy import (
    CLOSED,
    STREAM_HEADERS,
    Outcome,
    RequestPolicy,
    StreamPolicy,
    describe,
    is_event_stream,
    outcome_for_status,
    parse_retry_after,
    unexpected_stream,
)
from ._sse import SseParser
from ._types import (
    Channels,
    DeliveryMode,
    DeliveryReport,
    Device,
    DevIdentity,
    InboxPage,
    Notification,
    OpenInfo,
    Receipt,
    ReconnectInfo,
    Target,
    WebhookEndpoint,
    decode_devices,
    decode_inbox_page,
    decode_read_through,
    decode_receipt,
    decode_report,
    decode_unread_count,
    decode_webhook,
    decode_webhooks,
)

TokenProvider = Callable[[bool], str]
"""Returns a bearer token; called before every request and every stream
connection, so it should return a cached token while it is valid. Its
argument, ``force_refresh``, is ``True`` after the server rejected or expired
the previous token."""


class NotifyKit:
    """A NotifyKit server client (blocking; safe to share between threads).

    >>> notify = NotifyKit("https://notify.example.com", token=service_token)
    >>> notify.publish(
    ...     tenant_id="acme",
    ...     target=Target.user("alice"),
    ...     event_type="ORDER_COMPLETED",
    ...     delivery_mode="durable",
    ...     payload={"order_id": "SO123"},
    ... )
    """

    def __init__(
        self,
        base_url: str,
        *,
        token: Union[str, TokenProvider, None] = None,
        dev_identity: Optional[DevIdentity] = None,
        headers: Optional[Mapping[str, str]] = None,
        timeout: float = 10.0,
        max_retries: int = 2,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        """
        :param base_url: where the server is, e.g. ``https://notify.example.com`` (without ``/v1``).
        :param token: a service token (publishing) or a user token (inbox,
            streams), or a function returning one. Omit for a dev-mode server.
        :param dev_identity: dev auth mode only: the identity to claim.
        :param headers: sent with every request.
        :param timeout: seconds per attempt.
        :param max_retries: retries of requests that are safe to repeat.
        :param http_client: an ``httpx.Client`` to use; not closed by :meth:`close`.
        """
        self._config = Config(
            base_url,
            token=token,
            dev_identity=dev_identity,
            headers=headers,
            timeout=timeout,
            max_retries=max_retries,
        )
        self._http = http_client if http_client is not None else httpx.Client(timeout=timeout)
        self._owns_http = http_client is None
        self.inbox = Inbox(self)
        """The authenticated user's inbox (needs a user token)."""
        self.devices = Devices(self)
        """The authenticated user's push devices (needs a user token)."""
        self.webhooks = Webhooks(self)
        """A tenant's own webhook endpoints (needs a service token)."""

    def close(self) -> None:
        """Closes the connection pool (unless it was passed in)."""
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> NotifyKit:
        return self

    def __exit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        self.close()

    def publish(
        self,
        *,
        tenant_id: str,
        target: Target,
        event_type: str,
        delivery_mode: DeliveryMode = "ephemeral",
        idempotency_key: Optional[str] = None,
        payload: Any = None,
        channels: Optional[Channels] = None,
        timeout: Optional[float] = None,
    ) -> Receipt:
        """Accepts a notification (``202``).

        Durable notifications are retried on no answer, 408, 429 and 5xx, with
        the same idempotency key (a random one if none is given), so at most
        one is delivered; ephemeral ones are never retried.

        ``channels`` asks for a push to the recipients' devices and/or an email
        (durable notifications only).
        """
        body, idempotent = publish_body(
            tenant_id=tenant_id,
            target=target,
            event_type=event_type,
            delivery_mode=delivery_mode,
            idempotency_key=idempotency_key,
            payload=payload,
            channels=channels,
        )
        answer = self._call("POST", "/v1/notifications", body=body, idempotent=idempotent, timeout=timeout)
        return decode_receipt(answer)

    def delivery_report(
        self, tenant_id: str, notification_id: str, *, timeout: Optional[float] = None
    ) -> Optional[DeliveryReport]:
        """What became of a durable notification's external deliveries
        (service token, same tenant scope as publishing); ``None`` if the
        tenant has no such durable notification."""
        try:
            answer = self._call(
                "GET",
                report_path(notification_id),
                query={"tenant_id": tenant_id},
                idempotent=True,
                timeout=timeout,
            )
        except ApiError as err:
            if err.status == 404:
                return None
            raise
        return decode_report(answer)

    def subscribe(
        self,
        *,
        cursor: Optional[str] = None,
        on_open: Optional[Callable[[OpenInfo], Any]] = None,
        on_reconnecting: Optional[Callable[[ReconnectInfo], Any]] = None,
        on_close: Optional[Callable[[Optional[NotifyKitError]], Any]] = None,
        idle_timeout: float = 45.0,
        initial_delay: float = 1.0,
        max_delay: float = 30.0,
    ) -> Subscription:
        """The authenticated user's notifications, live (Server-Sent Events).

        Iterate the result; it reconnects and resumes after the last cursor
        until closed. Connects on the first iteration.

        :param cursor: resume after this cursor (a previous subscription's
            ``cursor``). Without it, the stream starts now.
        :param on_open: a connection opened; everything after ``position`` follows.
        :param on_reconnecting: the connection ended; the next attempt is in ``delay`` s.
        :param on_close: the subscription stopped: after :meth:`Subscription.close`
            (``None``), or with an error reconnecting can't fix.
        :param idle_timeout: seconds without any data (heartbeats included)
            after which the connection is replaced.
        """
        return Subscription(
            self,
            cursor=cursor,
            on_open=on_open,
            on_reconnecting=on_reconnecting,
            on_close=on_close,
            idle_timeout=idle_timeout,
            initial_delay=initial_delay,
            max_delay=max_delay,
        )

    def _token(self, force_refresh: bool) -> Optional[str]:
        token = self._config.token
        value: Optional[str] = token(force_refresh) if callable(token) else token
        return value

    def _call(
        self,
        method: str,
        path: str,
        *,
        query: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        idempotent: bool,
        timeout: Optional[float] = None,
    ) -> Any:
        """Sends with retries; returns the decoded JSON answer (``None`` when empty)."""
        config = self._config
        policy = RequestPolicy(idempotent=idempotent, max_retries=config.max_retries, refreshable=config.refreshable)
        limit = config.timeout if timeout is None else timeout
        while True:
            headers = config.headers(
                self._token(policy.force_refresh), JSON_HEADERS if body is None else JSON_BODY_HEADERS
            )
            retry_after = None
            error: NotifyKitError
            try:
                response = self._http.request(
                    method, config.url(path), params=query, content=body, headers=headers, timeout=limit
                )
            except httpx.TimeoutException as err:
                error = NotifyKitConnectionError(f"{method} {path} timed out after {limit} s")
                error.__cause__ = err
            except httpx.TransportError as err:
                error = NotifyKitConnectionError(f"{method} {path} failed: {describe(err)}")
                error.__cause__ = err
            else:
                if response.is_success:
                    return _json(response.content)
                error = ApiError.from_response(response.status_code, response.content, response.reason_phrase)
                retry_after = parse_retry_after(response.headers.get("retry-after"))
            delay = policy.after_failure(error, retry_after)
            if delay is None:
                raise error
            if delay > 0:
                time.sleep(delay)


def _json(content: bytes) -> Any:
    if not content:
        return None
    try:
        return json.loads(content)
    except ValueError as err:
        raise NotifyKitError(f"the server's answer isn't JSON: {content[:200]!r}") from err


class Inbox:
    """The authenticated user's inbox: durable notifications, newest first, with read state."""

    def __init__(self, client: NotifyKit) -> None:
        self._client = client

    def list(
        self,
        *,
        before: Optional[str] = None,
        limit: Optional[int] = None,
        unread: bool = False,
        timeout: Optional[float] = None,
    ) -> InboxPage:
        """A page: ``before`` a cursor (a previous page's ``next_before``),
        ``limit`` 1-100 (default 20), ``unread`` only."""
        answer = self._client._call(
            "GET", "/v1/inbox", query=inbox_query(before, limit, unread), idempotent=True, timeout=timeout
        )
        return decode_inbox_page(answer)

    def unread_count(self, *, timeout: Optional[float] = None) -> int:
        answer = self._client._call("GET", "/v1/inbox/unread-count", idempotent=True, timeout=timeout)
        return decode_unread_count(answer)

    def mark_read(self, id: str, *, timeout: Optional[float] = None) -> None:
        """Marks one notification read. :class:`ApiError` 404 if it isn't in this inbox."""
        self._client._call("POST", mark_read_path(id), idempotent=True, timeout=timeout)

    def mark_all_read(self, *, through: Optional[str] = None, timeout: Optional[float] = None) -> str:
        """Marks everything read, or everything up to and including
        ``through``. Returns the cursor it marked through."""
        answer = self._client._call(
            "POST", "/v1/inbox/read-all", body=read_all_body(through), idempotent=True, timeout=timeout
        )
        return decode_read_through(answer)


class Devices:
    """The authenticated user's push devices. ``platform`` is ``fcm`` or ``apns``."""

    def __init__(self, client: NotifyKit) -> None:
        self._client = client

    def register(self, platform: str, token: str, *, timeout: Optional[float] = None) -> None:
        """Registers a device for this user (moving it from whoever had it).
        Registering again is harmless."""
        self._client._call(
            "PUT", "/v1/devices", body=device_body(platform, token), idempotent=True, timeout=timeout
        )

    def unregister(self, platform: str, token: str, *, timeout: Optional[float] = None) -> bool:
        """``False`` if this user has no such device."""
        try:
            self._client._call("DELETE", device_path(platform, token), idempotent=True, timeout=timeout)
        except ApiError as err:
            if err.status == 404:
                return False
            raise
        return True

    def list(self, *, timeout: Optional[float] = None) -> List[Device]:
        """Oldest registration first."""
        return decode_devices(self._client._call("GET", "/v1/devices", idempotent=True, timeout=timeout))


class Webhooks:
    """A tenant's own webhook endpoints: service token, same tenant scope as
    publishing. The server needs ``channels.tenant_webhooks.enabled``.

    Durable notifications of the tenant whose type matches an endpoint's
    ``event_types`` are POSTed to it, signed (Standard Webhooks) with its
    ``secret``, which only :meth:`create` and :meth:`rotate_secret` return.
    """

    def __init__(self, client: NotifyKit) -> None:
        self._client = client

    def create(
        self,
        tenant_id: str,
        *,
        url: str,
        description: Optional[str] = None,
        event_types: Optional[Sequence[str]] = None,
        enabled: Optional[bool] = None,
        timeout: Optional[float] = None,
    ) -> WebhookEndpoint:
        """Registers an endpoint; the result carries its ``secret``. Not
        retried: a repeat would create a second endpoint. :class:`ApiError`
        422 ``invalid_endpoint`` for a URL or filter the server refuses, 409
        ``limit_reached``."""
        body = webhook_body(url=url, description=description, event_types=event_types, enabled=enabled)
        answer = self._client._call(
            "POST", webhook_path(), query={"tenant_id": tenant_id}, body=body, idempotent=False, timeout=timeout
        )
        return decode_webhook(answer)

    def list(self, tenant_id: str, *, timeout: Optional[float] = None) -> List[WebhookEndpoint]:
        """Oldest first, without secrets."""
        answer = self._client._call(
            "GET", webhook_path(), query={"tenant_id": tenant_id}, idempotent=True, timeout=timeout
        )
        return decode_webhooks(answer)

    def get(self, tenant_id: str, id: str, *, timeout: Optional[float] = None) -> Optional[WebhookEndpoint]:
        """``None`` if the tenant has no such endpoint."""
        try:
            answer = self._client._call(
                "GET", webhook_path(id), query={"tenant_id": tenant_id}, idempotent=True, timeout=timeout
            )
        except ApiError as err:
            if err.status == 404:
                return None
            raise
        return decode_webhook(answer)

    def update(
        self,
        tenant_id: str,
        id: str,
        *,
        url: Optional[str] = None,
        description: Optional[str] = None,
        event_types: Optional[Sequence[str]] = None,
        enabled: Optional[bool] = None,
        timeout: Optional[float] = None,
    ) -> Optional[WebhookEndpoint]:
        """Changes the fields given (checked like a new endpoint); ``None`` if
        there is no such endpoint."""
        body = webhook_body(url=url, description=description, event_types=event_types, enabled=enabled)
        try:
            answer = self._client._call(
                "PATCH", webhook_path(id), query={"tenant_id": tenant_id}, body=body, idempotent=True, timeout=timeout
            )
        except ApiError as err:
            if err.status == 404:
                return None
            raise
        return decode_webhook(answer)

    def delete(self, tenant_id: str, id: str, *, timeout: Optional[float] = None) -> bool:
        """``False`` if there was no such endpoint."""
        try:
            self._client._call(
                "DELETE", webhook_path(id), query={"tenant_id": tenant_id}, idempotent=True, timeout=timeout
            )
        except ApiError as err:
            if err.status == 404:
                return False
            raise
        return True

    def rotate_secret(
        self,
        tenant_id: str,
        id: str,
        *,
        grace_secs: Optional[int] = None,
        timeout: Optional[float] = None,
    ) -> Optional[WebhookEndpoint]:
        """A new secret, returned in the result; the old one keeps signing
        for ``grace_secs`` (server default: a day). Not retried: a repeat
        would replace the secret again. ``None`` if there is no such endpoint."""
        try:
            answer = self._client._call(
                "POST",
                webhook_path(id, "rotate-secret"),
                query={"tenant_id": tenant_id},
                body=rotate_body(grace_secs),
                idempotent=False,
                timeout=timeout,
            )
        except ApiError as err:
            if err.status == 404:
                return None
            raise
        return decode_webhook(answer)


class Subscription:
    """A live stream of the authenticated user's notifications over
    Server-Sent Events: an iterator (and context manager) of
    :class:`Notification`.

    Reconnects on its own (honouring the server's ``retry``, then backing off
    exponentially) and resumes after the last cursor, so durable
    notifications are neither lost nor repeated; ephemeral ones sent while
    disconnected are lost. When the token expires, it fetches a fresh one and
    reconnects at once. An error reconnecting can't fix is reported to
    ``on_close`` and raised by the iteration.

    Callbacks run in the iterating thread, in order. :meth:`close` may be
    called from any thread.
    """

    def __init__(
        self,
        client: NotifyKit,
        *,
        cursor: Optional[str],
        on_open: Optional[Callable[[OpenInfo], Any]],
        on_reconnecting: Optional[Callable[[ReconnectInfo], Any]],
        on_close: Optional[Callable[[Optional[NotifyKitError]], Any]],
        idle_timeout: float,
        initial_delay: float,
        max_delay: float,
    ) -> None:
        self._client = client
        self._policy = StreamPolicy(cursor, initial_delay, max_delay)
        self._idle_timeout = idle_timeout
        self._on_open = on_open
        self._on_reconnecting = on_reconnecting
        self._on_close = on_close
        self._lock = threading.Lock()
        self._closed = False
        self._iterating = False
        self._wake = threading.Event()
        self._response: Optional[httpx.Response] = None
        self._events = self._run()

    @property
    def cursor(self) -> Optional[str]:
        """The last position received: the cursor of the last durable
        notification delivered, or the stream's starting position. Save it
        to resume later with ``subscribe(cursor=...)``."""
        return self._policy.cursor

    @property
    def closed(self) -> bool:
        return self._closed

    def __iter__(self) -> Iterator[Notification]:
        return self

    def __next__(self) -> Notification:
        with self._lock:
            if self._closed:
                raise StopIteration
            self._iterating = True
        try:
            notification = next(self._events)
        finally:
            with self._lock:
                self._iterating = False
                closed = self._closed
        if closed:
            # Closed from another thread while this one waited: deliver nothing more.
            self._events.close()
            raise StopIteration
        return notification

    def __enter__(self) -> Subscription:
        return self

    def __exit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        self.close()

    def close(self) -> None:
        """Stops for good; ``on_close`` is called without an error. Safe from
        any thread, and more than once."""
        self._finish(None)

    def _finish(self, error: Optional[NotifyKitError]) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            iterating = self._iterating
        self._wake.set()
        if iterating:
            self._interrupt()
        else:
            self._events.close()  # not running: runs its cleanup now
        safely(self._on_close, error)

    def _interrupt(self) -> None:
        """Wakes a read blocked in another thread by shutting the socket down."""
        with self._lock:
            response = self._response
        if response is None:
            return
        if response.http_version == "HTTP/2":
            # The connection is shared with other requests: don't cut it.
            # The read wakes at the next heartbeat (or the idle timeout).
            return
        stream = response.extensions.get("network_stream")
        try:
            sock = stream.get_extra_info("socket") if stream is not None else None
            if isinstance(sock, socket.socket):
                sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def _run(self) -> Generator[Notification, None, None]:
        force_refresh = False
        while not self._closed:
            outcome = yield from self._connect(force_refresh)
            if self._closed or outcome.kind == "closed":
                return
            step = self._policy.next_step(outcome, refreshable=self._client._config.refreshable)
            if step.fatal is not None:
                self._finish(step.fatal)
                raise step.fatal
            assert step.info is not None
            force_refresh = step.force_refresh
            safely(self._on_reconnecting, step.info)
            if step.info.delay > 0:
                self._wake.wait(step.info.delay)

    def _connect(self, force_refresh: bool) -> Generator[Notification, None, Outcome]:
        """One connection, from opening to its end."""
        client = self._client
        try:
            headers = client._config.headers(client._token(force_refresh), STREAM_HEADERS)
        except Exception as err:
            error = NotifyKitError(f"token provider failed: {describe(err)}")
            error.__cause__ = err
            return Outcome("retry", error)
        handler = self._policy.connection()
        if handler.resumed_from is not None:
            headers["last-event-id"] = handler.resumed_from
        if self._closed:
            return CLOSED
        request = client._http.build_request(
            "GET",
            client._config.url("/v1/stream"),
            headers=headers,
            timeout=httpx.Timeout(client._config.timeout, read=self._idle_timeout),
        )
        try:
            response = client._http.send(request, stream=True)
        except httpx.ReadTimeout as err:
            return CLOSED if self._closed else handler.failed(err, self._idle_timeout)
        except httpx.TransportError as err:
            return CLOSED if self._closed else handler.failed(err, None)
        with self._lock:
            self._response = response
        try:
            if self._closed:
                return CLOSED
            if not response.is_success:
                response.read()
                return outcome_for_status(
                    ApiError.from_response(response.status_code, response.content, response.reason_phrase)
                )
            content_type = response.headers.get("content-type", "")
            if not is_event_stream(content_type):
                return unexpected_stream(content_type)
            decoder = codecs.getincrementaldecoder("utf-8")("replace")
            parser = SseParser()
            for chunk in response.iter_bytes():
                if self._closed:
                    return CLOSED
                for frame in parser.feed(decoder.decode(chunk)):
                    for event in handler.handle(frame):
                        if isinstance(event, OpenInfo):
                            safely(self._on_open, event)
                        else:
                            yield event
                        if self._closed:
                            return CLOSED
                    if handler.done:
                        return handler.ended()
            return CLOSED if self._closed else handler.ended()
        except httpx.ReadTimeout as err:
            return CLOSED if self._closed else handler.failed(err, self._idle_timeout)
        except (httpx.HTTPError, httpx.StreamError, OSError) as err:
            return CLOSED if self._closed else handler.failed(err, None)
        finally:
            with self._lock:
                self._response = None
            response.close()

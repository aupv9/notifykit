"""The asyncio client."""

from __future__ import annotations

import asyncio
import codecs
import inspect
import threading
from types import TracebackType
from typing import (
    Any,
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    List,
    Mapping,
    Optional,
    Sequence,
    TypeVar,
    Union,
)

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
from ._client import _json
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
    DevIdentity,
    Device,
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

AsyncTokenProvider = Callable[[bool], Union[str, Awaitable[str]]]
"""Like :data:`notifykit.TokenProvider`, and may be a coroutine function."""

T = TypeVar("T")


class AsyncNotifyKit:
    """A NotifyKit server client for asyncio. Same options as
    :class:`notifykit.NotifyKit`; the token function may be async."""

    def __init__(
        self,
        base_url: str,
        *,
        token: Union[str, AsyncTokenProvider, None] = None,
        dev_identity: Optional[DevIdentity] = None,
        headers: Optional[Mapping[str, str]] = None,
        timeout: float = 10.0,
        max_retries: int = 2,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self._config = Config(
            base_url,
            token=token,
            dev_identity=dev_identity,
            headers=headers,
            timeout=timeout,
            max_retries=max_retries,
        )
        self._http = http_client if http_client is not None else httpx.AsyncClient(timeout=timeout)
        self._owns_http = http_client is None
        self.inbox = AsyncInbox(self)
        """The authenticated user's inbox (needs a user token)."""
        self.devices = AsyncDevices(self)
        """The authenticated user's push devices (needs a user token)."""
        self.webhooks = AsyncWebhooks(self)
        """A tenant's own webhook endpoints (needs a service token)."""

    async def aclose(self) -> None:
        """Closes the connection pool (unless it was passed in)."""
        if self._owns_http:
            await self._http.aclose()

    async def __aenter__(self) -> AsyncNotifyKit:
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        await self.aclose()

    async def publish(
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
        """See :meth:`notifykit.NotifyKit.publish`."""
        body, idempotent = publish_body(
            tenant_id=tenant_id,
            target=target,
            event_type=event_type,
            delivery_mode=delivery_mode,
            idempotency_key=idempotency_key,
            payload=payload,
            channels=channels,
        )
        answer = await self._call("POST", "/v1/notifications", body=body, idempotent=idempotent, timeout=timeout)
        return decode_receipt(answer)

    async def delivery_report(
        self, tenant_id: str, notification_id: str, *, timeout: Optional[float] = None
    ) -> Optional[DeliveryReport]:
        """What became of a durable notification's external deliveries
        (service token, same tenant scope as publishing); ``None`` if the
        tenant has no such durable notification."""
        try:
            answer = await self._call(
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
    ) -> AsyncSubscription:
        """See :meth:`notifykit.NotifyKit.subscribe`; iterate with ``async for``."""
        return AsyncSubscription(
            self,
            cursor=cursor,
            on_open=on_open,
            on_reconnecting=on_reconnecting,
            on_close=on_close,
            idle_timeout=idle_timeout,
            initial_delay=initial_delay,
            max_delay=max_delay,
        )

    async def _token(self, force_refresh: bool) -> Optional[str]:
        token = self._config.token
        if not callable(token):
            static: Optional[str] = token
            return static
        value = token(force_refresh)
        if inspect.isawaitable(value):
            value = await value
        result: Optional[str] = value
        return result

    async def _call(
        self,
        method: str,
        path: str,
        *,
        query: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        idempotent: bool,
        timeout: Optional[float] = None,
    ) -> Any:
        config = self._config
        policy = RequestPolicy(idempotent=idempotent, max_retries=config.max_retries, refreshable=config.refreshable)
        limit = config.timeout if timeout is None else timeout
        while True:
            headers = config.headers(
                await self._token(policy.force_refresh), JSON_HEADERS if body is None else JSON_BODY_HEADERS
            )
            retry_after = None
            error: NotifyKitError
            try:
                response = await self._http.request(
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
                await asyncio.sleep(delay)


class AsyncInbox:
    """See :class:`notifykit.Inbox`."""

    def __init__(self, client: AsyncNotifyKit) -> None:
        self._client = client

    async def list(
        self,
        *,
        before: Optional[str] = None,
        limit: Optional[int] = None,
        unread: bool = False,
        timeout: Optional[float] = None,
    ) -> InboxPage:
        answer = await self._client._call(
            "GET", "/v1/inbox", query=inbox_query(before, limit, unread), idempotent=True, timeout=timeout
        )
        return decode_inbox_page(answer)

    async def unread_count(self, *, timeout: Optional[float] = None) -> int:
        answer = await self._client._call("GET", "/v1/inbox/unread-count", idempotent=True, timeout=timeout)
        return decode_unread_count(answer)

    async def mark_read(self, id: str, *, timeout: Optional[float] = None) -> None:
        await self._client._call("POST", mark_read_path(id), idempotent=True, timeout=timeout)

    async def mark_all_read(self, *, through: Optional[str] = None, timeout: Optional[float] = None) -> str:
        answer = await self._client._call(
            "POST", "/v1/inbox/read-all", body=read_all_body(through), idempotent=True, timeout=timeout
        )
        return decode_read_through(answer)


class AsyncDevices:
    """See :class:`notifykit.Devices`."""

    def __init__(self, client: AsyncNotifyKit) -> None:
        self._client = client

    async def register(self, platform: str, token: str, *, timeout: Optional[float] = None) -> None:
        await self._client._call(
            "PUT", "/v1/devices", body=device_body(platform, token), idempotent=True, timeout=timeout
        )

    async def unregister(self, platform: str, token: str, *, timeout: Optional[float] = None) -> bool:
        try:
            await self._client._call("DELETE", device_path(platform, token), idempotent=True, timeout=timeout)
        except ApiError as err:
            if err.status == 404:
                return False
            raise
        return True

    async def list(self, *, timeout: Optional[float] = None) -> List[Device]:
        return decode_devices(await self._client._call("GET", "/v1/devices", idempotent=True, timeout=timeout))


class AsyncWebhooks:
    """See :class:`notifykit.Webhooks`."""

    def __init__(self, client: AsyncNotifyKit) -> None:
        self._client = client

    async def create(
        self,
        tenant_id: str,
        *,
        url: str,
        description: Optional[str] = None,
        event_types: Optional[Sequence[str]] = None,
        enabled: Optional[bool] = None,
        timeout: Optional[float] = None,
    ) -> WebhookEndpoint:
        body = webhook_body(url=url, description=description, event_types=event_types, enabled=enabled)
        answer = await self._client._call(
            "POST", webhook_path(), query={"tenant_id": tenant_id}, body=body, idempotent=False, timeout=timeout
        )
        return decode_webhook(answer)

    async def list(self, tenant_id: str, *, timeout: Optional[float] = None) -> List[WebhookEndpoint]:
        answer = await self._client._call(
            "GET", webhook_path(), query={"tenant_id": tenant_id}, idempotent=True, timeout=timeout
        )
        return decode_webhooks(answer)

    async def get(self, tenant_id: str, id: str, *, timeout: Optional[float] = None) -> Optional[WebhookEndpoint]:
        try:
            answer = await self._client._call(
                "GET", webhook_path(id), query={"tenant_id": tenant_id}, idempotent=True, timeout=timeout
            )
        except ApiError as err:
            if err.status == 404:
                return None
            raise
        return decode_webhook(answer)

    async def update(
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
        body = webhook_body(url=url, description=description, event_types=event_types, enabled=enabled)
        try:
            answer = await self._client._call(
                "PATCH", webhook_path(id), query={"tenant_id": tenant_id}, body=body, idempotent=True, timeout=timeout
            )
        except ApiError as err:
            if err.status == 404:
                return None
            raise
        return decode_webhook(answer)

    async def delete(self, tenant_id: str, id: str, *, timeout: Optional[float] = None) -> bool:
        try:
            await self._client._call(
                "DELETE", webhook_path(id), query={"tenant_id": tenant_id}, idempotent=True, timeout=timeout
            )
        except ApiError as err:
            if err.status == 404:
                return False
            raise
        return True

    async def rotate_secret(
        self,
        tenant_id: str,
        id: str,
        *,
        grace_secs: Optional[int] = None,
        timeout: Optional[float] = None,
    ) -> Optional[WebhookEndpoint]:
        try:
            answer = await self._client._call(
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


class _Closed(Exception):
    """The subscription was closed while waiting."""


async def _next_chunk(chunks: AsyncIterator[bytes]) -> Optional[bytes]:
    try:
        return await chunks.__anext__()
    except StopAsyncIteration:
        return None


class AsyncSubscription:
    """The asyncio version of :class:`notifykit.Subscription`: an async
    iterator (and async context manager) of :class:`Notification`.

    Callbacks run in the iterating task, in order. :meth:`close` may be called
    from any task or thread; :meth:`aclose` also waits for the connection to
    be released.
    """

    def __init__(
        self,
        client: AsyncNotifyKit,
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
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._close_event: Optional[asyncio.Event] = None
        self._closer: Optional[asyncio.Future[Any]] = None
        self._cleanup: Optional[asyncio.Task[None]] = None
        self._events = self._run()

    @property
    def cursor(self) -> Optional[str]:
        """See :attr:`notifykit.Subscription.cursor`."""
        return self._policy.cursor

    @property
    def closed(self) -> bool:
        return self._closed

    def __aiter__(self) -> AsyncIterator[Notification]:
        return self

    async def __anext__(self) -> Notification:
        if self._closed:
            raise StopAsyncIteration
        if self._loop is None:
            self._loop = asyncio.get_running_loop()
            self._close_event = asyncio.Event()
        self._iterating = True
        try:
            notification = await self._events.__anext__()
        finally:
            self._iterating = False
        if self._closed:
            # Closed while this task waited: deliver nothing more.
            await self._events.aclose()
            raise StopAsyncIteration
        return notification

    async def __aenter__(self) -> AsyncSubscription:
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        await self.aclose()

    def close(self) -> None:
        """Stops for good; ``on_close`` is called without an error. Safe from
        any task or thread, and more than once."""
        self._finish(None, cleanup=True)

    async def aclose(self) -> None:
        """:meth:`close`, then waits until the connection is released."""
        self._finish(None, cleanup=False)
        if self._cleanup is not None:
            await self._cleanup
        elif not self._iterating:
            await self._events.aclose()

    def _finish(self, error: Optional[NotifyKitError], *, cleanup: bool) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        loop = self._loop
        if loop is not None:
            try:
                running: Optional[asyncio.AbstractEventLoop] = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            if running is loop:
                self._closing(cleanup)
            else:
                try:
                    loop.call_soon_threadsafe(self._closing, cleanup)
                except RuntimeError:
                    pass  # the loop is closed
        safely(self._on_close, error)

    def _closing(self, cleanup: bool) -> None:
        """On the loop: wakes whatever the iteration waits for, or, between
        notifications, releases the connection."""
        assert self._loop is not None and self._close_event is not None
        self._close_event.set()
        if cleanup and not self._iterating and self._cleanup is None:
            self._cleanup = self._loop.create_task(self._events.aclose())

    async def _race(self, awaitable: Awaitable[T]) -> T:
        """``awaitable``'s result, unless the subscription closes first."""
        if self._closed or self._closer is None:
            raise _Closed
        task = asyncio.ensure_future(awaitable)
        try:
            await asyncio.wait({task, self._closer}, return_when=asyncio.FIRST_COMPLETED)
        except BaseException:
            task.cancel()
            raise
        if task.done():
            return task.result()
        task.cancel()
        await asyncio.wait({task})
        if not task.cancelled():
            task.exception()  # retrieved, so it isn't logged
        raise _Closed

    async def _run(self) -> AsyncGenerator[Notification, None]:
        assert self._close_event is not None
        self._closer = asyncio.ensure_future(self._close_event.wait())
        try:
            force_refresh = False
            while not self._closed:
                outcome: Optional[Outcome] = None
                connection = self._connect(force_refresh)
                try:
                    async for item in connection:
                        if isinstance(item, Outcome):
                            outcome = item
                        else:
                            yield item
                finally:
                    await connection.aclose()
                if self._closed or outcome is None or outcome.kind == "closed":
                    return
                step = self._policy.next_step(outcome, refreshable=self._client._config.refreshable)
                if step.fatal is not None:
                    self._finish(step.fatal, cleanup=False)
                    raise step.fatal
                assert step.info is not None
                force_refresh = step.force_refresh
                safely(self._on_reconnecting, step.info)
                if step.info.delay > 0:
                    try:
                        await self._race(asyncio.sleep(step.info.delay))
                    except _Closed:
                        return
        finally:
            self._closer.cancel()

    async def _connect(self, force_refresh: bool) -> AsyncGenerator[Union[Notification, Outcome], None]:
        """One connection, from opening to its end: yields its notifications,
        then how it ended (an :class:`Outcome`)."""
        client = self._client
        try:
            token = await self._race(client._token(force_refresh))
            headers = client._config.headers(token, STREAM_HEADERS)
        except _Closed:
            yield CLOSED
            return
        except Exception as err:
            error = NotifyKitError(f"token provider failed: {describe(err)}")
            error.__cause__ = err
            yield Outcome("retry", error)
            return
        handler = self._policy.connection()
        if handler.resumed_from is not None:
            headers["last-event-id"] = handler.resumed_from
        request = client._http.build_request(
            "GET",
            client._config.url("/v1/stream"),
            headers=headers,
            timeout=httpx.Timeout(client._config.timeout, read=self._idle_timeout),
        )
        try:
            response = await self._race(client._http.send(request, stream=True))
        except _Closed:
            yield CLOSED
            return
        except httpx.ReadTimeout as err:
            yield handler.failed(err, self._idle_timeout)
            return
        except httpx.TransportError as err:
            yield handler.failed(err, None)
            return
        try:
            refused = await self._check(response)
            if refused is not None:
                yield refused
                return
            decoder = codecs.getincrementaldecoder("utf-8")("replace")
            parser = SseParser()
            chunks = response.aiter_bytes()
            while True:
                chunk = await self._race(_next_chunk(chunks))
                if chunk is None:
                    yield handler.ended()
                    return
                for frame in parser.feed(decoder.decode(chunk)):
                    for event in handler.handle(frame):
                        if isinstance(event, OpenInfo):
                            safely(self._on_open, event)
                        else:
                            yield event
                        if self._closed:
                            yield CLOSED
                            return
                    if handler.done:
                        yield handler.ended()
                        return
        except _Closed:
            yield CLOSED
        except httpx.ReadTimeout as err:
            yield CLOSED if self._closed else handler.failed(err, self._idle_timeout)
        except (httpx.HTTPError, httpx.StreamError, OSError) as err:
            yield CLOSED if self._closed else handler.failed(err, None)
        finally:
            await response.aclose()

    async def _check(self, response: httpx.Response) -> Optional[Outcome]:
        """``None`` for an event stream, otherwise how the attempt ended."""
        if self._closed:
            return CLOSED
        if not response.is_success:
            await self._race(response.aread())
            return outcome_for_status(
                ApiError.from_response(response.status_code, response.content, response.reason_phrase)
            )
        content_type = response.headers.get("content-type", "")
        if not is_event_stream(content_type):
            return unexpected_stream(content_type)
        return None

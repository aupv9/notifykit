"""Request semantics against a scripted HTTP server: what is retried, with
which idempotency key, and how errors surface. Every test runs against both
the sync and the async client."""

from __future__ import annotations

import asyncio
import json
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Iterator, Optional

import pytest

from notifykit import (
    ApiError,
    AsyncNotifyKit,
    Channels,
    DeliveryReport,
    DeliveryStatus,
    Device,
    DevIdentity,
    EmailMessage,
    InboxItem,
    InboxPage,
    NotifyKit,
    NotifyKitConnectionError,
    PushMessage,
    Receipt,
    Target,
    WebhookEndpoint,
)

Handler = BaseHTTPRequestHandler
Reply = Callable[[Handler], None]


@dataclass
class Seen:
    method: str
    path: str
    headers: dict[str, str]
    body: Any


class Scripted:
    """Answers requests with ``replies`` in turn (the last one repeats) and records them."""

    def __init__(self, *replies: Reply) -> None:
        self.seen: list[Seen] = []
        self.release = threading.Event()
        replies_ = replies
        outer = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _any(self) -> None:
                length = int(self.headers.get("content-length") or 0)
                raw = self.rfile.read(length) if length else b""
                outer.seen.append(
                    Seen(
                        self.command,
                        self.path,
                        {name.lower(): value for name, value in self.headers.items()},
                        json.loads(raw) if raw else None,
                    )
                )
                replies_[min(len(outer.seen), len(replies_)) - 1](self)

            do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _any

            def log_message(self, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.server.daemon_threads = True
        self.server.block_on_close = False
        threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def stop(self) -> None:
        self.release.set()
        self.server.shutdown()
        self.server.server_close()


def json_reply(status: int, body: Any, headers: Optional[dict[str, str]] = None) -> Reply:
    def reply(handler: Handler) -> None:
        raw = json.dumps(body).encode()
        handler.send_response(status)
        handler.send_header("content-type", "application/json")
        handler.send_header("content-length", str(len(raw)))
        for name, value in (headers or {}).items():
            handler.send_header(name, value)
        handler.end_headers()
        handler.wfile.write(raw)

    return reply


def no_content(handler: Handler) -> None:
    handler.send_response(204)
    handler.send_header("content-length", "0")
    handler.end_headers()


def html_502(handler: Handler) -> None:
    raw = b"<html>Bad Gateway</html>"
    handler.send_response(502)
    handler.send_header("content-type", "text/html")
    handler.send_header("content-length", str(len(raw)))
    handler.end_headers()
    handler.wfile.write(raw)


ACCEPTED = json_reply(202, {"id": "n1", "cursor": "7", "duplicate": False})
UNAVAILABLE = json_reply(503, {"error": "unavailable", "message": "temporarily unable to accept notifications"})
UUID4 = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")

DURABLE: dict[str, Any] = {
    "tenant_id": "acme",
    "target": Target.user("alice"),
    "event_type": "ORDER_COMPLETED",
    "delivery_mode": "durable",
    "payload": {"order_id": "SO123"},
}


class Driver:
    """The same calls on the sync or the async client."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        self.loop = asyncio.new_event_loop() if kind == "async" else None
        self.clients: list[Any] = []

    def client(self, base_url: str, **options: Any) -> Any:
        cls = NotifyKit if self.kind == "sync" else AsyncNotifyKit
        client = cls(base_url, **options)
        self.clients.append(client)
        return client

    def run(self, call: Callable[[], Any]) -> Any:
        """``call()``, awaited if async; exceptions are returned, not raised."""
        try:
            result = call()
            if self.loop is not None:
                result = self.loop.run_until_complete(result)
            return result
        except Exception as err:
            return err

    def close(self) -> None:
        for client in self.clients:
            self.run(client.close if self.kind == "sync" else client.aclose)
        if self.loop is not None:
            self.loop.close()


@pytest.fixture(params=["sync", "async"])
def driver(request: pytest.FixtureRequest) -> Iterator[Driver]:
    driver = Driver(request.param)
    yield driver
    driver.close()


@pytest.fixture
def scripted() -> Iterator[Callable[..., Scripted]]:
    servers: list[Scripted] = []

    def start(*replies: Reply) -> Scripted:
        server = Scripted(*replies)
        servers.append(server)
        return server

    yield start
    for server in servers:
        server.stop()


# ------------------------------------------------------------------ publish


def test_durable_is_retried_on_503_with_one_generated_key(driver: Driver, scripted: Any) -> None:
    server = scripted(UNAVAILABLE, UNAVAILABLE, ACCEPTED)
    client = driver.client(server.url, max_retries=2)
    receipt = driver.run(lambda: client.publish(**DURABLE))

    assert receipt == Receipt(id="n1", cursor="7", duplicate=False)
    assert len(server.seen) == 3
    keys = {request.body["idempotency_key"] for request in server.seen}
    assert len(keys) == 1, "the same key on every attempt"
    key = keys.pop()
    assert UUID4.fullmatch(key)
    assert server.seen[0].body == {
        "tenant_id": "acme",
        "target": {"type": "user", "id": "alice"},
        "event_type": "ORDER_COMPLETED",
        "delivery_mode": "durable",
        "idempotency_key": key,
        "payload": {"order_id": "SO123"},
    }
    assert server.seen[0].headers["content-type"] == "application/json"


def test_the_callers_key_is_kept_and_retries_stop_after_max_retries(driver: Driver, scripted: Any) -> None:
    server = scripted(UNAVAILABLE)
    client = driver.client(server.url, max_retries=1)
    error = driver.run(lambda: client.publish(**DURABLE, idempotency_key="order-SO123"))

    assert isinstance(error, ApiError)
    assert (error.status, error.code, error.retryable) == (503, "unavailable", True)
    assert len(server.seen) == 2
    assert all(request.body["idempotency_key"] == "order-SO123" for request in server.seen)


def test_ephemeral_is_never_retried_and_gets_no_key(driver: Driver, scripted: Any) -> None:
    server = scripted(UNAVAILABLE, ACCEPTED)
    client = driver.client(server.url)
    error = driver.run(
        lambda: client.publish(tenant_id="acme", target=Target.broadcast(), event_type="TYPING")
    )

    assert isinstance(error, ApiError) and error.status == 503
    assert len(server.seen) == 1
    assert server.seen[0].body == {
        "tenant_id": "acme",
        "target": {"type": "broadcast"},
        "event_type": "TYPING",
        "delivery_mode": "ephemeral",
        "payload": None,
    }


def test_a_refused_notification_is_not_retried(driver: Driver, scripted: Any) -> None:
    server = scripted(json_reply(422, {"error": "invalid_notification", "message": "event_type is empty"}))
    client = driver.client(server.url)
    error = driver.run(lambda: client.publish(**DURABLE))

    assert isinstance(error, ApiError)
    assert (error.status, error.code, error.message, error.retryable) == (
        422,
        "invalid_notification",
        "event_type is empty",
        False,
    )
    assert len(server.seen) == 1


def test_retry_after_is_honoured(driver: Driver, scripted: Any) -> None:
    server = scripted(json_reply(429, {"error": "busy", "message": "slow down"}, {"retry-after": "0.3"}), ACCEPTED)
    client = driver.client(server.url)
    started = time.monotonic()
    driver.run(lambda: client.publish(**DURABLE))
    assert time.monotonic() - started >= 0.28
    assert len(server.seen) == 2


def test_a_proxys_html_error_page_is_still_an_api_error(driver: Driver, scripted: Any) -> None:
    server = scripted(html_502)
    client = driver.client(server.url, max_retries=0)
    error = driver.run(lambda: client.publish(**DURABLE))
    assert isinstance(error, ApiError)
    assert (error.status, error.code) == (502, "http_502")
    assert "Bad Gateway" in error.message


def test_no_answer_is_a_connection_error_after_retries_for_durable(driver: Driver, scripted: Any) -> None:
    server = scripted(lambda handler: server.release.wait(5))  # never answers in time
    client = driver.client(server.url, timeout=0.1, max_retries=1)
    error = driver.run(lambda: client.publish(**DURABLE))
    assert isinstance(error, NotifyKitConnectionError), repr(error)
    assert "timed out after 0.1 s" in str(error)
    assert len(server.seen) == 2

    refused = driver.client("http://127.0.0.1:1", max_retries=0)
    assert isinstance(driver.run(lambda: refused.publish(**DURABLE)), NotifyKitConnectionError)


def test_cancellation_wins_and_is_not_retried(scripted: Any) -> None:
    server = scripted(lambda handler: server.release.wait(5))

    async def scenario() -> None:
        async with AsyncNotifyKit(server.url) as client:
            task = asyncio.ensure_future(client.publish(**DURABLE))
            await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(scenario())
    assert len(server.seen) == 1


# ------------------------------------------------------------------ credentials


def test_a_rejected_token_is_replaced_once_by_asking_again(driver: Driver, scripted: Any) -> None:
    server = scripted(json_reply(401, {"error": "unauthorized", "message": "expired"}), json_reply(200, {"unread": 3}))
    calls: list[bool] = []

    def token(force_refresh: bool) -> str:
        calls.append(force_refresh)
        return "fresh" if force_refresh else "stale"

    client = driver.client(server.url, token=token)
    assert driver.run(lambda: client.inbox.unread_count()) == 3
    assert calls == [False, True]
    assert [request.headers["authorization"] for request in server.seen] == ["Bearer stale", "Bearer fresh"]


def test_an_async_token_function(scripted: Any) -> None:
    server = scripted(json_reply(200, {"unread": 0}))

    async def token(force_refresh: bool) -> str:
        await asyncio.sleep(0)
        return "from-a-coroutine"

    async def scenario() -> None:
        async with AsyncNotifyKit(server.url, token=token) as client:
            assert await client.inbox.unread_count() == 0

    asyncio.run(scenario())
    assert server.seen[0].headers["authorization"] == "Bearer from-a-coroutine"


def test_a_static_token_rejected_is_final(driver: Driver, scripted: Any) -> None:
    server = scripted(json_reply(401, {"error": "unauthorized", "message": "expired"}))
    client = driver.client(server.url, token="static")
    error = driver.run(lambda: client.inbox.unread_count())
    assert isinstance(error, ApiError) and error.status == 401
    assert len(server.seen) == 1


def test_dev_identity_and_custom_headers(driver: Driver, scripted: Any) -> None:
    server = scripted(json_reply(200, {"unread": 0}))
    client = driver.client(
        f"{server.url}/",
        dev_identity=DevIdentity(tenant_id="acme", user_id="alice"),
        headers={"x-request-source": "tests"},
    )
    driver.run(lambda: client.inbox.unread_count())
    seen = server.seen[0]
    assert seen.path == "/v1/inbox/unread-count"
    assert seen.headers["x-notifykit-tenant"] == "acme"
    assert seen.headers["x-notifykit-user"] == "alice"
    assert seen.headers["x-request-source"] == "tests"
    assert "authorization" not in seen.headers


# ------------------------------------------------------------------ inbox


def test_inbox_query_parameters_decoding_and_id_encoding(driver: Driver, scripted: Any) -> None:
    item = {
        "id": "n2",
        "cursor": "9",
        "type": "ORDER_COMPLETED",
        "created_at": "2026-12-01T10:00:00.123456789Z",
        "payload": {"order_id": "SO1"},
        "read": False,
    }
    server = scripted(
        json_reply(200, {"items": [item], "next_before": "9"}),
        no_content,
        json_reply(200, {"read_through": "9"}),
    )
    client = driver.client(server.url)

    page = driver.run(lambda: client.inbox.list(before="12", limit=1, unread=True))
    assert server.seen[0].path == "/v1/inbox?before=12&limit=1&unread=true"
    assert page == InboxPage(
        items=[
            InboxItem(
                id="n2",
                cursor="9",
                type="ORDER_COMPLETED",
                created_at=datetime(2026, 12, 1, 10, 0, 0, 123456, tzinfo=timezone.utc),
                payload={"order_id": "SO1"},
                read=False,
            )
        ],
        next_before="9",
    )

    assert driver.run(lambda: client.inbox.mark_read("a/b c")) is None
    assert (server.seen[1].method, server.seen[1].path) == ("POST", "/v1/inbox/a%2Fb%20c/read")

    assert driver.run(lambda: client.inbox.mark_all_read(through="9")) == "9"
    assert server.seen[2].body == {"through": "9"}


# ------------------------------------------------------------------ external delivery


def test_channels_are_encoded_snake_case(driver: Driver, scripted: Any) -> None:
    server = scripted(ACCEPTED)
    client = driver.client(server.url)
    channels = Channels(
        push=PushMessage(title="Order completed", body="SO123 is on its way", data={"order_id": "SO123"}),
        email=EmailMessage(to=["alice@example.com"], subject="Order completed", html="<p>Done</p>", reply_to="help@example.com"),
    )
    driver.run(lambda: client.publish(**DURABLE, idempotency_key="k", channels=channels))
    assert server.seen[0].body["channels"] == {
        "push": {"title": "Order completed", "body": "SO123 is on its way", "data": {"order_id": "SO123"}},
        "email": {
            "to": ["alice@example.com"],
            "subject": "Order completed",
            "html": "<p>Done</p>",
            "reply_to": "help@example.com",
        },
    }
    driver.run(lambda: client.publish(**DURABLE, channels=Channels(push=PushMessage(title="t", body="b"))))
    assert server.seen[1].body["channels"] == {"push": {"title": "t", "body": "b"}}, "empty data is left out"


def test_devices_paths_methods_and_unregister_404(driver: Driver, scripted: Any) -> None:
    devices = {
        "devices": [
            {"platform": "fcm", "token": "tok:en/1", "registered_at": "2026-12-01T10:00:00.5Z"},
            {"platform": "apns", "token": "a1b2", "registered_at": "2026-12-01T10:00:01Z"},
        ]
    }
    server = scripted(
        UNAVAILABLE,
        no_content,
        no_content,
        json_reply(404, {"error": "not_found", "message": "no such device for this user"}),
        json_reply(200, devices),
        json_reply(501, {"error": "not_enabled", "message": "external delivery is not enabled"}),
    )
    client = driver.client(server.url, dev_identity=DevIdentity(tenant_id="acme", user_id="alice"))

    assert driver.run(lambda: client.devices.register("fcm", "tok:en/1")) is None
    assert [(r.method, r.path) for r in server.seen] == [("PUT", "/v1/devices"), ("PUT", "/v1/devices")], "retried"
    assert server.seen[1].body == {"platform": "fcm", "token": "tok:en/1"}

    assert driver.run(lambda: client.devices.unregister("fcm", "tok:en/1")) is True
    assert (server.seen[2].method, server.seen[2].path) == ("DELETE", "/v1/devices/fcm/tok%3Aen%2F1")
    assert driver.run(lambda: client.devices.unregister("fcm", "tok:en/1")) is False

    assert driver.run(lambda: client.devices.list()) == [
        Device(platform="fcm", token="tok:en/1", registered_at=datetime(2026, 12, 1, 10, 0, 0, 500000, tzinfo=timezone.utc)),
        Device(platform="apns", token="a1b2", registered_at=datetime(2026, 12, 1, 10, 0, 1, tzinfo=timezone.utc)),
    ]
    assert server.seen[4].path == "/v1/devices"

    error = driver.run(lambda: client.devices.unregister("fcm", "x"))
    assert isinstance(error, ApiError) and (error.status, error.code) == (501, "not_enabled"), "only 404 means false"


def test_delivery_report_decoding_and_404(driver: Driver, scripted: Any) -> None:
    report = {
        "dispatching": False,
        "deliveries": [
            {
                "channel": "push",
                "destination": "fcm:…-phone",
                "recipient": "alice",
                "state": "delivered",
                "attempts": 1,
                "delivered_at": "2026-12-01T10:00:02Z",
            },
            {
                "channel": "webhook",
                "destination": "billing",
                "state": "pending",
                "attempts": 2,
                "last_error": "503 Service Unavailable",
                "next_attempt_at": "2026-12-01T10:00:30.25+07:00",
            },
        ],
    }
    server = scripted(json_reply(200, report), json_reply(404, {"error": "not_found", "message": "no such"}))
    client = driver.client(server.url, token="service")

    decoded = driver.run(lambda: client.delivery_report("acme", "n/1"))
    assert server.seen[0].path == "/v1/notifications/n%2F1/deliveries?tenant_id=acme"
    assert decoded == DeliveryReport(
        dispatching=False,
        deliveries=[
            DeliveryStatus(
                channel="push",
                destination="fcm:…-phone",
                state="delivered",
                attempts=1,
                recipient="alice",
                delivered_at=datetime(2026, 12, 1, 10, 0, 2, tzinfo=timezone.utc),
            ),
            DeliveryStatus(
                channel="webhook",
                destination="billing",
                state="pending",
                attempts=2,
                last_error="503 Service Unavailable",
                next_attempt_at=datetime(2026, 12, 1, 3, 0, 30, 250000, tzinfo=timezone.utc),
            ),
        ],
    )
    assert driver.run(lambda: client.delivery_report("acme", "unknown")) is None


# ------------------------------------------------------------------ webhooks

ENDPOINT: dict[str, Any] = {
    "id": "wh_0123",
    "url": "https://hooks.example.com/a",
    "description": "orders",
    "event_types": ["ORDER_*"],
    "enabled": True,
    "created_at": "2026-12-01T10:00:00Z",
    "updated_at": "2026-12-01T10:00:01.5Z",
}
NOT_FOUND = json_reply(404, {"error": "not_found", "message": "no such webhook endpoint in this tenant"})


def test_webhook_bodies_paths_and_404s(driver: Driver, scripted: Any) -> None:
    rotated = {**ENDPOINT, "secret": "whsec_new", "previous_secret_expires_at": "2026-12-02T10:00:00Z"}
    server = scripted(
        json_reply(201, {**ENDPOINT, "secret": "whsec_abc"}),
        json_reply(200, {"endpoints": [ENDPOINT]}),
        json_reply(200, ENDPOINT),
        NOT_FOUND,
        json_reply(200, {**ENDPOINT, "enabled": False}),
        NOT_FOUND,
        no_content,
        NOT_FOUND,
        json_reply(200, rotated),
        json_reply(200, rotated),
        NOT_FOUND,
    )
    client = driver.client(server.url, token="service")
    hooks = client.webhooks

    created = driver.run(lambda: hooks.create("acme", url="https://hooks.example.com/a", event_types=["ORDER_*"]))
    assert created == WebhookEndpoint(
        id="wh_0123",
        url="https://hooks.example.com/a",
        description="orders",
        event_types=["ORDER_*"],
        enabled=True,
        created_at=datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc),
        updated_at=datetime(2026, 12, 1, 10, 0, 1, 500000, tzinfo=timezone.utc),
        secret="whsec_abc",
    )
    listed = driver.run(lambda: hooks.list("acme"))
    assert [e.id for e in listed] == ["wh_0123"] and listed[0].secret is None
    assert driver.run(lambda: hooks.get("acme", "wh_0123")).url == "https://hooks.example.com/a"
    assert driver.run(lambda: hooks.get("acme", "wh/../x")) is None
    assert driver.run(lambda: hooks.update("acme", "wh_0123", enabled=False)).enabled is False
    assert driver.run(lambda: hooks.update("acme", "wh_gone", description="x")) is None
    assert driver.run(lambda: hooks.delete("acme", "wh_0123")) is True
    assert driver.run(lambda: hooks.delete("acme", "wh_0123")) is False
    again = driver.run(lambda: hooks.rotate_secret("acme", "wh_0123", grace_secs=60))
    assert again.secret == "whsec_new"
    assert again.previous_secret_expires_at == datetime(2026, 12, 2, 10, 0, 0, tzinfo=timezone.utc)
    driver.run(lambda: hooks.rotate_secret("acme", "wh_0123"))
    assert driver.run(lambda: hooks.rotate_secret("acme", "wh_gone")) is None

    assert [(r.method, r.path, r.body) for r in server.seen] == [
        ("POST", "/v1/webhooks?tenant_id=acme", {"url": "https://hooks.example.com/a", "event_types": ["ORDER_*"]}),
        ("GET", "/v1/webhooks?tenant_id=acme", None),
        ("GET", "/v1/webhooks/wh_0123?tenant_id=acme", None),
        ("GET", "/v1/webhooks/wh%2F..%2Fx?tenant_id=acme", None),
        ("PATCH", "/v1/webhooks/wh_0123?tenant_id=acme", {"enabled": False}),
        ("PATCH", "/v1/webhooks/wh_gone?tenant_id=acme", {"description": "x"}),
        ("DELETE", "/v1/webhooks/wh_0123?tenant_id=acme", None),
        ("DELETE", "/v1/webhooks/wh_0123?tenant_id=acme", None),
        ("POST", "/v1/webhooks/wh_0123/rotate-secret?tenant_id=acme", {"grace_secs": 60}),
        ("POST", "/v1/webhooks/wh_0123/rotate-secret?tenant_id=acme", {}),
        ("POST", "/v1/webhooks/wh_gone/rotate-secret?tenant_id=acme", {}),
    ]
    assert server.seen[0].headers["authorization"] == "Bearer service"


def test_webhook_create_and_rotate_are_not_retried_but_list_is(driver: Driver, scripted: Any) -> None:
    server = scripted(UNAVAILABLE)
    client = driver.client(server.url, max_retries=2)
    error = driver.run(lambda: client.webhooks.create("acme", url="https://hooks.example.com/a"))
    assert isinstance(error, ApiError) and error.status == 503
    assert len(server.seen) == 1, "a repeat would create a second endpoint"
    error = driver.run(lambda: client.webhooks.rotate_secret("acme", "wh_1"))
    assert isinstance(error, ApiError) and error.status == 503
    assert len(server.seen) == 2, "a repeat would replace the secret again"

    flaky = scripted(UNAVAILABLE, json_reply(200, {"endpoints": []}))
    client = driver.client(flaky.url, max_retries=2)
    assert driver.run(lambda: client.webhooks.list("acme")) == []
    assert len(flaky.seen) == 2, "retried"


def test_webhook_errors_surface(driver: Driver, scripted: Any) -> None:
    server = scripted(
        json_reply(422, {"error": "invalid_endpoint", "message": "url must use https"}),
        json_reply(409, {"error": "limit_reached", "message": "this tenant already has 20 webhook endpoints"}),
    )
    client = driver.client(server.url)
    for code, status in [("invalid_endpoint", 422), ("limit_reached", 409)]:
        error = driver.run(lambda: client.webhooks.create("acme", url="http://x"))
        assert isinstance(error, ApiError) and (error.status, error.code) == (status, code)


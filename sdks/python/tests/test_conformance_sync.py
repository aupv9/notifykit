"""The shared conformance scenarios (sdks/README.md) with the blocking
client, against the harness's real servers."""

from __future__ import annotations

import threading
import time
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Optional

import pytest
from _harness import (
    DEV_URL,
    JWT_URL,
    RICH_PAYLOAD,
    WAIT,
    Proxy,
    durable,
    expect_hook_secret,
    hooks,
    identity,
    mint,
    new_hook_path,
    new_proxy,
    requires_harness,
    service_token,
)

from notifykit import (
    ApiError,
    Channels,
    DevIdentity,
    Notification,
    NotifyKit,
    NotifyKitConnectionError,
    NotifyKitError,
    OpenInfo,
    PushMessage,
    ReconnectInfo,
    Target,
)

pytestmark = requires_harness


class Recorder:
    """Iterates a subscription in a thread and records everything it reports."""

    def __init__(self, client: NotifyKit, **options: Any) -> None:
        self.notifications: list[Notification] = []
        self.opens: list[OpenInfo] = []
        self.reconnects: list[ReconnectInfo] = []
        self.closes: list[Optional[NotifyKitError]] = []
        self.raised: list[BaseException] = []
        self.finished = False
        self.subscription = client.subscribe(
            on_open=self.opens.append,
            on_reconnecting=self.reconnects.append,
            on_close=self.closes.append,
            **options,
        )
        self.thread = threading.Thread(target=self._consume, daemon=True)
        self.thread.start()

    def _consume(self) -> None:
        try:
            for notification in self.subscription:
                self.notifications.append(notification)
        except BaseException as err:  # noqa: BLE001 - recorded for the test
            self.raised.append(err)
        finally:
            self.finished = True

    def until(self, what: str, done: Callable[[Recorder], bool], timeout: float = WAIT) -> None:
        deadline = time.monotonic() + timeout
        while not done(self):
            if time.monotonic() > deadline:
                raise AssertionError(f"timed out waiting for {what}; got {self.summary()}")
            time.sleep(0.01)

    def opened(self, count: int = 1) -> None:
        self.until(f"{count} open(s)", lambda r: len(r.opens) >= count)

    def received(self, count: int) -> None:
        self.until(f"{count} notification(s)", lambda r: len(r.notifications) >= count)

    def payloads(self) -> list[Any]:
        return [n.payload for n in self.notifications]

    def summary(self) -> dict[str, Any]:
        return {
            "payloads": self.payloads(),
            "opens": self.opens,
            "reconnects": [str(r.error) for r in self.reconnects],
            "closes": [str(e) for e in self.closes],
            "raised": [repr(e) for e in self.raised],
        }

    def stop(self) -> None:
        self.subscription.close()
        self.thread.join(5)
        assert not self.thread.is_alive(), "close() must end the iteration"


@pytest.fixture
def track() -> Iterator[Callable[..., Any]]:
    """Closes every recorder, client and proxy a test made."""
    things: list[Any] = []

    def add(thing: Any) -> Any:
        things.append(thing)
        return thing

    yield add
    for thing in reversed(things):
        if isinstance(thing, Recorder):
            thing.stop()
        elif isinstance(thing, Proxy):
            thing.delete()
        else:
            thing.close()


@pytest.fixture
def publisher(track: Callable[..., Any]) -> NotifyKit:
    return track(NotifyKit(DEV_URL))  # type: ignore[no-any-return]


def user_client(track: Callable[..., Any], tenant_id: str, user_id: str, base_url: str = DEV_URL) -> NotifyKit:
    return track(NotifyKit(base_url, dev_identity=DevIdentity(tenant_id, user_id)))  # type: ignore[no-any-return]


# ------------------------------------------------------------------ publish


def test_c1_durable_publish_returns_a_receipt_and_the_same_key_is_a_duplicate(publisher: NotifyKit) -> None:
    tenant, user = identity()
    first = publisher.publish(**durable(tenant, user, {"n": 1}, "order-1"))
    assert first.id and first.cursor and first.duplicate is False
    again = publisher.publish(**durable(tenant, user, {"n": 2}, "order-1"))
    assert (again.id, again.cursor, again.duplicate) == (first.id, first.cursor, True)


def test_c2_ephemeral_publish_has_no_cursor(publisher: NotifyKit) -> None:
    tenant, _ = identity()
    receipt = publisher.publish(tenant_id=tenant, target=Target.broadcast(), event_type="TYPING")
    assert receipt.id and receipt.cursor is None and receipt.duplicate is False


def test_c3_an_invalid_notification_is_an_api_error_422(publisher: NotifyKit) -> None:
    tenant, user = identity()
    with pytest.raises(ApiError) as caught:
        publisher.publish(tenant_id=tenant, target=Target.user(user), event_type="")
    assert (caught.value.status, caught.value.code) == (422, "invalid_notification")


# ------------------------------------------------------------------ streams


def test_c4_live_notifications_arrive_in_order_payloads_intact(publisher: NotifyKit, track: Any) -> None:
    tenant, user = identity()
    recorder = track(Recorder(user_client(track, tenant, user)))
    recorder.opened()

    receipt = publisher.publish(**durable(tenant, user, RICH_PAYLOAD))
    publisher.publish(
        tenant_id=tenant, target=Target.users([user, "someone-else"]), event_type="TYPING", payload={"typing": True}
    )
    recorder.received(2)

    first, second = recorder.notifications
    assert (first.id, first.cursor, first.type, first.payload) == (
        receipt.id,
        receipt.cursor,
        "ORDER_COMPLETED",
        RICH_PAYLOAD,
    )
    assert isinstance(first.created_at, datetime)
    assert abs((datetime.now(timezone.utc) - first.created_at).total_seconds()) < 60
    assert (second.type, second.cursor, second.payload) == ("TYPING", None, {"typing": True})
    assert recorder.subscription.cursor == receipt.cursor, "ephemeral notifications don't move the cursor"


def test_c5_a_new_subscription_resumes_after_a_saved_cursor(publisher: NotifyKit, track: Any) -> None:
    tenant, user = identity()
    client = user_client(track, tenant, user)

    # Saved before any notification: the stream's starting position.
    first = Recorder(client)
    first.opened()
    position = first.subscription.cursor
    assert position and first.opens[0].position == position
    first.stop()

    publisher.publish(**durable(tenant, user, {"n": 1}))
    second = Recorder(client, cursor=position)
    second.received(1)
    assert second.opens[0].resumed_from == position
    assert second.payloads() == [{"n": 1}]
    saved = second.subscription.cursor
    second.stop()

    publisher.publish(**durable(tenant, user, {"n": 2}))
    publisher.publish(**durable(tenant, user, {"n": 3}))
    third = track(Recorder(client, cursor=saved))
    third.received(2)
    time.sleep(0.3)
    assert third.payloads() == [{"n": 2}, {"n": 3}], "exactly what was missed"


def test_c6_after_a_drop_it_reconnects_and_replays_what_was_missed(publisher: NotifyKit, track: Any) -> None:
    tenant, user = identity()
    link = track(new_proxy())
    recorder = track(Recorder(user_client(track, tenant, user, link.url)))
    recorder.opened()
    publisher.publish(**durable(tenant, user, {"n": 1}))
    recorder.received(1)

    link.cut()
    publisher.publish(**durable(tenant, user, {"n": 2}))
    recorder.opened(2)
    publisher.publish(**durable(tenant, user, {"n": 3}))
    recorder.received(3)
    time.sleep(0.3)

    assert recorder.payloads() == [{"n": 1}, {"n": 2}, {"n": 3}]
    assert isinstance(recorder.reconnects[0].error, NotifyKitConnectionError)
    assert recorder.opens[1].resumed_from == recorder.notifications[0].cursor
    assert link.stats()["total"] >= 2


def test_c7_a_silent_connection_is_detected_by_the_idle_timeout(publisher: NotifyKit, track: Any) -> None:
    tenant, user = identity()
    link = track(new_proxy())
    # The harness's servers send a heartbeat every second.
    recorder = track(Recorder(user_client(track, tenant, user, link.url), idle_timeout=2.5))
    recorder.opened()

    link.freeze()
    publisher.publish(**durable(tenant, user, {"n": 1}))
    recorder.received(1)

    assert len(recorder.opens) == 2
    assert "no data for 2500 ms" in str(recorder.reconnects[0].error)


def test_c8_a_rejected_cursor_restarts_from_now_and_is_reported(publisher: NotifyKit, track: Any) -> None:
    tenant, user = identity()
    recorder = track(Recorder(user_client(track, tenant, user), cursor="not-a-cursor"))
    recorder.opened()

    rejected = recorder.reconnects[0].error
    assert isinstance(rejected, ApiError)
    assert (rejected.status, rejected.code) == (400, "invalid_last_event_id")
    assert recorder.opens[0].resumed_from is None

    publisher.publish(**durable(tenant, user, {"n": 1}))
    recorder.received(1)


def test_c9_close_stops_delivery_and_reports_once_without_an_error(publisher: NotifyKit, track: Any) -> None:
    tenant, user = identity()
    recorder = Recorder(user_client(track, tenant, user))
    recorder.opened()
    recorder.subscription.close()
    recorder.subscription.close()
    recorder.thread.join(5)
    assert recorder.finished and recorder.raised == []
    publisher.publish(**durable(tenant, user, {"n": 1}))
    time.sleep(0.3)
    assert recorder.notifications == []
    assert recorder.closes == [None]


# ------------------------------------------------------------------ inbox


def test_c10_pages_unread_count_mark_read_mark_all_read(publisher: NotifyKit, track: Any) -> None:
    tenant, user = identity()
    client = user_client(track, tenant, user)
    receipts = [publisher.publish(**durable(tenant, user, {"n": n})) for n in (1, 2, 3)]
    publisher.publish(tenant_id=tenant, target=Target.user(user), event_type="TYPING")  # not stored

    page = client.inbox.list(limit=2)
    assert [(item.id, item.payload, item.read) for item in page.items] == [
        (receipts[2].id, {"n": 3}, False),
        (receipts[1].id, {"n": 2}, False),
    ]
    assert page.next_before
    last = client.inbox.list(limit=2, before=page.next_before)
    assert [item.id for item in last.items] == [receipts[0].id]
    assert last.next_before is None
    assert client.inbox.unread_count() == 3

    client.inbox.mark_read(receipts[0].id)
    client.inbox.mark_read(receipts[0].id)  # idempotent
    assert client.inbox.unread_count() == 2
    assert [item.id for item in client.inbox.list(unread=True).items] == [receipts[2].id, receipts[1].id]

    with pytest.raises(ApiError) as missing:
        client.inbox.mark_read("01900000-0000-7000-8000-000000000000")
    assert (missing.value.status, missing.value.code) == (404, "not_found")

    assert receipts[1].cursor
    assert client.inbox.mark_all_read(through=receipts[1].cursor) == receipts[1].cursor
    assert client.inbox.unread_count() == 1
    # Without `through`: the store's head, which with the memory store may
    # be another tenant's cursor; only that one comes back is guaranteed.
    assert client.inbox.mark_all_read()
    assert client.inbox.unread_count() == 0


# ------------------------------------------------------------------ JWT


def test_c11_publishing_needs_a_service_token_for_the_tenant(track: Any) -> None:
    tenant, user = identity()
    client = track(NotifyKit(JWT_URL, token=service_token(tenant)))
    assert client.publish(**durable(tenant, user, {"n": 1})).duplicate is False

    with pytest.raises(ApiError) as other:
        client.publish(**durable(f"{tenant}-other", user, {}))
    assert (other.value.status, other.value.code) == (403, "forbidden_tenant")

    with pytest.raises(ApiError) as anonymous:
        track(NotifyKit(JWT_URL)).publish(**durable(tenant, user, {}))
    assert (anonymous.value.status, anonymous.value.code) == (401, "unauthorized")


def test_c12_streams_and_inboxes_with_a_user_token(track: Any) -> None:
    tenant, user = identity()
    client = track(NotifyKit(JWT_URL, token=lambda force_refresh: mint(sub=user, tenant_id=tenant)))
    recorder = track(Recorder(client))
    recorder.opened()
    sender = track(NotifyKit(JWT_URL, token=service_token(tenant)))
    sender.publish(**durable(tenant, user, {"n": 1}))
    recorder.received(1)
    assert len(client.inbox.list().items) == 1


def test_c13_an_expiring_token_is_replaced_and_the_stream_resumes_without_gaps(track: Any) -> None:
    tenant, user = identity()
    calls: list[bool] = []

    def token(force_refresh: bool) -> str:
        calls.append(force_refresh)
        return mint(sub=user, tenant_id=tenant, ttl_secs=2)

    recorder = track(Recorder(track(NotifyKit(JWT_URL, token=token))))
    recorder.opened()
    sender = track(NotifyKit(JWT_URL, token=service_token(tenant)))
    sender.publish(**durable(tenant, user, {"n": 1}))
    recorder.received(1)

    # The server ends the stream at expiry; the client gets a new token.
    recorder.opened(2)
    sender.publish(**durable(tenant, user, {"n": 2}))
    recorder.received(2)
    time.sleep(0.3)

    assert recorder.payloads() == [{"n": 1}, {"n": 2}]
    assert recorder.opens[1].resumed_from == recorder.notifications[0].cursor
    assert calls[:2] == [False, True]
    assert "expired" in str(recorder.reconnects[0].error)


def test_c14_a_token_the_server_keeps_rejecting_ends_the_subscription(track: Any) -> None:
    calls: list[bool] = []

    def token(force_refresh: bool) -> str:
        calls.append(force_refresh)
        return "not-a-jwt"

    recorder = track(Recorder(track(NotifyKit(JWT_URL, token=token))))
    recorder.until("close", lambda r: r.finished and bool(r.closes))
    error = recorder.closes[0]
    assert isinstance(error, ApiError) and error.status == 401
    assert recorder.raised == [error], "raised by the iteration too"
    assert calls == [False, True], "asked for a fresh token once"
    assert recorder.opens == []


def test_c15_a_request_with_a_rejected_token_is_retried_once_with_a_fresh_one(track: Any) -> None:
    tenant, user = identity()
    calls: list[bool] = []

    def token(force_refresh: bool) -> str:
        calls.append(force_refresh)
        return mint(sub=user, tenant_id=tenant) if force_refresh else "stale"

    client = track(NotifyKit(JWT_URL, token=token))
    assert client.inbox.unread_count() == 0
    assert calls == [False, True]


# ------------------------------------------------------------------ external delivery


def test_c17_a_subscribed_webhook_receives_durable_notifications(publisher: NotifyKit) -> None:
    tenant, user = identity()
    payload = {"order_id": "SO123", "n": 1}
    receipt = publisher.publish(
        tenant_id=tenant, target=Target.user(user), event_type="WEBHOOK_ORDER", delivery_mode="durable", payload=payload
    )
    deadline = time.monotonic() + WAIT
    while True:
        report = publisher.delivery_report(tenant, receipt.id)
        assert report is not None
        if not report.dispatching and report.deliveries and report.deliveries[0].state == "delivered":
            break
        assert time.monotonic() < deadline, f"not delivered: {report}"
        time.sleep(0.05)
    delivery = report.deliveries[0]
    assert (delivery.channel, delivery.destination, delivery.attempts) == ("webhook", "sdk-tests", 1)
    assert delivery.delivered_at is not None and delivery.last_error is None
    received = hooks(receipt.id)
    assert [(hook["attempt"], hook["signature_valid"], hook["body"]["payload"]) for hook in received] == [
        (1, True, payload)
    ]

    unsubscribed = publisher.publish(**durable(tenant, user, {"n": 2}))
    report = publisher.delivery_report(tenant, unsubscribed.id)
    assert report is not None and not report.dispatching and report.deliveries == []


def test_c18_devices_register_list_unregister(track: Any) -> None:
    tenant, user = identity()
    client = user_client(track, tenant, user)
    client.devices.register("fcm", "fcm:token/1")
    client.devices.register("apns", "a1b2c3")
    both = [("fcm", "fcm:token/1"), ("apns", "a1b2c3")]
    assert [(d.platform, d.token) for d in client.devices.list()] == both, "oldest first"
    client.devices.register("fcm", "fcm:token/1")
    assert sorted((d.platform, d.token) for d in client.devices.list()) == sorted(both), "registering again adds nothing"
    assert client.devices.unregister("fcm", "fcm:token/1") is True
    assert client.devices.unregister("fcm", "fcm:token/1") is False
    assert [d.token for d in client.devices.list()] == ["a1b2c3"]
    with pytest.raises(ApiError) as caught:
        client.devices.register("sms", "x")
    assert (caught.value.status, caught.value.code) == (422, "invalid_device")


def test_c19_channel_requests_are_checked(publisher: NotifyKit) -> None:
    tenant, user = identity()
    push = Channels(push=PushMessage(title="Order completed", body="SO123"))
    with pytest.raises(ApiError) as caught:
        publisher.publish(tenant_id=tenant, target=Target.user(user), event_type="X", channels=push)
    assert (caught.value.status, caught.value.code) == (422, "invalid_notification")
    with pytest.raises(ApiError) as caught:
        publisher.publish(**durable(tenant, user, {}), channels=push)
    assert (caught.value.status, caught.value.code) == (422, "channel_unavailable")


def test_c20_delivery_reports_unknown_and_other_tenants(publisher: NotifyKit, track: Any) -> None:
    tenant, user = identity()
    assert publisher.delivery_report(tenant, "01900000-0000-7000-8000-000000000000") is None
    sender = track(NotifyKit(JWT_URL, token=service_token(tenant)))
    receipt = sender.publish(**durable(tenant, user, {"n": 1}))
    with pytest.raises(ApiError) as caught:
        sender.delivery_report(f"{tenant}-other", receipt.id)
    assert (caught.value.status, caught.value.code) == (403, "forbidden_tenant")


def test_c21_webhook_endpoints(publisher: NotifyKit) -> None:
    tenant, user = identity()
    path, url = new_hook_path()
    hooks_api = publisher.webhooks
    endpoint = hooks_api.create(tenant, url=url, description="orders", event_types=["WEBHOOK_*"])
    assert endpoint.id.startswith("wh_") and endpoint.secret is not None and endpoint.secret.startswith("whsec_")
    assert (endpoint.url, endpoint.description, endpoint.event_types, endpoint.enabled) == (
        url,
        "orders",
        ["WEBHOOK_*"],
        True,
    )
    expect_hook_secret(path, endpoint.secret)

    payload = {"order_id": "SO123"}
    receipt = publisher.publish(
        tenant_id=tenant, target=Target.user(user), event_type="WEBHOOK_ORDER", delivery_mode="durable", payload=payload
    )
    deadline = time.monotonic() + WAIT
    while True:
        report = publisher.delivery_report(tenant, receipt.id)
        assert report is not None
        mine = [d for d in report.deliveries if d.destination == endpoint.id]
        if mine and mine[0].state == "delivered":
            break
        assert time.monotonic() < deadline, f"not delivered: {report}"
        time.sleep(0.05)
    assert (mine[0].channel, mine[0].attempts) == ("webhook", 1)
    received = [hook for hook in hooks(receipt.id) if hook["path"] == path]
    assert [(hook["attempt"], hook["signature_valid"], hook["body"]["payload"]) for hook in received] == [
        (1, True, payload)
    ]

    without_secret = replace(endpoint, secret=None)
    assert hooks_api.list(tenant) == [without_secret], "no secrets in lists"
    assert hooks_api.get(tenant, endpoint.id) == without_secret
    disabled = hooks_api.update(tenant, endpoint.id, enabled=False)
    assert disabled is not None and (disabled.id, disabled.enabled, disabled.secret) == (endpoint.id, False, None)
    assert disabled.updated_at >= endpoint.updated_at
    rotated = hooks_api.rotate_secret(tenant, endpoint.id)
    assert rotated is not None and rotated.secret is not None
    assert rotated.secret.startswith("whsec_") and rotated.secret != endpoint.secret
    assert rotated.previous_secret_expires_at is not None, "the old secret keeps signing for a while"

    assert hooks_api.delete(tenant, endpoint.id) is True
    assert hooks_api.delete(tenant, endpoint.id) is False
    assert hooks_api.get(tenant, endpoint.id) is None
    assert hooks_api.update(tenant, endpoint.id, enabled=True) is None
    assert hooks_api.rotate_secret(tenant, endpoint.id) is None


def test_c22_webhook_endpoints_are_checked(publisher: NotifyKit, track: Any) -> None:
    tenant, _ = identity()
    with pytest.raises(ApiError) as caught:
        publisher.webhooks.create(tenant, url="ftp://example.com/hook")
    assert (caught.value.status, caught.value.code) == (422, "invalid_endpoint")
    sender = track(NotifyKit(JWT_URL, token=service_token(tenant)))
    assert sender.webhooks.list(tenant) == []
    with pytest.raises(ApiError) as caught:
        sender.webhooks.create(f"{tenant}-other", url=new_hook_path()[1])
    assert (caught.value.status, caught.value.code) == (403, "forbidden_tenant")


# ------------------------------------------------------------------ Python specifics


def test_close_from_another_thread_ends_a_blocked_iteration(track: Any) -> None:
    tenant, user = identity()
    link = track(new_proxy())
    recorder = Recorder(user_client(track, tenant, user, link.url))
    recorder.opened()
    link.freeze()  # no heartbeat will wake the read: only close() can
    started = time.monotonic()
    threading.Timer(0.2, recorder.subscription.close).start()
    recorder.thread.join(5)
    assert not recorder.thread.is_alive()
    assert time.monotonic() - started < 2, "the blocked read was woken, not left to the idle timeout"
    assert recorder.closes == [None] and recorder.raised == []


def test_breaking_out_and_the_with_block_release_the_connection(publisher: NotifyKit, track: Any) -> None:
    tenant, user = identity()
    link = track(new_proxy())
    client = user_client(track, tenant, user, link.url)
    closes: list[Optional[NotifyKitError]] = []
    with client.subscribe(on_open=lambda info: publisher.publish(**durable(tenant, user, {"n": 1})), on_close=closes.append) as subscription:
        for notification in subscription:
            assert notification.payload == {"n": 1}
            break
    assert closes == [None]
    deadline = time.monotonic() + 5
    while link.stats()["active"] and time.monotonic() < deadline:
        time.sleep(0.02)
    assert link.stats()["active"] == 0

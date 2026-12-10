"""Public data types and their wire format (snake_case JSON)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, List, Literal, Mapping, Optional, Sequence

from ._errors import NotifyKitError

DeliveryMode = Literal["ephemeral", "durable"]
"""``ephemeral`` (the default): delivered to whoever is connected, never
stored. ``durable``: stored before ``publish`` returns, replayed to clients
that reconnect, and kept in each recipient's inbox."""


@dataclass(frozen=True)
class Target:
    """Who inside the tenant receives a notification."""

    type: Literal["user", "users", "broadcast"]
    id: Optional[str] = None
    ids: tuple[str, ...] = ()

    @classmethod
    def user(cls, id: str) -> Target:
        """One user."""
        return cls("user", id=id)

    @classmethod
    def users(cls, ids: Any) -> Target:
        """Up to 1,000 users (any iterable of ids)."""
        return cls("users", ids=tuple(ids))

    @classmethod
    def broadcast(cls) -> Target:
        """Every user of the tenant."""
        return cls("broadcast")

    def to_json(self) -> dict[str, Any]:
        if self.type == "user":
            return {"type": "user", "id": self.id}
        if self.type == "users":
            return {"type": "users", "ids": list(self.ids)}
        return {"type": "broadcast"}


@dataclass(frozen=True)
class PushMessage:
    """Sent to every registered device of every recipient."""

    title: str
    body: str
    data: Mapping[str, str] = field(default_factory=dict)
    """Extra key/value pairs for the app (FCM ``data``, APNs custom keys)."""

    def to_json(self) -> dict[str, Any]:
        push: dict[str, Any] = {"title": self.title, "body": self.body}
        if self.data:
            push["data"] = dict(self.data)
        return push


@dataclass(frozen=True)
class EmailMessage:
    """Sent to the listed addresses, one message each. At least one of
    ``text`` and ``html`` is required (the server checks)."""

    to: Sequence[str]
    subject: str
    text: Optional[str] = None
    html: Optional[str] = None
    reply_to: Optional[str] = None

    def to_json(self) -> dict[str, Any]:
        email: dict[str, Any] = {"to": list(self.to), "subject": self.subject}
        for name in ("text", "html", "reply_to"):
            value = getattr(self, name)
            if value is not None:
                email[name] = value
        return email


@dataclass(frozen=True)
class Channels:
    """External delivery besides streams and the inbox (durable
    notifications only). Webhooks aren't requested here: they are
    subscriptions configured on the server."""

    push: Optional[PushMessage] = None
    email: Optional[EmailMessage] = None

    def to_json(self) -> dict[str, Any]:
        channels: dict[str, Any] = {}
        if self.push is not None:
            channels["push"] = self.push.to_json()
        if self.email is not None:
            channels["email"] = self.email.to_json()
        return channels


@dataclass(frozen=True)
class Device:
    """A registered push device."""

    platform: str
    """``fcm`` or ``apns``."""
    token: str
    registered_at: datetime


DeliveryState = Literal["pending", "delivered", "failed"]
"""``pending``: waiting for its first or next attempt. ``failed``: given up
(a permanent error, or out of attempts)."""


@dataclass(frozen=True)
class DeliveryStatus:
    """One external delivery of a notification."""

    channel: str
    destination: str
    """Push device tokens are masked."""
    state: DeliveryState
    attempts: int
    recipient: Optional[str] = None
    """For push: whose device it is."""
    last_error: Optional[str] = None
    next_attempt_at: Optional[datetime] = None
    """For pending deliveries."""
    delivered_at: Optional[datetime] = None


@dataclass(frozen=True)
class DeliveryReport:
    """What became of a durable notification's external deliveries."""

    dispatching: bool
    """Still waiting to be dispatched: its deliveries aren't known yet."""
    deliveries: List[DeliveryStatus] = field(default_factory=list)


@dataclass(frozen=True)
class WebhookEndpoint:
    """A tenant's webhook endpoint."""

    id: str
    """``wh_…``; also the ``destination`` of its deliveries."""
    url: str
    description: str
    event_types: List[str]
    """Event types it receives; ``ORDER_*`` matches a prefix; empty: all."""
    enabled: bool
    created_at: datetime
    updated_at: datetime
    previous_secret_expires_at: Optional[datetime] = None
    """Until then, a rotated-out secret signs too."""
    secret: Optional[str] = None
    """The signing secret (``whsec_…``): only returned by ``create`` and
    ``rotate_secret``. Verify ``webhook-signature`` with it (Standard Webhooks)."""


@dataclass(frozen=True)
class DevIdentity:
    """Dev auth mode only: the identity to claim. The server trusts it
    blindly, so it never works against a server in JWT mode."""

    tenant_id: str
    user_id: str


@dataclass(frozen=True)
class Receipt:
    id: str
    cursor: Optional[str]
    """Durable notifications only: their position in the tenant's stream."""
    duplicate: bool
    """``True`` when the idempotency key was already used: nothing new was sent."""


@dataclass(frozen=True)
class Notification:
    """A notification as recipients see it."""

    id: str
    cursor: Optional[str]
    """Durable notifications only. Opaque: compare cursors only for equality."""
    type: str
    """The event type it was published with."""
    created_at: datetime
    payload: Any
    """The decoded JSON payload."""


@dataclass(frozen=True)
class InboxItem(Notification):
    read: bool
    """Read state is per user, shared by all of their devices."""


@dataclass(frozen=True)
class InboxPage:
    items: list[InboxItem] = field(default_factory=list)
    """Newest first."""
    next_before: Optional[str] = None
    """Pass as ``before`` for the next page; ``None`` on the last one."""


@dataclass(frozen=True)
class OpenInfo:
    position: str
    """The stream's position: everything after it will be delivered."""
    resumed_from: Optional[str]
    """The cursor this connection resumed after. ``None`` on a fresh start,
    and after the server rejected the cursor: notifications may have been
    missed then, so reload the inbox."""


@dataclass(frozen=True)
class ReconnectInfo:
    attempt: int
    """Consecutive attempts since the last connection opened (1, 2, ...)."""
    delay: float
    """Seconds until the next attempt."""
    error: NotifyKitError
    """Why the previous connection ended or failed."""


def _fail(what: str, value: Any) -> NotifyKitError:
    return NotifyKitError(f"unexpected {what} from the server: {json.dumps(value, default=str)[:200]}")


def encode_publish(
    *,
    tenant_id: str,
    target: Target,
    event_type: str,
    delivery_mode: DeliveryMode,
    idempotency_key: Optional[str],
    payload: Any,
    channels: Optional[Channels] = None,
) -> bytes:
    body: dict[str, Any] = {
        "tenant_id": tenant_id,
        "target": target.to_json(),
        "event_type": event_type,
        "delivery_mode": delivery_mode,
    }
    if idempotency_key is not None:
        body["idempotency_key"] = idempotency_key
    body["payload"] = payload
    if channels is not None:
        body["channels"] = channels.to_json()
    return json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()


def decode_receipt(value: Any) -> Receipt:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("id"), str)
        or not isinstance(value.get("duplicate"), bool)
    ):
        raise _fail("receipt", value)
    cursor = value.get("cursor")
    return Receipt(id=value["id"], cursor=cursor if isinstance(cursor, str) else None, duplicate=value["duplicate"])


_RFC3339 = re.compile(
    r"(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?([Zz]|[+-]\d{2}:\d{2})"
)


def parse_timestamp(text: str) -> datetime:
    """RFC 3339, any number of fractional digits (truncated to microseconds).
    ``datetime.fromisoformat`` only accepts ``Z`` and nanoseconds from 3.11."""
    match = _RFC3339.fullmatch(text)
    if match is None:
        raise ValueError(f"not an RFC 3339 timestamp: {text!r}")
    year, month, day, hour, minute, second = (int(part) for part in match.groups()[:6])
    fraction, offset = match.group(7), match.group(8)
    micros = int((fraction or "0")[:6].ljust(6, "0"))
    if offset in ("Z", "z"):
        zone = timezone.utc
    else:
        sign = 1 if offset[0] == "+" else -1
        zone = timezone(sign * timedelta(hours=int(offset[1:3]), minutes=int(offset[4:6])))
    return datetime(year, month, day, hour, minute, second, micros, tzinfo=zone)


def _notification_fields(value: Any, what: str) -> dict[str, Any]:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("id"), str)
        or not isinstance(value.get("type"), str)
        or not isinstance(value.get("created_at"), str)
    ):
        raise _fail(what, value)
    try:
        created_at = parse_timestamp(value["created_at"])
    except ValueError:
        raise _fail(what, value) from None
    cursor = value.get("cursor")
    return {
        "id": value["id"],
        "cursor": cursor if isinstance(cursor, str) else None,
        "type": value["type"],
        "created_at": created_at,
        "payload": value.get("payload"),
    }


def decode_notification(value: Any) -> Notification:
    return Notification(**_notification_fields(value, "notification"))


def decode_inbox_page(value: Any) -> InboxPage:
    if not isinstance(value, dict) or not isinstance(value.get("items"), list):
        raise _fail("inbox page", value)
    items = []
    for item in value["items"]:
        if not isinstance(item, dict) or not isinstance(item.get("read"), bool):
            raise _fail("inbox item", item)
        items.append(InboxItem(**_notification_fields(item, "inbox item"), read=item["read"]))
    next_before = value.get("next_before")
    return InboxPage(items=items, next_before=next_before if isinstance(next_before, str) else None)


def decode_unread_count(value: Any) -> int:
    unread = value.get("unread") if isinstance(value, dict) else None
    if not isinstance(unread, int) or isinstance(unread, bool):
        raise _fail("unread count", value)
    return unread


def decode_read_through(value: Any) -> str:
    through = value.get("read_through") if isinstance(value, dict) else None
    if not isinstance(through, str):
        raise _fail("answer", value)
    return through


def _optional_str(value: Any, key: str) -> Optional[str]:
    found = value.get(key)
    return found if isinstance(found, str) else None


def _optional_time(value: Any, key: str, what: str) -> Optional[datetime]:
    found = value.get(key)
    if found is None:
        return None
    if not isinstance(found, str):
        raise _fail(what, value)
    try:
        return parse_timestamp(found)
    except ValueError:
        raise _fail(what, value) from None


def decode_devices(value: Any) -> List[Device]:
    devices = value.get("devices") if isinstance(value, dict) else None
    if not isinstance(devices, list):
        raise _fail("device list", value)
    decoded = []
    for device in devices:
        if (
            not isinstance(device, dict)
            or not isinstance(device.get("platform"), str)
            or not isinstance(device.get("token"), str)
            or not isinstance(device.get("registered_at"), str)
        ):
            raise _fail("device", device)
        registered_at = _optional_time(device, "registered_at", "device")
        assert registered_at is not None
        decoded.append(Device(platform=device["platform"], token=device["token"], registered_at=registered_at))
    return decoded


_STATES = ("pending", "delivered", "failed")


def decode_report(value: Any) -> DeliveryReport:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("dispatching"), bool)
        or not isinstance(value.get("deliveries"), list)
    ):
        raise _fail("delivery report", value)
    deliveries = []
    for item in value["deliveries"]:
        if (
            not isinstance(item, dict)
            or not isinstance(item.get("channel"), str)
            or not isinstance(item.get("destination"), str)
            or item.get("state") not in _STATES
            or not isinstance(item.get("attempts"), int)
            or isinstance(item.get("attempts"), bool)
        ):
            raise _fail("delivery", item)
        deliveries.append(
            DeliveryStatus(
                channel=item["channel"],
                destination=item["destination"],
                state=item["state"],
                attempts=item["attempts"],
                recipient=_optional_str(item, "recipient"),
                last_error=_optional_str(item, "last_error"),
                next_attempt_at=_optional_time(item, "next_attempt_at", "delivery"),
                delivered_at=_optional_time(item, "delivered_at", "delivery"),
            )
        )
    return DeliveryReport(dispatching=value["dispatching"], deliveries=deliveries)


def decode_webhook(value: Any) -> WebhookEndpoint:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("id"), str)
        or not isinstance(value.get("url"), str)
        or not isinstance(value.get("description"), str)
        or not isinstance(value.get("event_types"), list)
        or not all(isinstance(t, str) for t in value["event_types"])
        or not isinstance(value.get("enabled"), bool)
        or not isinstance(value.get("created_at"), str)
        or not isinstance(value.get("updated_at"), str)
    ):
        raise _fail("webhook endpoint", value)
    created_at = _optional_time(value, "created_at", "webhook endpoint")
    updated_at = _optional_time(value, "updated_at", "webhook endpoint")
    assert created_at is not None and updated_at is not None
    return WebhookEndpoint(
        id=value["id"],
        url=value["url"],
        description=value["description"],
        event_types=list(value["event_types"]),
        enabled=value["enabled"],
        created_at=created_at,
        updated_at=updated_at,
        previous_secret_expires_at=_optional_time(value, "previous_secret_expires_at", "webhook endpoint"),
        secret=_optional_str(value, "secret"),
    )


def decode_webhooks(value: Any) -> List[WebhookEndpoint]:
    endpoints = value.get("endpoints") if isinstance(value, dict) else None
    if not isinstance(endpoints, list):
        raise _fail("webhook endpoint list", value)
    return [decode_webhook(endpoint) for endpoint in endpoints]

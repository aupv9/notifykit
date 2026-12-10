"""Configuration and request building shared by the sync and async clients."""

from __future__ import annotations

import json
import logging
import uuid
from typing import Any, Callable, Mapping, Optional, Sequence
from urllib.parse import quote

from ._errors import NotifyKitError
from ._types import Channels, DeliveryMode, DevIdentity, Target, encode_publish

logger = logging.getLogger("notifykit")

JSON_HEADERS = {"accept": "application/json"}
JSON_BODY_HEADERS = {"accept": "application/json", "content-type": "application/json"}


class Config:
    def __init__(
        self,
        base_url: str,
        *,
        token: Any,
        dev_identity: Optional[DevIdentity],
        headers: Optional[Mapping[str, str]],
        timeout: float,
        max_retries: int,
    ) -> None:
        if not base_url:
            raise NotifyKitError("base_url is required")
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.dev_identity = dev_identity
        self.extra_headers = dict(headers or {})
        self.timeout = timeout
        self.max_retries = max(0, max_retries)

    @property
    def refreshable(self) -> bool:
        """Whether a rejected token can be replaced by asking again."""
        return callable(self.token)

    def url(self, path: str) -> str:
        return self.base_url + path

    def headers(self, token: Optional[str], defaults: Mapping[str, str]) -> dict[str, str]:
        """Defaults, the caller's headers, then credentials."""
        headers = {**defaults, **self.extra_headers}
        if token:
            headers["authorization"] = f"Bearer {token}"
        if self.dev_identity is not None:
            headers["x-notifykit-tenant"] = self.dev_identity.tenant_id
            headers["x-notifykit-user"] = self.dev_identity.user_id
        return headers


def publish_body(
    *,
    tenant_id: str,
    target: Target,
    event_type: str,
    delivery_mode: DeliveryMode,
    idempotency_key: Optional[str],
    payload: Any,
    channels: Optional[Channels] = None,
) -> tuple[bytes, bool]:
    """The request body, and whether it is safe to retry: durable
    notifications always carry an idempotency key (a random one if the
    caller gave none), the same on every attempt."""
    durable = delivery_mode == "durable"
    if idempotency_key is None and durable:
        idempotency_key = str(uuid.uuid4())
    body = encode_publish(
        tenant_id=tenant_id,
        target=target,
        event_type=event_type,
        delivery_mode=delivery_mode,
        idempotency_key=idempotency_key,
        payload=payload,
        channels=channels,
    )
    return body, durable


def inbox_query(before: Optional[str], limit: Optional[int], unread: bool) -> dict[str, str]:
    query: dict[str, str] = {}
    if before is not None:
        query["before"] = before
    if limit is not None:
        query["limit"] = str(limit)
    if unread:
        query["unread"] = "true"
    return query


def mark_read_path(id: str) -> str:
    return f"/v1/inbox/{quote(id, safe='')}/read"


def device_body(platform: str, token: str) -> bytes:
    return json.dumps({"platform": platform, "token": token}).encode()


def device_path(platform: str, token: str) -> str:
    return f"/v1/devices/{quote(platform, safe='')}/{quote(token, safe='')}"


def report_path(notification_id: str) -> str:
    return f"/v1/notifications/{quote(notification_id, safe='')}/deliveries"


def webhook_path(id: Optional[str] = None, action: Optional[str] = None) -> str:
    path = "/v1/webhooks"
    if id is not None:
        path += f"/{quote(id, safe='')}"
    if action is not None:
        path += f"/{action}"
    return path


def webhook_body(
    *,
    url: Optional[str],
    description: Optional[str],
    event_types: Optional[Sequence[str]],
    enabled: Optional[bool],
) -> bytes:
    """Only the fields given: on creation the server fills in the rest, on
    an update the rest stays as it is."""
    body: dict[str, Any] = {}
    if url is not None:
        body["url"] = url
    if description is not None:
        body["description"] = description
    if event_types is not None:
        body["event_types"] = list(event_types)
    if enabled is not None:
        body["enabled"] = enabled
    return json.dumps(body).encode()


def rotate_body(grace_secs: Optional[int]) -> bytes:
    return json.dumps({} if grace_secs is None else {"grace_secs": grace_secs}).encode()


def read_all_body(through: Optional[str]) -> bytes:
    return json.dumps({} if through is None else {"through": through}).encode()


def safely(callback: Optional[Callable[..., Any]], *args: Any) -> None:
    """A throwing callback must not break the stream; it is logged."""
    if callback is None:
        return
    try:
        callback(*args)
    except Exception:
        logger.exception("NotifyKit subscription callback %r raised", callback)

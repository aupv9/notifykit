"""NotifyKit client: publish notifications, read a user's inbox, and stream
a user's notifications live, from blocking code (:class:`NotifyKit`) or
asyncio (:class:`AsyncNotifyKit`)."""

from ._async_client import (
    AsyncDevices,
    AsyncInbox,
    AsyncNotifyKit,
    AsyncSubscription,
    AsyncTokenProvider,
    AsyncWebhooks,
)
from ._client import Devices, Inbox, NotifyKit, Subscription, TokenProvider, Webhooks
from ._errors import ApiError, NotifyKitConnectionError, NotifyKitError
from ._sse import SseFrame, SseParser
from ._types import (
    Channels,
    DeliveryMode,
    DeliveryReport,
    DeliveryState,
    DeliveryStatus,
    Device,
    DevIdentity,
    EmailMessage,
    InboxItem,
    InboxPage,
    Notification,
    OpenInfo,
    PushMessage,
    Receipt,
    ReconnectInfo,
    Target,
    WebhookEndpoint,
)

__version__ = "0.1.0"

__all__ = [
    "ApiError",
    "AsyncDevices",
    "AsyncInbox",
    "AsyncNotifyKit",
    "AsyncSubscription",
    "AsyncTokenProvider",
    "AsyncWebhooks",
    "Channels",
    "DeliveryMode",
    "DeliveryReport",
    "DeliveryState",
    "DeliveryStatus",
    "DevIdentity",
    "Device",
    "Devices",
    "EmailMessage",
    "Inbox",
    "InboxItem",
    "InboxPage",
    "Notification",
    "NotifyKit",
    "NotifyKitConnectionError",
    "NotifyKitError",
    "OpenInfo",
    "PushMessage",
    "Receipt",
    "ReconnectInfo",
    "SseFrame",
    "SseParser",
    "Subscription",
    "Target",
    "TokenProvider",
    "WebhookEndpoint",
    "Webhooks",
]

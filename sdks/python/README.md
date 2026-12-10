# notifykit (Python)

Python client for a [NotifyKit](../../README.md) server: publish
notifications from a backend, stream a user's notifications live, and read
their inbox. Blocking (`NotifyKit`) and asyncio (`AsyncNotifyKit`) clients
with the same API. Python ≥ 3.10; the only dependency is `httpx`.

```sh
pip install notifykit
```

## Publish

```python
from notifykit import NotifyKit, Target

notify = NotifyKit(
    "https://notify.example.com",
    token=os.environ["NOTIFYKIT_SERVICE_TOKEN"],  # scope notifykit:publish
)

receipt = notify.publish(
    tenant_id="acme",
    target=Target.user("alice"),  # or Target.users([...]), Target.broadcast()
    event_type="ORDER_COMPLETED",
    delivery_mode="durable",
    idempotency_key="order-SO123-completed",
    payload={"order_id": "SO123"},
)
# Receipt(id='…', cursor='…', duplicate=False)
```

`delivery_mode` defaults to `"ephemeral"`: delivered to whoever is
connected, never stored. `"durable"` notifications are stored before
`publish` returns, replayed to clients that reconnect, and kept in each
recipient's inbox.

The asyncio client is the same with `await`:

```python
from notifykit import AsyncNotifyKit

async with AsyncNotifyKit("https://notify.example.com", token=token) as notify:
    await notify.publish(tenant_id="acme", target=Target.broadcast(), event_type="MAINTENANCE")
```

## Stream

A subscription is an iterator of `Notification`s (`id`, `cursor`, `type`,
`created_at` as an aware `datetime`, `payload` as decoded JSON):

```python
notify = NotifyKit("https://notify.example.com", token=lambda force_refresh: auth.user_token(force_refresh))

with notify.subscribe(
    cursor=load_saved_cursor(),           # resume where the last run stopped
    on_open=lambda info: ...,             # info.position, info.resumed_from
    on_reconnecting=lambda info: ...,     # info.attempt, info.delay (s), info.error
    on_close=lambda error: ...,           # None after close(); else why it gave up
) as subscription:
    for notification in subscription:
        show(notification.type, notification.payload)
        save_cursor(subscription.cursor)
```

```python
async with notify.subscribe() as subscription:      # AsyncNotifyKit
    async for notification in subscription:
        ...
```

The subscription keeps itself connected:

* **Resumes without gaps or repeats.** It tracks the cursor of the last
  durable notification (or the stream's starting position, so even a drop
  before the first notification loses nothing) and reconnects with it.
  Durable notifications missed meanwhile are replayed first. Ephemeral ones
  sent while disconnected are lost; that is what ephemeral means.
* **Reconnects with backoff.** The first retry waits the delay the server
  suggests (1–5 s by default, randomised so clients dropped together don't
  return together), then doubles up to `max_delay` (30 s).
* **Notices dead connections.** The server sends a heartbeat every 15 s;
  with nothing for `idle_timeout` (45 s) the connection is replaced.
* **Renews credentials.** When the token expires the server ends the stream;
  the subscription asks the token function for a fresh one
  (`force_refresh=True`) and reconnects at once. A token rejected twice in a
  row ends the subscription: `on_close` gets the `ApiError` (401) and the
  iteration raises it.
* **Rejected cursors.** If the server doesn't recognise the cursor, the
  subscription starts from now and `on_open` reports `resumed_from=None`:
  notifications may have been missed, so reload the inbox.

It connects on the first iteration. Callbacks run in the iterating thread
(task), in order; a callback that raises is logged (logger `notifykit`) and
the stream goes on. `close()` is safe from any thread, and from any task for
the async one: a blocked iteration ends at once, and nothing is delivered
after `close()` returns. Leaving the `with` block, or `aclose()`, also
releases the connection.

## Inbox

```python
page = notify.inbox.list(limit=20, unread=True)
for item in page.items:
    print(item.type, item.read)
older = notify.inbox.list(before=page.next_before)

notify.inbox.unread_count()                 # 3
notify.inbox.mark_read(item.id)             # ApiError 404 if it isn't in this inbox
notify.inbox.mark_all_read()                # returns the cursor it marked through
notify.inbox.mark_all_read(through=item.cursor)
```

## External delivery

Durable notifications can also go out as a push to the recipients' devices
and as email. Webhooks configured on the server need nothing here; tenants
can also manage their own ([below](#webhook-endpoints)).

```python
from notifykit import Channels, EmailMessage, PushMessage

notify.publish(
    tenant_id="acme",
    target=Target.user("alice"),
    event_type="ORDER_COMPLETED",
    delivery_mode="durable",  # channels need a stored notification
    payload={"order_id": "SO123"},
    channels=Channels(
        push=PushMessage(title="Order completed", body="SO123 is on its way", data={"order_id": "SO123"}),
        email=EmailMessage(to=["alice@example.com"], subject="Order SO123 completed", text="It's on its way."),
    ),
)
```

A channel the server doesn't have is `ApiError` 422 `channel_unavailable`.

Devices, with the user's token (what a mobile app calls after getting its
FCM or APNs token):

```python
user.devices.register("fcm", fcm_token)     # again is harmless; moves it from another user
user.devices.list()                         # [Device(platform, token, registered_at)], oldest first
user.devices.unregister("fcm", fcm_token)   # False if it wasn't registered
```

What became of the deliveries, with the service token (same tenant scope as
publishing); `None` for an unknown notification:

```python
report = notify.delivery_report("acme", receipt.id)
for delivery in report.deliveries:   # channel, destination, state, attempts, last_error, ...
    print(delivery.channel, delivery.destination, delivery.state)
```

`state` is `pending` (with `next_attempt_at`), `delivered` or `failed`
(with `last_error`); push tokens come back masked. `AsyncNotifyKit` has the
same methods to `await`.

### Webhook endpoints

Tenants can register their own webhooks (the server needs
`channels.tenant_webhooks.enabled`), with a service token for the tenant:

```python
endpoint = notify.webhooks.create(
    "acme", url="https://hooks.example.com/notifykit", event_types=["ORDER_*"]
)
save_secret(endpoint.secret)  # whsec_…: returned only here and by rotate_secret

notify.webhooks.list("acme")                                 # oldest first, no secrets
notify.webhooks.get("acme", endpoint.id)                     # None if it's gone
notify.webhooks.update("acme", endpoint.id, enabled=False)   # only the fields given
rotated = notify.webhooks.rotate_secret("acme", endpoint.id, grace_secs=3600)
notify.webhooks.delete("acme", endpoint.id)                  # False if it was gone
```

Matching durable notifications are POSTed to the endpoint, signed per
Standard Webhooks; verify them with any Standard Webhooks library and the
secret. After a rotation the old secret keeps signing too for `grace_secs`
(default a day). A URL or filter the server refuses is `ApiError` 422
`invalid_endpoint`; too many endpoints, 409 `limit_reached`. `create` and
`rotate_secret` aren't retried, since a repeat would make a second endpoint
or secret.

## Errors and retries

| Error | When |
|---|---|
| `ApiError` | The server answered with an error: `status`, `code` (`invalid_notification`, `forbidden_tenant`, `unauthorized`, `not_found`, …), `message`, `retryable`. |
| `NotifyKitConnectionError` | No answer: network failure or timeout (`timeout`, default 10 s). Named so it doesn't shadow the builtin `ConnectionError`. |
| `NotifyKitError` | Base class of both; also a malformed answer. |

Requests that are safe to repeat are retried up to `max_retries` (2) times
on `NotifyKitConnectionError`, 408, 429 and 5xx, with exponential backoff or
the server's `Retry-After`: inbox calls, and durable publishes. A durable
publish without an `idempotency_key` gets a random one, so a retry after a
lost answer can't deliver it twice (the retry may then report
`duplicate=True`). Ephemeral publishes are never retried. A 401 with a token
function asks it once more with `force_refresh=True` before giving up.
Cancelling an async call (`asyncio.CancelledError`) is never retried.

## Authentication

* **JWT mode:** pass `token`: a string, or a function
  `(force_refresh: bool) -> str` called before every request and
  connection (so it should return a cached token while valid). With
  `AsyncNotifyKit` it may be `async`. Publishing needs a service token with
  scope `notifykit:publish` (its tenant) or `notifykit:publish:any-tenant`;
  streams and inboxes need the user's token.
* **Dev mode** (local development only):
  `dev_identity=DevIdentity(tenant_id="acme", user_id="alice")`.

The token is sent as `Authorization: Bearer`, never in the URL. Other
options: `headers` (sent with every request), `timeout`, `max_retries`, and
`http_client` to bring your own `httpx.Client` / `httpx.AsyncClient`
(proxies, TLS settings; not closed by the SDK).

## Development

```sh
python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/pytest -q                                            # unit tests (conformance skipped)
python3 ../harness/run.py -- .venv/bin/pytest -q               # + conformance, against real servers
```

The harness builds and starts the servers (`--no-build` to skip
`cargo build`). The conformance scenarios are the list in
[`../README.md`](../README.md), shared by every SDK, and run for both the
blocking and the asyncio client.

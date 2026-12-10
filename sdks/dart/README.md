# notifykit (Dart / Flutter)

Dart client for a [NotifyKit](../../README.md) server: publish notifications
from a backend, and keep a user's notifications streaming live and read
their inbox in a Flutter app (Android, iOS, desktop, web) or any Dart
program. Pure Dart; depends on `http` and `web_socket_channel`.

```yaml
dependencies:
  notifykit: ^0.1.0
```

## Publish (backend)

```dart
import 'package:notifykit/notifykit.dart';

final notify = NotifyKit(
  baseUrl: 'https://notify.example.com',
  token: Platform.environment['NOTIFYKIT_SERVICE_TOKEN'], // scope notifykit:publish
);

final receipt = await notify.publish(PublishRequest(
  tenantId: 'acme',
  target: Target.user('alice'), // or Target.users([...]), Target.broadcast()
  eventType: 'ORDER_COMPLETED',
  deliveryMode: DeliveryMode.durable,
  idempotencyKey: 'order-SO123-completed',
  payload: {'orderId': 'SO123'},
));
// Receipt(id: …, cursor: …, duplicate: false)
```

`deliveryMode` defaults to `ephemeral`: delivered to whoever is connected,
never stored. `durable` notifications are stored before `publish` returns,
replayed to clients that reconnect, and kept in each recipient's inbox.

## Stream (Flutter)

```dart
final notify = NotifyKit(
  baseUrl: 'https://notify.example.com',
  // The user's token. Called before every connection and before it expires.
  tokenProvider: ({required forceRefresh}) async =>
      (await auth.currentUser!.getIdToken(forceRefresh))!,
);

class _InboxBadgeState extends State<InboxBadge> {
  late final Subscription _subscription;
  NotifyKitNotification? _latest;

  @override
  void initState() {
    super.initState();
    _subscription = notify.subscribe(
      cursor: prefs.getString('notifykit.cursor'),
      onOpen: (info) {
        // No resumedFrom although a cursor was saved: the server didn't
        // recognise it, and notifications may have been missed.
        if (info.resumedFrom == null) _reloadInbox();
      },
    );
    _subscription.notifications.listen(
      (notification) {
        prefs.setString('notifykit.cursor', _subscription.cursor!);
        setState(() => _latest = notification);
      },
      onError: (Object error) => _signOut(), // the token was refused for good
    );
  }

  @override
  void dispose() {
    _subscription.close();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) => NotificationBell(latest: _latest);
}
```

The received type is `NotifyKitNotification`, so it doesn't clash with
Flutter's `Notification`. `notifications` is a single-subscription stream:
listen once. It ends when the subscription closes; an error that closed it
(a token rejected twice, 403, …) arrives first as an error event, and in
`onClose`.

The subscription keeps itself connected:

* **Resumes without gaps or repeats.** It tracks the cursor of the last
  durable notification (or the stream's starting position, so even a drop
  before the first notification loses nothing) and reconnects with it.
  Durable notifications missed meanwhile are replayed first. Ephemeral ones
  sent while disconnected are lost; that is what ephemeral means.
* **Reconnects with backoff:** from `initialDelay` (1 s), doubling up to
  `maxDelay` (30 s), randomised so clients dropped together don't return
  together. `onReconnecting` reports each attempt and why.
* **Notices dead connections.** It sends a ping every `pingInterval` (15 s,
  and at least three per idle timeout); with nothing received for
  `idleTimeout` (45 s) the connection is replaced. Mobile networks drop
  connections without telling either end.
* **Renews credentials without reconnecting.** Before the token expires (at
  `exp − min(60 s, lifetime / 2)`, read from the JWT) it asks the
  `tokenProvider` for a token that expires later (again with
  `forceRefresh: true` if the first one doesn't) and sends it over the open
  socket. If that fails, the server closes the socket at expiry and the
  subscription reconnects at once with a fresh token. A token rejected twice
  in a row ends the subscription with the `ApiException` (401).

`subscription.cursor` is the position to save if you want to resume after
the app restarts.

## Inbox

```dart
final page = await notify.inbox.list(limit: 20, unread: true);
for (final item in page.items) print('${item.type} ${item.read}');
final older = await notify.inbox.list(before: page.nextBefore);

await notify.inbox.unreadCount();        // 3
await notify.inbox.markRead(item.id);    // ApiException 404 if it isn't in this inbox
await notify.inbox.markAllRead();        // returns the cursor it marked through
await notify.inbox.markAllRead(through: item.cursor);
```

## External delivery

Durable notifications can also go out by push and email. Webhooks are
configured on the server, or registered by tenants themselves
([below](#webhook-endpoints)).

```dart
// Backend: ask for a push to the recipients' devices and an email.
final receipt = await notify.publish(PublishRequest(
  tenantId: 'acme',
  target: Target.user('alice'),
  eventType: 'ORDER_COMPLETED',
  deliveryMode: DeliveryMode.durable, // channels need durable
  channels: const Channels(
    push: PushMessage(title: 'Order completed', body: 'SO123 is on its way',
        data: {'order_id': 'SO123'}),
    email: EmailMessage(to: ['alice@example.com'], subject: 'Order completed',
        html: '<p>SO123 is on its way.</p>'),
  ),
));

// Later: what became of it (null if the tenant has no such notification).
final report = await notify.deliveryReport(tenantId: 'acme', notificationId: receipt.id);
for (final d in report!.deliveries) {
  print('${d.channel} ${d.destination}: ${d.state.name} after ${d.attempts} attempt(s)');
}
```

```dart
// The Flutter app, with the user's token: register the token FCM or APNs
// hands you (again whenever it changes), and drop it on sign-out.
await notify.devices.register(platform: 'fcm', token: fcmToken);
await notify.devices.unregister(platform: 'fcm', token: fcmToken); // false if it wasn't registered
final devices = await notify.devices.list(); // oldest first
```

A server without the requested channel answers `ApiException` 422
`channel_unavailable`; one without any channel answers device calls with 501
`not_enabled`. Push tokens come back masked in delivery reports.

### Webhook endpoints

With a service token, a tenant manages its own webhook endpoints (the
server needs `channels.tenant_webhooks.enabled`). Durable notifications
whose type matches `eventTypes` are POSTed to them, signed per Standard
Webhooks with the endpoint's secret.

```dart
final endpoint = await notify.webhooks.create(
  tenantId: 'acme',
  url: 'https://hooks.example.com/notifykit',
  eventTypes: ['ORDER_*'], // empty: every type
);
saveSecret(endpoint.secret!); // whsec_…: shown only now and on rotation

await notify.webhooks.list(tenantId: 'acme'); // no secrets
await notify.webhooks.get(tenantId: 'acme', id: endpoint.id); // null if gone
await notify.webhooks.update(tenantId: 'acme', id: endpoint.id, enabled: false);
final rotated = await notify.webhooks.rotateSecret(
    tenantId: 'acme', id: endpoint.id, grace: const Duration(hours: 1));
await notify.webhooks.delete(tenantId: 'acme', id: endpoint.id); // false if gone
```

The server refuses URLs its policy doesn't allow (`ApiException` 422
`invalid_endpoint`: plain HTTP or private addresses by default) and more
endpoints than its limit (409 `limit_reached`). `create` and `rotateSecret`
aren't retried, since a repeat would create a second endpoint or secret;
the other calls are. During the rotation's grace period, deliveries carry a
signature for each secret.

## Errors and retries

| Exception | When |
|---|---|
| `ApiException` | The server answered with an error: `status`, `code` (`invalid_notification`, `forbidden_tenant`, `unauthorized`, `not_found`, …), `message`. |
| `ConnectionException` | No answer: network failure or timeout (`timeout`, default 10 s). |
| `NotifyKitException` | Base class of both; also a malformed answer. |

Requests that are safe to repeat are retried up to `maxRetries` (2) times on
`ConnectionException`, 408, 429 and 5xx, with exponential backoff or the
server's `Retry-After`: inbox calls, and durable publishes. A durable publish
without an `idempotencyKey` gets a random one, so a retry after a lost answer
can't deliver it twice (the retry may then report `duplicate: true`).
Ephemeral publishes are never retried. A 401 with a `tokenProvider` asks it
once more with `forceRefresh: true` before giving up. Completing a request's
`abortTrigger` cancels it with `http.RequestAbortedException`.

## Authentication

* **JWT mode:** pass `token` or `tokenProvider`. Publishing needs a service
  token with scope `notifykit:publish` (its tenant) or
  `notifykit:publish:any-tenant`; streams and inboxes need the user's token.
* **Dev mode** (local development only):
  `devIdentity: DevIdentity(tenantId: 'acme', userId: 'alice')`.

On Android, iOS and desktop, stream credentials travel as headers. In
browsers a WebSocket can't carry headers, so the token goes in the URL as
`?access_token=` (`auth.query_token`, on by default): keep user tokens
short-lived.

## Flutter web

* The page's origin must be allowed by the server, for both the REST calls
  and the WebSocket:

  ```toml
  [cors]
  allowed_origins = ["https://app.example.com"]
  ```

* Browsers don't say why a WebSocket handshake failed. When one fails, the
  subscription asks the server over HTTP with the same credentials and
  cursor (`GET /v1/inbox?limit=1&before=<cursor>`) to tell a rejected token
  (401 → refresh once, then close) or a rejected cursor (start over) from a
  passing failure (back off and retry).
* `package:http`'s browser client buffers responses, which is why streams
  use the WebSocket endpoint rather than Server-Sent Events.

## Development

```sh
dart pub get
dart test                                   # unit tests; conformance skipped
python3 ../harness/run.py -- dart test      # everything, against real servers
CHROME=/path/to/chrome python3 ../harness/run.py -- dart test test/browser_test.dart
dart analyze && dart format --set-exit-if-changed .
```

The conformance suite is the scenario list in [`../README.md`](../README.md),
shared by every SDK. Stream scenarios run twice on the VM: through `dart:io`
(what apps on Android, iOS and desktop use) and through
`web_socket_channel` with credentials in the query and the HTTP probe (what
browsers use). `test/browser_test.dart` then runs the web connector in a
real browser: it compiles `test/browser/smoke.dart` to JavaScript, serves it
from another origin than the servers, and checks live delivery, resuming,
a rejected cursor found by the probe, and in-band renewal keeping a single
socket. Any Chromium works, including Playwright's `chrome-headless-shell`;
without `CHROME` it is skipped.

# notifykit-client (Java)

Java client for a [NotifyKit](../../README.md) server: publish notifications
from a backend, read a user's inbox, and stream a user's notifications live.
JDK 17+, **no dependencies**: HTTP is `java.net.http.HttpClient`, and JSON is
read and written by a small built-in codec, so the client works next to
Jackson 2, Jackson 3, Gson or nothing at all.

```xml
<dependency>
  <groupId>io.notifykit</groupId>
  <artifactId>notifykit-client</artifactId>
  <version>0.1.0</version>
</dependency>
```

## Publish (backend)

```java
import io.notifykit.client.*;

NotifyKit notify = NotifyKit.builder()
    .baseUrl("https://notify.example.com")
    .token(System.getenv("NOTIFYKIT_SERVICE_TOKEN")) // scope notifykit:publish
    .build();

Receipt receipt = notify.publish(PublishRequest.builder()
    .tenantId("acme")
    .target(Target.user("alice")) // or Target.users(...), Target.broadcast()
    .eventType("ORDER_COMPLETED")
    .durable()
    .idempotencyKey("order-SO123-completed")
    .payload(Map.of("orderId", "SO123"))
    .build());
// receipt.id(), receipt.cursor() (durable only), receipt.duplicate()
```

`payload(...)` takes `Map`, `List`, arrays, `String`, `Number`, `Boolean` and
`null`, nested freely. For your own types, serialize them with your JSON
library and pass the text: `.payloadJson(mapper.writeValueAsString(order))`.

The delivery mode defaults to ephemeral: delivered to whoever is connected,
never stored. `durable()` notifications are stored before `publish` returns,
replayed to clients that reconnect, and kept in each recipient's inbox.

`NotifyKit` is thread-safe; share one per server. Calls block the calling
thread; interrupting it abandons the request with a `CancellationException`
(the interrupt status is kept).

## Stream

```java
NotifyKit notify = NotifyKit.builder()
    .baseUrl("https://notify.example.com")
    .tokenProvider(forceRefresh -> auth.accessToken(forceRefresh)) // the user's token
    .build();

Subscription subscription = notify.subscribe(
    SubscribeOptions.builder().cursor(savedCursor).build(), // null: start now
    new SubscriptionListener() {
        @Override public void onNotification(Notification n) {
            show(n.type(), n.payloadJson()); // bind payloadJson() with your JSON library, or use n.payload()
            n.cursor().ifPresent(store::saveCursor); // durable notifications carry one
        }
        @Override public void onOpen(OpenInfo info) {
            // resumedFrom() empty although you passed a cursor: the server didn't recognise
            // it, and notifications may have been missed. Reload the inbox.
        }
        @Override public void onReconnecting(ReconnectInfo info) {}
        @Override public void onClose(NotifyKitException error) {} // null after close()
    });

// later
subscription.close();
```

`subscription.cursor()` is the position to save for a later subscription;
it is set from the stream's starting position too, before any notification.
`SubscriptionListener` has one abstract method, so
`notify.subscribe(n -> handle(n))` works too.

The subscription reads on a daemon thread of its own and calls the listener
there, in order, one call at a time. A listener that throws doesn't stop the
stream; the exception goes to the thread's uncaught exception handler.
`close()` can be called from any thread, the listener included, and returns
once no callback is running; none starts after it.

It keeps itself connected:

* **Resumes without gaps or repeats.** It tracks the cursor of the last
  durable notification (or the stream's starting position, so even a drop
  before the first notification loses nothing) and reconnects with it.
  Durable notifications missed meanwhile are replayed first. Ephemeral ones
  sent while disconnected are lost; that is what ephemeral means.
* **Reconnects with backoff.** The first retry waits the delay the server
  suggests (1–5 s by default, randomised so clients dropped together don't
  return together), then doubles up to 30 s.
* **Notices dead connections.** The server sends a heartbeat every 15 s; with
  nothing for `idleTimeout` (45 s) the connection is replaced. The body is
  read through a queue with a timeout, so a silent connection can't block
  the thread forever.
* **Renews credentials.** When the token expires the server ends the stream;
  the subscription asks the token provider for a fresh one
  (`forceRefresh = true`) and reconnects at once. A token rejected twice in a
  row ends the subscription with the `ApiException` (401) in `onClose`.

## Inbox

```java
InboxPage page = notify.inbox().list(ListOptions.builder().limit(20).unread(true).build());
for (InboxItem item : page.items()) System.out.println(item.type() + " " + item.read());
page.nextBefore().ifPresent(before ->
    notify.inbox().list(ListOptions.builder().before(before).build()));

notify.inbox().unreadCount();          // 3
notify.inbox().markRead(item.id());    // ApiException 404 if it isn't in this inbox
notify.inbox().markAllRead();          // returns the cursor it marked through
notify.inbox().markAllRead(item.cursor().orElseThrow());
```

## External delivery

Durable notifications can also go out as a push to the recipients' devices
and as email. Webhooks configured on the server need nothing here; tenants
can also manage their own ([below](#webhook-endpoints)).

```java
notify.publish(PublishRequest.builder()
    .tenantId("acme")
    .target(Target.user("alice"))
    .eventType("ORDER_COMPLETED")
    .durable()                                   // channels need a stored notification
    .payload(Map.of("orderId", "SO123"))
    .channels(Channels.ofPush(new PushMessage("Order completed", "SO123 is on its way",
                    Map.of("orderId", "SO123")))
            .withEmail(EmailMessage.builder()
                    .to("alice@example.com")
                    .subject("Order SO123 completed")
                    .text("It's on its way.")
                    .build()))
    .build());
```

A channel the server doesn't have is `ApiException` 422 `channel_unavailable`.

Devices, with the user's token:

```java
user.devices().register("fcm", fcmToken);    // again is harmless; moves it from another user
user.devices().list();                        // List<Device(platform, token, registeredAt)>, oldest first
user.devices().unregister("fcm", fcmToken);   // false if it wasn't registered
```

What became of the deliveries, with the service token (same tenant scope as
publishing); empty for an unknown notification:

```java
notify.deliveryReport("acme", receipt.id()).ifPresent(report -> {
    for (DeliveryStatus delivery : report.deliveries()) {
        System.out.println(delivery.channel() + " " + delivery.destination() + " " + delivery.state());
    }
});
```

`state()` is `PENDING` (with `nextAttemptAt()`), `DELIVERED` or `FAILED`
(with `lastError()`); push tokens come back masked.

### Webhook endpoints

Tenants can register their own webhooks (the server needs
`channels.tenant_webhooks.enabled`), with a service token for the tenant:

```java
Webhooks webhooks = notify.webhooks();
WebhookEndpoint endpoint = webhooks.create("acme", WebhookEndpointCreate.builder()
        .url("https://hooks.example.com/notifykit")
        .eventTypes("ORDER_*")
        .build());
saveSecret(endpoint.secret().orElseThrow());  // whsec_…: returned only here and by rotateSecret

webhooks.list("acme");                          // oldest first, no secrets
webhooks.get("acme", endpoint.id());            // Optional.empty() if it's gone
webhooks.update("acme", endpoint.id(), WebhookEndpointUpdate.builder().enabled(false).build());
webhooks.rotateSecret("acme", endpoint.id(), Duration.ofHours(1));   // the new secret
webhooks.delete("acme", endpoint.id());         // false if it was gone
```

Matching durable notifications are POSTed to the endpoint, signed per
Standard Webhooks; verify them with any Standard Webhooks library and the
secret. After a rotation the old secret keeps signing too for the grace
period (default a day). A URL or filter the server refuses is `ApiException`
422 `invalid_endpoint`; too many endpoints, 409 `limit_reached`. `create` and
`rotateSecret` aren't retried, since a repeat would make a second endpoint or
secret. `WebhookEndpoint.toString()` leaves the secret out.

## Errors and retries

All exceptions are unchecked.

| Exception | When |
|---|---|
| `ApiException` | The server answered with an error: `status()`, `code()` (`invalid_notification`, `forbidden_tenant`, `unauthorized`, `not_found`, …), `detail()`. |
| `ConnectionException` | No answer: network failure or timeout (`timeout`, default 10 s). |
| `NotifyKitException` | Base class of both; also a malformed answer. |

Requests that are safe to repeat are retried up to `maxRetries` (2) times on
`ConnectionException`, 408, 429 and 5xx, with exponential backoff or the
server's `Retry-After`: inbox calls, and durable publishes. A durable publish
without an idempotency key gets a random one, so a retry after a lost answer
can't deliver it twice (the retry may then report `duplicate() == true`).
Ephemeral publishes are never retried. A 401 with a token provider asks it
once more with `forceRefresh` before giving up.

## Authentication

* **JWT mode:** `token(...)` (static) or `tokenProvider(...)`. Publishing
  needs a service token with scope `notifykit:publish` (its tenant) or
  `notifykit:publish:any-tenant`; streams and inboxes need the user's token.
  A provider is called before every request and connection, so it should
  return a cached token while valid.
* **Dev mode** (local development only): `devIdentity("acme", "alice")`.

The token is sent as `Authorization: Bearer`, never in the URL.

`httpClient(HttpClient)` replaces the default client (proxy, TLS, executor).

## Development

```sh
mvn test                                   # unit tests; conformance tests are skipped
python3 ../harness/run.py -- mvn test      # everything, against real servers (builds the server)
```

The conformance suite (`ConformanceTest`) is the scenario list in
[`../README.md`](../README.md), shared by every SDK.

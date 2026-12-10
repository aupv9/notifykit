# @notifykit/client

TypeScript client for a [NotifyKit](../../README.md) server: publish
notifications from a backend, and stream a user's notifications live and read
their inbox from a browser or anywhere else. No dependencies; runs on
browsers, Node ≥ 20, Deno and Bun (anything with `fetch` and streaming
response bodies).

```sh
npm install @notifykit/client
```

## Publish (backend)

```ts
import { NotifyKit, Target } from "@notifykit/client";

const notify = new NotifyKit({
  baseUrl: "https://notify.example.com",
  token: process.env.NOTIFYKIT_SERVICE_TOKEN, // scope notifykit:publish
});

const receipt = await notify.publish({
  tenantId: "acme",
  target: Target.user("alice"), // or Target.users([...]), Target.broadcast()
  eventType: "ORDER_COMPLETED",
  deliveryMode: "durable",
  idempotencyKey: "order-SO123-completed",
  payload: { orderId: "SO123" },
});
// { id: "…", cursor: "…", duplicate: false }
```

`deliveryMode` defaults to `ephemeral`: delivered to whoever is connected,
never stored. `durable` notifications are stored before `publish` returns,
replayed to clients that reconnect, and kept in each recipient's inbox.

## Stream (browser or any client)

```ts
const notify = new NotifyKit({
  baseUrl: "https://notify.example.com",
  token: ({ forceRefresh }) => auth.getAccessToken({ forceRefresh }), // the user's token
});

const subscription = notify.subscribe({
  cursor: localStorage.getItem("notifykit.cursor") ?? undefined,
  onNotification(notification) {
    show(notification.type, notification.payload);
    localStorage.setItem("notifykit.cursor", subscription.cursor ?? "");
  },
  onOpen({ resumedFrom }) {
    // No resumedFrom although you passed a cursor: the server didn't
    // recognise it, and notifications may have been missed. Reload the inbox.
  },
  onReconnecting({ attempt, delayMs, error }) {},
  onClose(error) {}, // after close(), or an error reconnecting can't fix
});

// later
subscription.close();
```

The subscription keeps itself connected:

* **Resumes without gaps or repeats.** It tracks the cursor of the last
  durable notification (or the stream's starting position, so even a drop
  before the first notification loses nothing) and reconnects with it.
  Durable notifications missed meanwhile are replayed first. Ephemeral ones
  sent while disconnected are lost; that is what ephemeral means.
* **Reconnects with backoff.** The first retry waits the delay the server
  suggests (1–5 s by default, randomised so clients dropped together don't
  return together), then doubles up to 30 s.
* **Notices dead connections.** The server sends a heartbeat every 15 s; with
  nothing for `idleTimeoutMs` (45 s) the connection is replaced.
* **Renews credentials.** When the token expires the server ends the stream;
  the subscription asks the token function for a fresh one
  (`forceRefresh: true`) and reconnects at once. A token rejected twice in a
  row ends the subscription with the `ApiError` (401) in `onClose`.

`subscription.cursor` is the position to save if you want to resume in a
later page load.

## Inbox

```ts
const page = await notify.inbox.list({ limit: 20, unread: true });
for (const item of page.items) console.log(item.type, item.read);
const older = await notify.inbox.list({ before: page.nextBefore });

await notify.inbox.unreadCount();          // 3
await notify.inbox.markRead(item.id);      // ApiError 404 if it isn't in this inbox
await notify.inbox.markAllRead();          // returns the cursor it marked through
await notify.inbox.markAllRead({ through: item.cursor });
```

## External delivery

Durable notifications can also go out as a push and an email. Webhooks are
configured on the server and receive matching notifications by themselves.

```ts
const receipt = await notify.publish({
  tenantId: "acme",
  target: Target.user("alice"),
  eventType: "ORDER_COMPLETED",
  deliveryMode: "durable", // required for channels
  payload: { orderId: "SO123" },
  channels: {
    push: { title: "Order completed", body: "SO123 is on its way", data: { orderId: "SO123" } },
    email: { to: ["alice@example.com"], subject: "Order completed", text: "SO123 is on its way." },
  },
});

// Later, with the same service token: what happened to it?
const report = await notify.deliveryReport("acme", receipt.id);
// { dispatching: false, deliveries: [{ channel: "push", destination: "fcm:…a1b2c3",
//   recipient: "alice", state: "delivered", attempts: 1, deliveredAt }, …] }
```

Pushes go to every device the recipients registered. Apps register them
with the user's token, whenever the platform hands out a new one:

```ts
await notify.devices.register("fcm", fcmToken); // or "apns"
await notify.devices.list();                      // [{ platform, token, registeredAt }]
await notify.devices.unregister("fcm", fcmToken); // false if it wasn't registered
```

A channel the server doesn't have is refused with `ApiError` 422
`channel_unavailable`; device calls get 501 `not_enabled` on a server
without channels.

### Webhook endpoints

Tenants can register their own webhooks (the server needs
`channels.tenant_webhooks.enabled`), with a service token for the tenant:

```ts
const endpoint = await notify.webhooks.create("acme", {
  url: "https://hooks.example.com/notifykit",
  eventTypes: ["ORDER_*"],
});
saveSecret(endpoint.secret); // whsec_…: shown only now and by rotateSecret

await notify.webhooks.list("acme");                          // no secrets
await notify.webhooks.update("acme", endpoint.id, { enabled: false });
const rotated = await notify.webhooks.rotateSecret("acme", endpoint.id, { graceSecs: 3600 });
await notify.webhooks.delete("acme", endpoint.id);           // false if it was gone
```

Each delivery is signed per Standard Webhooks; verify it with any Standard
Webhooks library and the secret. After a rotation the old secret keeps
signing too for `graceSecs` (default a day). `create` and `rotateSecret`
aren't retried, since a repeat would make a second endpoint or secret.

## Errors and retries

| Error | When |
|---|---|
| `ApiError` | The server answered with an error: `status`, `code` (`invalid_notification`, `forbidden_tenant`, `unauthorized`, `not_found`, …), `message`. |
| `ConnectionError` | No answer: network failure or timeout (`timeoutMs`, default 10 s). |
| `NotifyKitError` | Base class of both; also a malformed answer. |

Requests that are safe to repeat are retried up to `maxRetries` (2) times on
`ConnectionError`, 408, 429 and 5xx, with exponential backoff or the
server's `Retry-After`: inbox calls, and durable publishes. A durable publish
without an `idempotencyKey` gets a random one, so a retry after a lost answer
can't deliver it twice (the retry may then report `duplicate: true`).
Ephemeral publishes are never retried. A 401 with a token function asks it
once more with `forceRefresh: true` before giving up.

## Authentication

* **JWT mode:** pass `token`. Publishing needs a service token with scope
  `notifykit:publish` (its tenant) or `notifykit:publish:any-tenant`; streams
  and inboxes need the user's token. A function is called before every
  request and connection, so it should return a cached token while valid.
* **Dev mode** (local development only):
  `devIdentity: { tenantId: "acme", userId: "alice" }`.

The token is sent as `Authorization: Bearer`, never in the URL.

## Browsers

A page served from another origin needs the server to allow it:

```toml
[cors]
allowed_origins = ["https://app.example.com"]
```

Streams use `fetch` rather than `EventSource`, which can't send an
`Authorization` header. React Native's `fetch` can't stream response bodies;
pass a streaming `fetch` in `options.fetch` there.

## Development

```sh
npm install
npm test                    # unit tests
npm run test:conformance    # against real servers, via ../harness/run.py (builds the server)
CHROME=/path/to/chrome npm run test:browser   # the built package in a real browser, cross-origin
npm run typecheck && npm run build
```

The browser test serves a page from one origin and talks to the server on
another, so it covers CORS preflights, streaming `fetch` with headers and
resuming. Any Chromium works, including Playwright's `chrome-headless-shell`.

The conformance suite is the scenario list in [`../README.md`](../README.md),
shared by every SDK.

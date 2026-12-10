# NotifyKit SDKs

Clients for `notifykit-server`'s HTTP API, one per language. They publish
notifications (with push and email channels), read a user's inbox, register
push devices, read delivery reports, and keep a live stream of a user's
notifications connected: resuming after the last cursor, backing off,
detecting dead connections and renewing expiring tokens.

| SDK | Package | Live stream over | Runtime dependencies |
|---|---|---|---|
| [TypeScript](typescript/) | `@notifykit/client` | SSE (`fetch`) | none |
| [Go](go/) | `github.com/notifykit/notifykit/sdks/go` | SSE | none |
| [Python](python/) | `notifykit` | SSE | `httpx` |
| [Java](java/) | `io.notifykit:notifykit-client` | SSE | none (JDK 17) |
| [Dart / Flutter](dart/) | `notifykit` | WebSocket | `http`, `web_socket_channel` |

Dart uses the WebSocket endpoint because `package:http` can't stream
response bodies in Flutter web, while WebSockets work on every platform; it
also renews tokens without reconnecting. gRPC users generate a client from
[`notifykit.proto`](../crates/notifykit-grpc/proto/notifykit/v1/notifykit.proto)
instead.

Every SDK passes the same [conformance scenarios](#conformance) against real
servers. For other languages, generate a client from the OpenAPI document,
[`docs/openapi.json`](../docs/openapi.json) (REST only: streams need the
reconnect logic described below).

## The contract

Names follow each language's conventions (`tenantId`, `tenant_id`,
`TenantID`); the behaviour is the same everywhere.

### Client

* **Base URL** without `/v1`, trailing slashes ignored.
* **Credentials**, on every request and stream connection:
  * a static bearer token, or a *token provider* called before every request
    and connection with a `forceRefresh` flag (set after the server rejected
    or expired the previous token). The provider is expected to cache.
  * dev mode only: a claimed identity, sent as `x-notifykit-tenant` and
    `x-notifykit-user` headers (`?tenant=&user=` for WebSockets).
  * extra headers given by the caller.
* **Timeout** per attempt: 10 s by default.

### Requests

| Operation | HTTP | Retried |
|---|---|---|
| publish | `POST /v1/notifications` → `202 {"id","cursor"?,"duplicate"}` | durable only |
| inbox list | `GET /v1/inbox?before=&limit=&unread=true` → `{"items":[…],"next_before"}` | yes |
| unread count | `GET /v1/inbox/unread-count` → `{"unread"}` | yes |
| mark read | `POST /v1/inbox/{id}/read` → `204` (id percent-encoded) | yes |
| mark all read | `POST /v1/inbox/read-all` `{"through"?}` → `{"read_through"}` | yes |

* The publish body is snake_case: `tenant_id`, `target`
  (`{"type":"user","id"}`, `{"type":"users","ids"}`, `{"type":"broadcast"}`),
  `event_type`, `delivery_mode` (default `ephemeral`), `idempotency_key`,
  `payload` (any JSON, `null` when absent).
* **Durable publishes always carry an idempotency key**: the caller's, or a
  random UUIDv4, the same on every attempt. That makes them safe to retry; a
  retry after a lost answer may report `duplicate: true`. **Ephemeral
  publishes are never retried.**
* **Retried** (up to `maxRetries`, default 2): no answer (connection error,
  timeout) and statuses 408, 429, 500, 502, 503, 504. The delay is the
  server's `Retry-After` (capped at 60 s) or exponential from 500 ms to 8 s
  with equal jitter (half fixed, half random). Other 4xx are final.
* **401 with a token provider**: asked again once with `forceRefresh`, then
  the request is repeated (not counted as a retry). Twice in a row is final.
  With a static token, 401 is final.
* **Errors:** an API error carries `status`, `code` (the body's `error`, or
  `http_<status>` when the body isn't NotifyKit's JSON, e.g. a proxy's HTML
  page) and `message`. A connection error means no answer. Both share a base
  type, which alone also reports a malformed answer (a `2xx` whose body
  isn't the expected JSON): final, not retried. A caller's cancellation surfaces as the language's cancellation, not
  retried.
* **Channels** (durable only): the publish body may carry
  `channels: {"push": {"title", "body", "data"?: {string: string}},
  "email": {"to": [...], "subject", "text"?, "html"?, "reply_to"?}}`.
  SDKs model them as types and leave validation to the server (`422
  invalid_notification` for bad content or an ephemeral notification,
  `422 channel_unavailable` for a channel the server doesn't have).
* **Devices** (user token), for push:

  | Operation | HTTP | Result |
  |---|---|---|
  | register(platform, token) | `PUT /v1/devices` `{"platform","token"}` → `204` | nothing; registering again keeps one entry and refreshes its `registered_at` |
  | unregister(platform, token) | `DELETE /v1/devices/{platform}/{token}` (each percent-encoded) | `true` on `204`, `false` on `404` (so a retry after a lost answer is fine) |
  | list() | `GET /v1/devices` → `{"devices": [{"platform","token","registered_at"}]}` | oldest first |

  `platform` is `fcm` or `apns`. `422 invalid_device` for anything else;
  `501 not_enabled` when the server has no channels. All are retried.
* **Delivery report** (service token, same tenant scope as publishing):
  `deliveryReport(tenantId, notificationId)` → `GET
  /v1/notifications/{id}/deliveries?tenant_id=…` →
  `{"dispatching": bool, "deliveries": [{"channel", "destination",
  "recipient"?, "state": "pending"|"delivered"|"failed", "attempts",
  "last_error"?, "next_attempt_at"?, "delivered_at"?}]}`; `404` → null
  (no such durable notification). Push tokens come back masked. Retried.
* **Webhook endpoints** (service token, tenant scope as publishing; the
  server needs `channels.tenant_webhooks.enabled`), under `webhooks`:

  | Operation | HTTP | Result | Retried |
  |---|---|---|---|
  | create(tenantId, {url, description?, eventTypes?, enabled?}) | `POST /v1/webhooks?tenant_id=` → `201` | the endpoint **with its `secret`** | no |
  | list(tenantId) | `GET /v1/webhooks?tenant_id=` → `{"endpoints": [...]}` | endpoints, no secrets | yes |
  | get(tenantId, id) | `GET /v1/webhooks/{id}?tenant_id=` | the endpoint, null on `404` | yes |
  | update(tenantId, id, {url?, description?, eventTypes?, enabled?}) | `PATCH /v1/webhooks/{id}?tenant_id=` | the endpoint, null on `404` | yes |
  | delete(tenantId, id) | `DELETE /v1/webhooks/{id}?tenant_id=` | `true` on `204`, `false` on `404` | yes |
  | rotateSecret(tenantId, id, {graceSecs?}) | `POST /v1/webhooks/{id}/rotate-secret?tenant_id=` | the endpoint with its new `secret`, null on `404` | no |

  An endpoint is `{"id": "wh_…", "url", "description", "event_types",
  "enabled", "created_at", "updated_at", "previous_secret_expires_at"?}`.
  Errors: `422 invalid_endpoint` (a URL or filter the server's policy
  refuses), `409 limit_reached`, `403 forbidden_tenant`. Creating and
  rotating aren't retried: a repeat would create a second endpoint or
  secret.
* A notification as received: `id`, `cursor` (durable only), `type`,
  `created_at` (RFC 3339, microseconds), `payload`. Inbox items add `read`.
  Cursors are opaque strings.

### Live stream (SSE)

`GET /v1/stream` with `Accept: text/event-stream` and, when resuming,
`Last-Event-ID: <cursor>`.

* **Frames.** The first frame is `retry: <ms>` and `id: <position>`, without
  data. Each notification is `event: <type>`, `data: <notification JSON>`,
  and `id: <cursor>` when durable. `:heartbeat` comments arrive every 15 s.
  When credentials expire: `event: notifykit.reauthenticate`, then the stream
  ends. Parse per the WHATWG rules: LF, CRLF or CR line endings, a leading
  BOM, `data` lines joined by `\n`, unknown fields ignored, a frame ending
  without a blank line discarded.
* **Cursor.** Every `id:` field (the position frame and durable
  notifications) becomes the subscription's cursor, which reconnects send as
  `Last-Event-ID`. Ephemeral notifications don't move it. Exposed to the
  caller, who may save it and pass it to a later subscription.
* **Open.** The first frame opens the connection: report `onOpen(position,
  resumedFrom?)` where `resumedFrom` is the cursor sent, if any.
* **What happens next** for each way a connection ends:

  | Outcome | Next |
  |---|---|
  | stream ended, network error, idle timeout, non-SSE `200` | reconnect after backoff |
  | 408, 429, 5xx | reconnect after backoff |
  | `notifykit.reauthenticate` | reconnect at once, token provider with `forceRefresh` |
  | 401 | once: reconnect at once with `forceRefresh`; again (or static token): **close with the error** |
  | 400 `invalid_last_event_id` (malformed, or ahead of the server's store, e.g. after a restore from a backup) | forget the cursor, reconnect at once (`onOpen` then has no `resumedFrom`) |
  | other 4xx | **close with the error** |
  | token provider throws | reconnect after backoff |

  Every reconnect is reported first: `onReconnecting(attempt, delay, error)`,
  `attempt` counting from 1 since the last open.
* **Backoff:** base = the server's last `retry` (default 1 s); delay =
  `min(30 s, base × 2^failures)` with equal jitter, where `failures` counts
  consecutive attempts that never opened (0 again once one opens).
* **Idle timeout** 45 s (three heartbeats): no bytes at all means the
  connection is dead; replace it.
* **Close** is idempotent, stops delivery immediately (nothing is delivered
  after it returns) and reports `onClose()` without an error. Fatal errors
  report `onClose(error)`. `onClose` happens exactly once.
* Callbacks run in order, one at a time. A callback that throws doesn't stop
  the stream (Go: a panic is not recovered, as usual in Go).
* Notifications are handed over one at a time; a caller that reads slowly
  holds up reading rather than growing a buffer, and isn't mistaken for a
  dead connection. The cursor moves past a notification once it is handed
  over.

### Live stream (WebSocket, Dart)

`GET /v1/ws?access_token=<token>&last_event_id=<cursor>` (dev:
`?tenant=&user=`). JSON text frames with an `op`:

* `hello {position}` opens (cursor = position); `notification {data}`
  delivers `data` (cursor = `data.cursor` when present); `reauthenticate`
  is followed by close 4001; `authenticated {expires_at}` answers a renewal;
  `error {code, message}` refuses a client frame; `pong` answers `ping`.
* The client sends `{"op":"ping"}` every 15 s and applies the same idle
  timeout (browsers can't see WebSocket pings).
* **In-band renewal:** read the token's `exp` (JWT payload, unverified), and
  before it, at `exp − min(60 s, lifetime / 2)`, send
  `{"op":"authenticate","token":…}` with a fresh token from the provider
  (asked again with `forceRefresh` if the first answer expires no later).
  The socket stays open. If renewal fails, the server closes with 4001 at
  expiry and the client reconnects.
* Close codes: 4001 → reconnect at once with `forceRefresh`; 4002 →
  reconnect (cursor kept); 1011 and anything else → backoff. Handshake
  failures follow the SSE table when the status is known.

## Conformance

Each SDK runs these against the harness's servers (see below), with a fresh
tenant and user per scenario. Durable unless stated.

| # | Scenario |
|---|---|
| C1 | Publish with an idempotency key returns `{id, cursor, duplicate: false}`; the same key again returns the same id and cursor with `duplicate: true`. |
| C2 | An ephemeral publish has an id and no cursor. |
| C3 | An empty `event_type` is an API error 422 `invalid_notification`. |
| C4 | Subscribed: a durable notification with a rich payload (unicode, quotes, newline, big integer, float, nested list with null) then an ephemeral one to `users` arrive in order, payload equal, `type`, `id` and `cursor` matching the receipt, `created_at` parsed; the ephemeral one has no cursor and leaves the subscription's cursor at the durable one's. |
| C5 | Open, save the cursor (the starting position), close; publish 1; subscribe with it: 1 arrives, `resumedFrom` is the saved cursor; save, close; publish 2, 3; subscribe again: exactly 2, 3. |
| C6 | Through a proxy: receive 1; cut the connection; publish 2; it reconnects (reported as a connection error) with `resumedFrom` = 1's cursor; publish 3; exactly 1, 2, 3 arrive. |
| C7 | Through a proxy, idle timeout 2.5 s: freeze the connection; publish 1; it arrives on a new connection; the reconnect reports the idle timeout. |
| C8 | Subscribing with cursor `not-a-cursor`: a reconnect reports API error 400 `invalid_last_event_id`, then it opens without `resumedFrom`; a notification published next arrives. |
| C9 | `close()` twice: nothing published afterwards is delivered; the close is reported once, without an error. |
| C10 | Inbox: 3 durable and 1 ephemeral published; pages of 2 (newest first, `next_before`), last page without it; unread count 3; mark read (twice) → 2; unread-only list; unknown id → 404 `not_found`; mark all read through the 2nd cursor → returns it, count 1; mark all read → returns a cursor (the store's head: with the memory store, whose cursors are shared by all tenants, possibly another tenant's), count 0. |
| C11 | JWT: a service token for the tenant publishes; another tenant → 403 `forbidden_tenant`; no token → 401 `unauthorized`. |
| C12 | JWT: with a user token provider, a subscription receives what a service publishes, and the inbox lists it. |
| C13 | JWT: tokens valid 2 s. Receive 1; at expiry the client gets a token with `forceRefresh` and reopens with `resumedFrom` = 1's cursor; 2 arrives; exactly 1, 2; the provider saw `false` then `true`. |
| C14 | JWT: a provider returning garbage: the subscription closes with API error 401 after asking twice (`false`, `true`), never opening. |
| C15 | JWT: a request whose first token is rejected succeeds with the `forceRefresh` one. |
| C16 | WebSocket only, through a proxy: tokens valid 3 s; receive 1; renewal happens in-band; after the first token's expiry, 2 arrives on the **same** connection (proxy total = 1) and the provider was asked again. |
| C17 | A durable `WEBHOOK_…` notification: its delivery report soon shows the harness's `sdk-tests` webhook `delivered` after 1 attempt (`dispatching` false), and the harness received it once with a valid signature and the same payload. A durable `ORDER_…` one has no deliveries and isn't dispatching. |
| C18 | Devices: register an `fcm` token containing `:` and an `apns` token; list has both, oldest first; registering the newer one again keeps one entry each (registering refreshes `registered_at`, so it moves a device to the end); unregister → `true`, again → `false`; `sms` → API error 422 `invalid_device`. |
| C19 | `channels.push` on an ephemeral notification → 422 `invalid_notification`; on a durable one → 422 `channel_unavailable` (the harness has no push). |
| C20 | Delivery report of an unknown id → null. JWT: a service token for one tenant reading another's → 403 `forbidden_tenant`. |
| C21 | Webhook endpoints: create one for `WEBHOOK_*` pointing at `<control>/hooks/<unique path>` (it has a `whsec_` secret); register the secret with the harness (`PUT /hook-secrets/<path>`); a durable `WEBHOOK_…` notification is soon reported delivered to the endpoint's id, and the harness got it with a valid signature. list has it without a secret; get returns it; update `enabled: false` returns it disabled; rotateSecret returns a different secret; delete → `true`, again → `false`; get → null. |
| C22 | Creating with `ftp://…` → 422 `invalid_endpoint`. JWT: a service token for one tenant creating for another → 403 `forbidden_tenant`. |

For WebSocket clients, C13 makes the renewal fail (the provider refuses
the in-band call) so the 4001 path is what's tested; C16 covers renewal that
works.

The harness's servers have one webhook endpoint, `sdk-tests`, subscribed to
`WEBHOOK_*` and pointing back at the control endpoint, so external delivery
is enabled (devices work) and `GET /hooks?id=` shows what it received.

Plus unit tests without a server: the stream parser (a NotifyKit stream
split at every position, in every line ending; multi-line data; ignored
fields; unfinished frame), and request semantics against a scripted HTTP
server (durable retried with one generated key; the caller's key kept and
`maxRetries` respected; ephemeral not retried; 422 not retried;
`Retry-After`; a proxy's HTML error → `http_502`; timeout and refused
connection → connection error; cancellation not retried; 401 → one refresh;
static token final; dev identity and custom headers; inbox query string,
decoding and id encoding; the `channels` encoding; device paths
percent-encoded and unregister's 404 → false; delivery report decoding and
404 → null; webhook bodies snake_case, ids percent-encoded, 404s → null or
false, create and rotate not retried on 503).

## Running the tests

[`harness/run.py`](harness/run.py) (Python 3, standard library) builds and
starts two `notifykit-server`s, one in dev auth mode and one in JWT mode,
plus a control endpoint for TCP proxies that cut or freeze connections and
for minting tokens, then runs a command with their addresses in the
environment:

```sh
cd sdks/typescript
python3 ../harness/run.py -- node --test test/conformance.test.ts
```

`--no-build` skips `cargo build`. Each SDK's README has its own command. The servers send heartbeats every
second and suggest 100–200 ms reconnect delays, so drop scenarios take
seconds.

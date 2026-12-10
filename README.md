# NotifyKit

Notification engine in Rust. Embed it as a library in an Axum app, or run
`notifykit-server` and integrate over HTTP from any language.

**Status: Phases 1–5 (5a–5d).** Core engine, SSE, WebSocket and gRPC
gateways, Redis, NATS and Kafka brokers, client SDKs for TypeScript, Go,
Python, Java and Dart/Flutter, external delivery through webhooks, email
and push (FCM, APNs) with retries, a
PostgreSQL store with an ordered outbox relay, a per-user inbox with read
state, retention, and sending inside your own database transaction. Several
nodes deliver durable notifications exactly once and in order. Users and
publishing services authenticate with JWTs (OIDC discovery, JWKS, or a
shared secret). Prometheus metrics cover connections, delivery latency
against the design targets, the relay, Redis, the store and auth;
OpenTelemetry traces follow each notification across nodes. Redis routing is
targeted (nodes only receive their own users' events), and a tenant's
durable writes are group-committed. A load generator, benchmarks, a Docker
image and a Helm chart are included; see [Benchmarks](#benchmarks) and
[Deploying](#deploying).

## Quick start

```sh
cargo run -p notifykit-server          # dev auth, 127.0.0.1:8080 only

# terminal 2: open a stream (dev auth: the client says who it is)
curl -N http://127.0.0.1:8080/v1/stream \
  -H 'x-notifykit-tenant: company-001' -H 'x-notifykit-user: user-123'

# terminal 3: publish
curl -s http://127.0.0.1:8080/v1/notifications -H 'content-type: application/json' -d '{
  "tenant_id": "company-001",
  "target": { "type": "user", "id": "user-123" },
  "event_type": "ORDER_COMPLETED",
  "delivery_mode": "durable",
  "idempotency_key": "order-SO123-completed",
  "payload": { "order_id": "SO123" }
}'
# => {"id":"…","cursor":"…","duplicate":false}
```

The stream receives:

```
event: ORDER_COMPLETED
data: {"id":"…","cursor":"…","type":"ORDER_COMPLETED","created_at":"…","payload":{"order_id":"SO123"}}
id: 1
```

The first frame of every stream is `retry: <ms>` and `id: <cursor>` with
no data: the connection's starting position. Reconnect with
`Last-Event-ID: <id>` (browsers do this automatically) or
`?last_event_id=<id>` to replay durable events you missed, even if you
dropped before receiving any.

Embedded, no HTTP: `cargo run -p notifykit --example embedded`.

## Sending inside your own transaction

With the PostgreSQL store, a notification can be committed atomically with
your business write (the transactional outbox):

```rust
let prepared = notify.prepare(notification)?; // or PreparedNotification::new(n, max_payload)
let mut tx = pool.begin().await?;
sqlx::query("UPDATE orders SET status = 'paid' WHERE id = $1")
    .bind(order_id)
    .execute(&mut *tx)
    .await?;
store.send_in(&mut tx, prepared).await?; // PostgresStore
tx.commit().await?;
```

* Commit: the notification exists and the relay publishes it. The process
  that writes it doesn't need a running engine; any node relays it.
* Rollback: it never existed; nothing is published.
* Retrying with the same idempotency key rolls back only an internal
  savepoint and returns the original receipt; your transaction stays
  usable.
* Only durable notifications are allowed (`SendError::NotDurable`).
* From `send_in` until commit, your transaction holds the tenant's cursor
  lock, so other notifications of that tenant wait. Call it last and commit
  promptly.

## Running several nodes

Several nodes need **both** a broker (live routing: Redis, NATS or Kafka)
and PostgreSQL (shared store):

```sh
docker run -d --name notifykit-redis -p 6379:6379 redis:7-alpine
docker run -d --name notifykit-pg -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:16-alpine

export NOTIFYKIT_BROKER=redis NOTIFYKIT_STORE=postgres \
       NOTIFYKIT_POSTGRES__URL=postgres://postgres:postgres@127.0.0.1:5432/postgres
NOTIFYKIT_LISTEN=127.0.0.1:8080 cargo run -p notifykit-server
NOTIFYKIT_LISTEN=127.0.0.1:8081 cargo run -p notifykit-server
```

A stream opened on `:8080` receives notifications posted to `:8081`, and a
client can resume on either node. Tables are created in their own schema
(`notifykit` by default) on startup. One node at a time is the **relay**
that publishes durable events. If it dies, another takes over within
seconds (`relay = Leading` in the startup log means this node relays).

Redis routing is **targeted** by default: a node subscribes only to the
channels of users and tenants it currently holds streams for, so each node
receives roughly its share of the traffic, not all of it. `redis.routing =
"broadcast"` makes every node receive every event (fewer subscriptions,
more traffic). A user's channel stays subscribed for
`engine.watch_linger_secs` (30) after their last stream closes.

Settings: `[redis]` / `NOTIFYKIT_REDIS__*` (`url`, `channel_prefix`,
`routing`, timeouts, buffer size) and `[postgres]` / `NOTIFYKIT_POSTGRES__*` (`url`,
`schema`, `max_connections`, `statement_timeout_ms`, `migrate`,
`relay_poll_interval_ms`, `max_write_batch`, `max_queued_writes`). URLs are
redacted in logs. Mixing one shared
component with one in-memory one only works for a single replica, and the
server warns about it.

The relay holds a session-level advisory lock, so connect it to PostgreSQL
directly or through a session-mode pooler, not a transaction-mode pgbouncer.

### Splitting by role

Every node does everything by default. Larger deployments can run the same
binary as separate roles, each scaled on its own signal:

| Role | Serves | Scales on |
|---|---|---|
| `api` | `POST /v1/notifications`, inbox, devices, delivery reports, OpenAPI, gRPC `Publish` | requests, CPU |
| `gateway` | `/v1/stream`, `/v1/ws`, gRPC `Subscribe` | open connections (`notifykit_connections_active`) |
| `worker` | the outbox relay, channel deliveries, retention (`/healthz` only) | queue lag (`notifykit_channel_queue_lag_seconds`, `notifykit_relay_lag_seconds`) |

```sh
notifykit-server --role api                  # or: serve --role api
notifykit-server --role gateway
NOTIFYKIT_ROLE=worker notifykit-server       # `role` in the config file works too
notifykit-server --role api,gateway          # roles combine
```

Split roles share everything through the store and the broker, so they
need a shared store (`postgres`) and a shared broker (Redis, NATS or
Kafka), or [registered ones](#other-stores-and-brokers) that are shared;
the server refuses to start otherwise. API nodes only store durable notifications;
workers relay them to gateways and send their webhooks, emails and pushes.
If every worker is down, durable notifications wait in the outbox and
nothing is lost; ephemeral ones still go straight from API nodes to
gateways. A route a role doesn't serve is a `404`; a gRPC call it doesn't
serve is `UNIMPLEMENTED`. `notifykit_node_role{role}` tells them apart in
dashboards. The Helm chart deploys the split with `split.enabled=true`
(see [Deploying](#deploying)).

### Choosing a broker

`NOTIFYKIT_BROKER=redis | nats | kafka`. All three carry the same message
format and give the same delivery guarantees together with PostgreSQL. They
differ in what each node receives and in what an outage costs:

| | Redis | NATS | Kafka |
|---|---|---|---|
| A node receives | its users' events (`targeted`, default) | everything (`broadcast`, default), or its tenants' events (`targeted`) | everything |
| Broker or network outage | events in flight may be lost; reported as a gap, so durable ones are re-read from the store | the same | nothing lost: Kafka keeps them, nodes resume from their offset; events are late |
| Ephemeral events in an outage | may be lost | may be lost | delivered late |
| Settings | `[redis]` | `[nats]` | `[kafka]` |

* **NATS** (`[nats]`: `url` (comma-separated, credentials redacted in logs),
  `subject_prefix`, `routing`, `request_timeout_ms`, `buffer_capacity`,
  `ping_interval_ms`). One subject per tenant, `{prefix}.t.{tenant}`.
  `routing = "targeted"` subscribes a node only to the tenants it holds
  streams for. Use it with a **single NATS server** only. In a NATS
  cluster, interest spreads between servers asynchronously, so a node's
  first stream of a tenant could miss events published on another server
  in that window. Keep the default `broadcast` there.
* **Kafka** (`[kafka]`: `brokers`, `topic` (`notifykit-events`),
  `create_topic`, `partitions` (12) and `replication_factor` (1; use 3)
  when creating, `request_timeout_ms`, `buffer_capacity`,
  `fetch_max_wait_ms`, `tls`, `tls_ca_file`, `sasl_mechanism` (`plain`,
  `scram-sha-256`, `scram-sha-512`), `sasl_username`, `sasl_password`). One
  topic, keyed and partitioned by tenant with Kafka's default partitioner.
  Every node reads every partition from where it joined, without a
  consumer group. Don't add partitions while nodes run: tenants move
  partitions, and nodes resync when they notice. Put `sasl_password` in a
  Secret (`NOTIFYKIT_KAFKA__SASL_PASSWORD`).

### Other stores and brokers

`store` and `broker` are names in the server's backend registry. The
binary registers what NotifyKit ships (stores `memory`, `postgres`;
brokers `memory`, `redis`, `nats`, `kafka`), and an unknown name stops it
with the list of what's available. A team on another stack (MySQL,
MongoDB, DynamoDB, RabbitMQ, Pulsar, …) doesn't fork the server: it
implements `NotificationStore` or `EventBroker` (`notifykit-core`) in its
own crate, and builds its binary from the `notifykit_server` library, which
is the whole server:

```rust
use notifykit_server::{Backends, Scope};

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct MySqlSection {
    url: String,
    max_connections: u32,
}

#[tokio::main]
async fn main() -> Result<(), notifykit_server::RunError> {
    let backends = Backends::builtin().store("mysql", Scope::Shared, |ctx| async move {
        let section: MySqlSection = ctx.section()?; // [mysql], NOTIFYKIT_MYSQL__*
        MySqlStore::connect(&section.url, section.max_connections).await
    });
    notifykit_server::run(backends).await
}
```

```toml
store = "mysql"        # or NOTIFYKIT_STORE=mysql

[mysql]                # or NOTIFYKIT_MYSQL__URL=…
url = "mysql://notify:…@db:3306/notify"
```

Everything else stays the same: the configuration, roles, channels, auth,
metrics, `check-push`, the Helm chart's variables. A factory runs once at
startup; `ctx.section()` reads the backend's own `[<name>]` section (or its
`Default`), `ctx.config()` the whole configuration. Names use `a-z`, `0-9`
and `_`, so variables can address them; registering a name again replaces
it, and `Backends::new()` starts from none. `Server::start` runs the server
without the command line, for embedding and tests
(`apps/notifykit-server/examples/custom_backend.rs`,
`apps/notifykit-server/tests/custom_backend.rs`).

`Scope` says where a backend's state lives: `Scope::Node` in the process
(the in-memory backends), `Scope::Shared` across every node. Split roles
need a shared store and a shared broker, and the server warns when only
one of them is shared.

What a backend must guarantee is written on its traits: per-tenant cursor
order, visibility and idempotency for `NotificationStore`, an exclusive,
ordered relay for `Outbox`, exclusive claims for `DeliveryQueue`, and for
`EventBroker` ordered delivery and reporting gaps instead of losing events
silently. In practice a store needs transactions or conditional writes
(MySQL, SQL Server, CockroachDB, MongoDB, DynamoDB fit; eventually
consistent stores don't), and a broker needs pub/sub to every node and a
way to notice what it missed (RabbitMQ, Pulsar, Google Pub/Sub, SNS with SQS
fit).

`notifykit-testkit` turns those promises into tests, and every built-in
backend runs it. A new backend proves itself the same way:

```rust
// tests/contract.rs of a store crate: one #[tokio::test] per check
notifykit_testkit::store_contract_tests!(MySqlStore::connect(&test_url(), 5).await.unwrap());

// tests/contract.rs of a broker crate: nodes that share one deployment
struct Cluster { url: String }

#[notifykit_testkit::async_trait]
impl notifykit_testkit::BrokerCluster for Cluster {
    type Broker = RabbitBroker;
    async fn node(&self) -> RabbitBroker {
        RabbitBroker::connect(&self.url).await.unwrap()
    }
    // Optional: cut every node's connection, so the gap check runs.
    async fn interrupt(&self) -> bool { /* restart, proxy, kill clients */ true }
}

notifykit_testkit::broker_contract_tests!(Cluster { url: start_rabbitmq().await });
```

| Suite | Checks |
|---|---|
| store (16) | cursors increase per tenant, also with 8 concurrent writers, and a reader never sees a cursor appear below one it has seen; idempotency keys per tenant, one winner among 20 concurrent duplicates; replay sees direct, list and broadcast targets, honours `after` and `limit`; `head`; inbox newest first with paging and unread filter; read marks per user; "read all" capped at the head; retention drops notifications with their keys. If provided: the outbox relays each tenant in cursor order, resumes after a commit, one lease at a time; dispatch is queued by the same write and leased; each claim is a new attempt and a stale completion is ignored; device destinations expand and a token has one owner; tenant webhook endpoints are isolated, capped atomically, updated optimistically |
| broker (5) | patterns between nodes (everything, one tenant but not one sharing its prefix, one key); each tenant's order across its keys, batches included; events arrive intact; `watch` delivers watched keys only; after an interruption the subscription recovers, and lost events are reported as a gap |

Each check uses its own random tenants, so a shared database works. A
module name lets one crate check several configurations
(`broker_contract_tests!(targeted, …)`), as Redis and NATS do for both
routings. Outages beyond `interrupt`, retention by size and decoding foreign
messages stay with each backend's own tests.

## HTTP API

| Method | Path                  | Purpose                                                                 |
|--------|-----------------------|-------------------------------------------------------------------------|
| POST   | `/v1/notifications`   | Accept a notification. `202` + receipt; `422` invalid; `413` too large. |
| GET    | `/v1/stream`          | SSE for the authenticated user. Honours `Last-Event-ID`.                |
| GET    | `/v1/ws`              | The same over a WebSocket (see [WebSocket](#websocket)).               |
| GET    | `/v1/inbox`           | The user's notifications, newest first, with `read`. `?before=&limit=&unread=true` |
| GET    | `/v1/inbox/unread-count` | `{"unread": n}`                                                      |
| POST   | `/v1/inbox/{id}/read` | Mark one read. `204`; `404` if it isn't in this user's inbox. Idempotent. |
| POST   | `/v1/inbox/read-all`  | Mark everything (or up to `{"through": cursor}`) read.                  |
| PUT    | `/v1/devices`         | Register the user's push device `{"platform":"fcm"\|"apns","token"}`. `204` |
| GET    | `/v1/devices`         | The user's devices.                                                     |
| DELETE | `/v1/devices/{platform}/{token}` | Unregister one. `204`; `404` if it isn't theirs.             |
| GET    | `/v1/notifications/{id}/deliveries?tenant_id=` | External delivery report (service token). See [External delivery](#external-delivery-webhooks-email-push). |
| *      | `/v1/webhooks…?tenant_id=` | The tenant's own webhook endpoints (service token). See [Tenants' own webhooks](#tenants-own-webhooks). |
| GET    | `/healthz`            | `200` while the engine is running, `503` after shutdown.                |

The full contract is an OpenAPI 3.1 document: [`docs/openapi.json`](docs/openapi.json),
also served by the server at `GET /v1/openapi.json`. Tests keep it honest:
every documented operation is called, every status it answers is
documented, and every JSON body validates against its schema.

`target` is `{"type":"user","id":…}`, `{"type":"users","ids":[…]}` or
`{"type":"broadcast"}` (every user of the tenant). Errors are
`{"error": "<code>", "message": "<detail>"}`.

An inbox page is `{"items": [...], "next_before": <cursor>|null}`. Each item
has the same fields as the stream's event body plus `read`. Pass
`next_before` back as `before` for the next page. Read state is per user and
shared by all their devices, including for tenant broadcasts; only durable
notifications appear in the inbox.

With `auth.mode = jwt`, streams and inboxes need a user token, and
`POST /v1/notifications` needs a service token (see
[Authentication](#authentication)).

Browser apps on another origin need it listed (CORS is off until then):

```toml
[cors]
allowed_origins = ["https://app.example.com"]   # env: NOTIFYKIT_CORS__ALLOWED_ORIGINS=https://a,https://b
allow_credentials = false                       # true for cookie auth (auth.cookie); not with "*"
max_age_secs = 3600                             # preflight cache
```

The same list decides which browser origins may open WebSockets. The default `auth.mode = dev` trusts
whatever identity a client claims and lets anyone publish. The server
refuses to start in dev mode on a non-loopback address unless
`auth.allow_insecure_dev = true`.

## WebSocket

`GET /v1/ws` delivers the same notifications as `/v1/stream`, authenticated
the same way (a browser `WebSocket` can't set headers either, so use the
cookie or `?access_token=`). Resume with `?last_event_id=<cursor>`. It adds
in-band token renewal: send a fresh token before the old one expires and the
socket stays open, where SSE has to reconnect.

Every frame is JSON text with an `op`:

| Direction | Frame | Meaning |
|---|---|---|
| server → | `{"op":"hello","position":"<cursor>"}` | First. Resume from `position` if the socket drops before any durable notification. |
| server → | `{"op":"notification","data":{…}}` | `data` is exactly the SSE `data:` object (`id`, `cursor` for durable, `type`, `created_at`, `payload`). Keep the last `cursor`. |
| server → | `{"op":"reauthenticate","reason":"token_expired"}` | Then the socket closes with 4001. |
| ← client | `{"op":"authenticate","token":"<jwt>"}` | Answered `{"op":"authenticated","expires_at":…}`. The token must be for the same user. |
| ← client | `{"op":"ping"}` | Answered `{"op":"pong"}` (browsers can't see WebSocket pings). |
| server → | `{"op":"error","code":…,"message":…}` | A client frame was refused; the socket stays open. |

Browsers may open sockets only from the server's own origin or one in
`cors.allowed_origins` (others get `403 forbidden_origin`): WebSockets aren't
covered by CORS and browsers send cookies with cross-site handshakes, so
without this check any page could read a cookie-authenticated user's
notifications. Clients that send no `Origin` (non-browsers) are unaffected.

Close codes: **4001** credentials expired; **4002** closed by the server
(shutdown, or the client read too slowly): reconnect with
`?last_event_id=` and the cursor in the close reason; **1011** replay
failed. Authentication and replay errors happen *before* the upgrade, as
ordinary HTTP 401/400/503. The server pings every `sse.keep_alive_secs` and
drops a socket silent for two intervals.

```sh
cargo run -p notifykit-axum --features websocket --example ws_client -- \
    'ws://127.0.0.1:8080/v1/ws?tenant=acme&user=alice'
```

## gRPC

`notifykit.v1.Notifications` on `grpc.listen` (default `127.0.0.1:9090`,
`[grpc] enabled = false` turns it off). The contract is
[`crates/notifykit-grpc/proto/notifykit/v1/notifykit.proto`](crates/notifykit-grpc/proto/notifykit/v1/notifykit.proto):

* `Publish(PublishRequest) → PublishResponse`: the REST publish, typed.
  `payload_json` is passed through byte for byte.
* `Subscribe(SubscribeRequest) → stream SubscribeResponse`: `Opened{position}`
  first, then replayed and live `Notification`s; `after_cursor` resumes.
  Credentials expiring send `Reauthenticate` and end the stream. The
  server closing it (shutdown, slow reader) ends it with `UNAVAILABLE` and
  the cursor to resume from.

Credentials travel in metadata, exactly like HTTP headers
(`authorization: Bearer …`), and go through the same authenticators, so
JWT scopes and tenant restrictions apply unchanged. Errors use gRPC codes:
`UNAUTHENTICATED`, `PERMISSION_DENIED` (other tenant), `INVALID_ARGUMENT`,
`UNAVAILABLE`. The server sends HTTP/2 keepalive pings every 20 s. The
proto is compiled with `protox`, so building needs no `protoc`.

```sh
cargo run -p notifykit-grpc --example grpc_client -- subscribe http://127.0.0.1:9090 acme alice
cargo run -p notifykit-grpc --example grpc_client -- publish   http://127.0.0.1:9090 acme alice '{"n":1}'
```

## SDKs

Clients for the HTTP API in [`sdks/`](sdks/): publish (with push and email
channels), read the inbox, register push devices, read delivery reports,
and keep a user's live stream connected (resume after the last cursor,
backoff, dead-connection detection, token renewal).

| Language | Directory | Live stream | Runtime dependencies |
|---|---|---|---|
| TypeScript (browsers, Node, Deno, Bun) | [`sdks/typescript`](sdks/typescript) | SSE over `fetch` | none |
| Go | [`sdks/go`](sdks/go) | SSE | none |
| Python (sync and asyncio) | [`sdks/python`](sdks/python) | SSE | `httpx` |
| Java 17+ | [`sdks/java`](sdks/java) | SSE | none |
| Dart / Flutter | [`sdks/dart`](sdks/dart) | WebSocket, in-band token renewal | `http`, `web_socket_channel` |

```ts
const notify = new NotifyKit({ baseUrl: "https://notify.example.com", token: () => auth.token() });
notify.subscribe({ cursor: saved, onNotification: (n) => show(n.type, n.payload) });
```

They share one behaviour contract and one conformance suite, run against
real servers by [`sdks/harness/run.py`](sdks/harness/run.py) (dev and JWT
servers, plus proxies that cut or freeze connections); see
[`sdks/README.md`](sdks/README.md).

## Authentication

```sh
# OIDC provider (Keycloak, Auth0, Entra ID, Okta, …): keys via discovery
NOTIFYKIT_AUTH__MODE=jwt \
NOTIFYKIT_AUTH__ISSUER=https://idp.example.com/realms/acme \
NOTIFYKIT_AUTH__AUDIENCE=notifykit \
cargo run -p notifykit-server

# or: tokens minted by your own backend with a shared secret (≥ 32 bytes)
NOTIFYKIT_AUTH__MODE=jwt NOTIFYKIT_AUTH__HS256_SECRET=… NOTIFYKIT_AUTH__ISSUER=my-backend …
```

| Caller | Token | Grants |
|---|---|---|
| End user (stream, inbox) | `Authorization: Bearer`, `?access_token=` (for `EventSource`; `auth.query_token`), or a cookie (`auth.cookie`) | Their own stream and inbox: tenant from `tenant_id`, user from `sub` |
| Service (publish) | `Authorization: Bearer` only | scope `notifykit:publish`: the tenant in its token. scope `notifykit:publish:any-tenant`: every tenant. No tenant and no any-tenant scope: nothing |

* **Checked on every token:** signature by a trusted key; algorithm from an
  allow-list that never mixes HMAC with public-key algorithms (rejects
  `alg: none` and RS256→HS256 confusion); `exp` and `nbf` with
  `auth.leeway_secs` (60) of skew; and `aud` and `iss` must be **present**
  and correct.
* **Claim mapping:** `auth.tenant_claim` (default `tenant_id`) and
  `auth.user_claim` (default `sub`) take a claim name or a JSON pointer
  (`/realm_access/tenant`). Numeric ids are accepted.
  `auth.fixed_tenant` serves single-tenant deployments. `auth.scope_claim`
  reads a space-separated string (`scope`) or an array (`scp`, `roles`).
* **Keys:** fetched over HTTPS only (plain HTTP only from loopback),
  cached, refreshed after 10 minutes, and re-fetched when a token names an
  unknown `kid` (key rotation). Rotation-triggered fetches happen at most
  every 30 s, so made-up `kid`s can't flood your IdP. A wrong issuer or an
  unreachable IdP fails startup instead of producing 401s later.
* **Errors** follow RFC 6750: `401` with
  `WWW-Authenticate: Bearer realm="notifykit"[, error="invalid_token"]`, and
  `403` with `error="insufficient_scope"` for a valid token without the
  right scope. Publishing to a tenant outside the token's scope is
  `403 forbidden_tenant`.
* **Streams end when the token expires.** The last frame is
  `event: notifykit.reauthenticate` / `data: {"reason":"token_expired"}`.
  Fetch a fresh token and open a new `EventSource` with
  `?access_token=<new>&last_event_id=<last id seen>`. A new `EventSource`
  does not resend `Last-Event-ID` on its own. Set
  `sse.close_on_token_expiry = false` to keep streams open past expiry.
* **Tokens never reach the logs:** request spans record the path, not the
  query string, and the HS256 secret is redacted from the startup config
  dump. Tokens in URLs still show up in proxy logs and browser history,
  so keep them short-lived (minutes).

## Delivery semantics

| Mode        | Stored | Live delivery              | After disconnect          |
|-------------|--------|----------------------------|---------------------------|
| `ephemeral` | no     | best effort, to connected  | lost                      |
| `durable`   | yes    | best effort, to connected  | replayed on resume        |

* **Durable = stored before `send` returns.** If live publishing fails the
  event is still replayed on resume.
* **Cursors are per tenant** and gap-free with PostgreSQL (1, 2, 3, …).
  Treat them as opaque; never compare cursors of different tenants.
* **A resume cursor ahead of the store is refused** (`400
  invalid_last_event_id`, gRPC `INVALID_ARGUMENT`), like a malformed one:
  the store never issued it, typically because the database was restored
  from a backup older than the cursor. Resuming from it would skip every
  notification up to it, so clients reconnect without it and reload the
  inbox; the SDKs do this by themselves.
* **Live durable delivery is in cursor order across nodes.** With
  PostgreSQL, `send` only commits; one relay node publishes committed events
  per tenant in cursor order. A node that crashes, or whose publish is slow
  or fails right after committing, cannot lose or reorder anything.
* **Idempotency** keys are scoped to the tenant and only apply to durable
  notifications. A repeat returns the original receipt with
  `duplicate: true` and is not delivered again. Keys expire with their
  notification (see retention).
* **Retention:** durable notifications older than
  `engine.retention_secs` (default 30 days; `0` keeps them forever) are
  deleted, with their inbox entries, read marks and idempotency keys. Only
  the relay leader (or the single node of a memory store) prunes, every
  `engine.prune_interval_secs` (default 10 min), in batches of 5,000 rows.
  Events the relay hasn't published yet are never pruned. A client resuming
  from a cursor older than the retention window misses what was pruned and
  should reload its inbox.
* **Replay → live handover has no gap and no duplicates.** The connection is
  registered *before* the store is read; live events already covered by
  replay are dropped by cursor.
* **Backpressure:** each connection has a bounded queue (default 256). When it
  is full the connection is closed rather than blocking fan-out or growing
  memory. The client reconnects with its cursor and replays durable events.
* **Broker gaps are recovered in place.** When the broker reports that
  events may have been lost (Redis subscription dropped and restored, or a
  subscriber fell behind), every live connection re-reads the store from its
  position without disconnecting. Durable events come back; ephemeral ones
  in the gap are gone.
* **Reconnect storms:** each stream starts with an SSE `retry:` of
  1–5 s (base + random jitter), so clients dropped together come back spread out.
* **Shutdown** closes every stream so clients reconnect elsewhere; SIGTERM
  exits immediately instead of waiting on long-lived streams.

## External delivery (webhooks, email, push)

Durable notifications can also leave the system: to webhooks that subscribe
to them, as an email, and as a push to the recipients' phones. Delivery is
**at least once**, with retries, and survives restarts: it is queued in the
same write that stores the notification.

```toml
[channels]
max_attempts = 10          # then the delivery is given up ("failed")
retry_base_ms = 5000       # 5 s, 10 s, 20 s, … with jitter
retry_max_ms = 3600000     # at most 1 h between attempts
# worker = false           # queue here, let other nodes send

[[channels.webhooks]]      # every matching durable notification is POSTed
name = "billing"
url = "https://billing.internal/hooks/notifykit"
secret = "whsec_…"         # Standard Webhooks signature
tenants = []               # empty: all
event_types = ["ORDER_*"]  # a trailing * matches a prefix; empty: all

[channels.tenant_webhooks]  # tenants register their own (see below)
enabled = true
max_per_tenant = 20

[channels.email]
smtp_url = "smtps://user:password@smtp.example.com"   # or smtp://host:25?tls=required
from = "Notifications <noreply@example.com>"

[channels.fcm]             # push to Android and web
service_account_file = "/secrets/fcm.json"

[channels.apns]            # push to Apple devices
key_file = "/secrets/AuthKey_ABC123DEFG.p8"
key_id = "ABC123DEFG"
team_id = "TEAM123456"
topic = "com.example.app"  # the app's bundle id
sandbox = false
```

Environment variables work too, e.g.
`NOTIFYKIT_CHANNELS__WEBHOOKS='[{name="billing", url="https://…", secret="whsec_…"}]'`
`NOTIFYKIT_CHANNELS__EMAIL__SMTP_URL=smtps://…` or
`NOTIFYKIT_CHANNELS__FCM__SERVICE_ACCOUNT_JSON="$(cat fcm.json)"`. Keys,
passwords and secrets never appear in the startup log.

A publisher asks for push and email per notification:

```json
{
  "tenant_id": "acme",
  "target": { "type": "user", "id": "alice" },
  "event_type": "ORDER_COMPLETED",
  "delivery_mode": "durable",
  "payload": { "order_id": "SO123" },
  "channels": {
    "push": { "title": "Order completed", "body": "SO123 is on its way", "data": { "order_id": "SO123" } },
    "email": { "to": ["alice@example.com"], "subject": "Order completed", "text": "…", "html": "<p>…</p>" }
  }
}
```

* **Push** goes to every device the recipients registered (`PUT
  /v1/devices` with the user's token; the SDKs have `devices.register`). A
  broadcast reaches every device of the tenant. Tokens the provider reports
  dead are dropped; a token registered by another user moves to them.
* **Email** goes to the addresses in the request, one message each:
  NotifyKit keeps no address book.
* **Webhooks** receive `{"id","cursor","tenant_id","target","type",
  "created_at","payload"}` with `webhook-id` (the notification id, the same
  on every retry: deduplicate on it), `webhook-timestamp`,
  `webhook-signature` (HMAC-SHA256, verifiable with any Standard Webhooks
  library) and `notifykit-attempt`. Redirects are not followed.
* Channels need `delivery_mode: "durable"` (`422 invalid_notification`
  otherwise); asking for one the server doesn't have is `422
  channel_unavailable`.

### Tenants' own webhooks

With `[channels.tenant_webhooks] enabled = true`, tenants register
endpoints themselves through `/v1/webhooks` (create, list, get, `PATCH`,
delete, `rotate-secret`), with the same service token and tenant scope as
publishing. Each endpoint gets its own `whsec_…` secret, returned only when
it is created or rotated; after a rotation the old secret keeps signing for
a grace period (default a day), so receivers switch without missing
deliveries. Endpoint ids (`wh_…`) are the `destination` in delivery
reports. At most `max_per_tenant` (20) endpoints per tenant.

Tenants choose the URLs, so the server guards against being pointed inside
your network (SSRF):

* only `https://` URLs on public addresses are accepted: loopback, private
  (RFC 1918, unique local), CGNAT, link-local and cloud metadata
  (`169.254.169.254`), IPv6 forms embedding those, `localhost`, `.local`,
  `.internal` and dotless names are refused, and so are credentials in URLs;
* the check runs again on every send, so a policy tightened later applies
  to existing endpoints;
* tenant webhooks use their own HTTP client, whose resolver drops every
  non-public address at connect time. A name that resolved publicly when
  registered and inward later (DNS rebinding) fails without a connection;
* no system proxy, no redirects.

`allow_http` and `allow_private_networks` relax this for development only
(the server warns at startup). With tenant webhooks on, every durable
notification is dispatched, so the worker can look its tenant's endpoints
up; deleting or disabling an endpoint makes its queued deliveries fail
instead of being sent.
* `GET /v1/notifications/{id}/deliveries?tenant_id=…` (the publisher's
  token) reports each delivery's state (`pending`, `delivered`, `failed`),
  attempts, last error and next attempt; device tokens are masked.

| Answer | Webhook | Email (SMTP) | Push (FCM / APNs) |
|---|---|---|---|
| delivered | `2xx` | `250` | `200` |
| retried (backoff, or the destination's `Retry-After`) | `408`, `429`, `5xx`, timeout, network | `4xx`, our credentials refused (`530`, `535`, …), timeout, network, TLS | `429`, `5xx`, expired credentials (renewed first), network |
| failed for good | other `4xx`, `3xx` | other `5xx` (`550 user unknown`), an unparseable address | rejected content, misconfiguration |
| device forgotten | | | `UNREGISTERED`, `SENDER_ID_MISMATCH`, `410`, `BadDeviceToken` |

Workers run on every node (`channels.worker`), claim work with `SKIP
LOCKED` leases (a node that dies mid-send loses its claims after
`lease_ms`, and another node retries), and never send from inside a
transaction. With the in-memory store, deliveries live in memory like
everything else. Push is verified against faithful fakes of FCM and APNs,
not against Google's and Apple's servers.

### Checking push credentials

`notifykit-server check-push` tries the configured FCM and APNs credentials
against Google and Apple with the same config as the server, prints each
provider's answer with what to fix, and exits non-zero if one refused:

```sh
notifykit-server check-push                          # nothing is delivered
notifykit-server check-push --fcm-token <token> --send --apns-token <token>
kubectl exec deploy/notifykit -- notifykit-server check-push
```

```
fcm   ok     project my-app, service account …: FCM validated a message to the topic "notifykit-check"; nothing was sent
apns  FAILED https://api.push.apple.com, key ABC123DEFG, team TEAM123456, topic com.example.app: 403 Forbidden InvalidProviderToken. Apple refused the key: …
```

Without device tokens nothing reaches a device: FCM gets an access token
for the service account and validates (`validate_only`) a message to a
topic, which checks the key, the project and the account's FCM permission.
APNs gets a placeholder device token: `BadDeviceToken` back means the
key, key id and team id were accepted; the topic is checked only with a
real token. `--fcm-token` (validated, or delivered with `--send`) and
`--apns-token` (always delivered: APNs has no dry run) send a test
notification to a device. A real APNs token refused as `BadDeviceToken`
usually means `sandbox` doesn't match the build (development builds:
`true`; TestFlight and App Store: `false`).

## Metrics

The server exposes Prometheus metrics at `GET /metrics` on a **separate
listener**, `127.0.0.1:9464` by default (`[metrics]` / `NOTIFYKIT_METRICS__*`;
`enabled`, `listen`). It is never on the API port. In Kubernetes set
`NOTIFYKIT_METRICS__LISTEN=0.0.0.0:9464` and scrape the pod.

| Metric | Type | Labels | Answers |
|---|---|---|---|
| `notifykit_connections_active` | gauge | | How many clients are connected to this node? |
| `notifykit_connections_opened_total` / `_evicted_total` | counter | | How often do clients connect, and how often are they dropped as slow consumers? |
| `notifykit_notifications_accepted_total` | counter | `delivery`, `outcome` (created, duplicate) | What comes in, and how many idempotent retries? |
| `notifykit_notifications_rejected_total` | counter | `reason` | What is refused, and why? |
| `notifykit_send_duration_seconds` | histogram | `delivery` | How long does accepting take? |
| `notifykit_delivery_latency_seconds` | histogram | `delivery` | From creation to fan-out on this node: the end-to-end latency target |
| `notifykit_events_dispatched_total` / `_deliveries_total` | counter | | Fan-out volume |
| `notifykit_broker_gaps_total` | counter | `kind` (lagged, interrupted) | Did the broker lose events (triggering a store resync)? |
| `notifykit_store_duration_seconds` / `_errors_total` | histogram / counter | `operation` | Is the store slow or failing, and for which call? |
| `notifykit_relay_leader` | gauge | | Does this node publish durable events? Sum over nodes must be 1 |
| `notifykit_relay_published_total`, `_lag_seconds`, `_errors_total{stage}` | | | Is the relay keeping up? |
| `notifykit_pruned_total` | counter | | Retention at work |
| `notifykit_channel_deliveries_total` | counter | `channel`, `outcome` (delivered, retry, failed, gone) | Are webhooks, emails and pushes getting through? |
| `notifykit_channel_queue_lag_seconds` | histogram | `channel` | From due to picked up: are the workers keeping up? |
| `notifykit_channel_attempt_seconds` | histogram | `channel` | How long one attempt takes (a slow endpoint holds a worker slot) |
| `notifykit_channel_dispatched_total` / `_worker_errors_total{stage}` | counter | | Notifications routed to each channel; worker failures by `stage` (`dispatch`, `claim`, `complete`, `destinations`, `attempt`) |
| `notifykit_redis_subscribed`, `_reconnects_total`, `_dropped_total`, `_undecodable_total` | | | Redis subscription health |
| `notifykit_nats_connected`, `_reconnects_total`, `_subscriptions`, `_dropped_total`, `_slow_consumer_total`, `_undecodable_total` | | | NATS connection health; drops and slow consumers are reported as gaps |
| `notifykit_kafka_consumer_lag` | gauge | `partition` | Records this node hasn't read yet: late, not lost |
| `notifykit_kafka_partitions`, `_fetch_errors_total`, `_offset_resets_total`, `_undecodable_total` | | | Kafka topic and consumer health; an offset reset (fell behind retention) is a gap |
| `notifykit_postgres_pool_connections` / `_pool_max_connections` | gauge | `state` (in_use, idle) | Is the connection pool saturated? |
| `notifykit_postgres_tenant_wait_seconds` / `_tenant_busy_total` | histogram / counter | | How long durable writes queue behind their tenant; writes refused because one tenant is overloaded |
| `notifykit_postgres_write_batches_total` / `_batched_writes_total` | counter | | Group commit: their ratio is the mean batch size (≈1 idle, grows with load) |
| `notifykit_postgres_write_batch_splits_total` | counter | | Batches retried write by write because the database refused one write's data |
| `notifykit_auth_rejections_total` | counter | `reason` | Expired tokens vs forged ones (`bad_signature`, `unknown_key`) |
| `notifykit_auth_jwks_refreshes_total` | counter | `result` | Key rotation, IdP reachability |
| `notifykit_http_requests_total` / `_request_duration_seconds` | counter / histogram | `method`, `route`, `status` | Error rate and latency per route |
| `notifykit_build_info` | gauge | `version` | Which build runs where |
| `notifykit_node_role` | gauge | `role` (api, gateway, worker) | What each node does (1) when roles are split |

**Alerts, dashboard, runbook.** The Helm chart ships 25 alerts as a
PrometheusRule (`metrics.prometheusRule.enabled=true`; thresholds, extra
labels and alerts to leave out under `metrics.prometheusRule`) and a
Grafana dashboard (`metrics.grafanaDashboard.enabled=true` for Grafana's
dashboard sidecar, or import `deploy/helm/notifykit/dashboards/notifykit.json`).
[`docs/runbook.md`](docs/runbook.md) has a section per alert (what it means,
what to check, what to do) and the procedures: upgrades and rollbacks,
scaling, backups, relay failover, broker outages, secret rotation. Set
`metrics.prometheusRule.runbookUrl` to where the runbook is published and
every alert links to its section. `deploy/prometheus/check.sh` checks the
rules with `promtool`, unit tests included.

Useful queries and alerts:

```promql
# End-to-end p99 per delivery mode (design target: 200 ms)
histogram_quantile(0.99, sum by (le, delivery) (rate(notifykit_delivery_latency_seconds_bucket[5m])))
# Share of events delivered within 200 ms
sum(rate(notifykit_delivery_latency_seconds_bucket{le="0.2"}[5m]))
  / sum(rate(notifykit_delivery_latency_seconds_count[5m]))
# Alert: no node (or, by a bug, several) publishing durable events
sum(notifykit_relay_leader) != 1
# Alert: relay falling behind
histogram_quantile(0.99, sum by (le) (rate(notifykit_relay_lag_seconds_bucket[5m]))) > 5
# Alert: clients too slow, broker losing events, store failing
rate(notifykit_connections_evicted_total[5m]) > 0
increase(notifykit_broker_gaps_total[10m]) > 0
sum by (operation) (rate(notifykit_store_errors_total[5m])) > 0
# Alert: connection pool saturated (callers queue, then time out)
max(notifykit_postgres_pool_connections{state="in_use"}) >= max(notifykit_postgres_pool_max_connections)
# Alert: external deliveries failing for good, or workers falling behind
sum by (channel) (rate(notifykit_channel_deliveries_total{outcome="failed"}[15m])) > 0
histogram_quantile(0.99, sum by (le, channel) (rate(notifykit_channel_queue_lag_seconds_bucket[5m]))) > 30
# Alert: forged tokens or a misconfigured issuer
sum(rate(notifykit_auth_rejections_total{reason=~"bad_signature|unknown_key"}[5m])) > 1
```

* **No tenant or user labels**, since they are unbounded. HTTP `route` is the
  template (`/v1/inbox/{id}/read`), never the concrete path, and methods
  outside the standard set are labelled `other`. Requests that match no
  route aren't recorded.
* **Histograms are real Prometheus histograms**, aggregatable across
  nodes, with buckets from 1 ms to 30 s that include the design targets
  (`le="0.05"` routing, `le="0.2"` end to end).
* `delivery_latency_seconds` is measured on the node that fans out, from
  the `created_at` stamped on the node that accepted the notification.
  Across nodes it includes their clock skew, so run NTP. `http_request_duration_seconds`
  for `/v1/stream` is the time to open the stream, not its lifetime.
* **Embedding:** the library records through the
  [`metrics`](https://docs.rs/metrics) facade and costs nothing without a
  recorder. Install any recorder, call `notifykit::describe_metrics()`, and
  give `_seconds` histograms `notifykit::metrics::LATENCY_BUCKETS`. HTTP
  metrics come from `route_layer(axum::middleware::from_fn(notifykit::axum::metrics::track_http))`.

## Tracing

```sh
NOTIFYKIT_TRACING__OTLP_ENDPOINT=http://otel-collector:4318 \
NOTIFYKIT_TRACING__SAMPLE_RATIO=0.1 cargo run -p notifykit-server
```

Spans are exported over OTLP/HTTP to `{endpoint}/v1/traces` (the standard
`OTEL_EXPORTER_OTLP_ENDPOINT` also works). One notification is one trace:

```
request (POST /v1/notifications, continues the caller's `traceparent`)
└─ notifykit.send        tenant, event_type, delivery, notification.id
   ├─ notifykit.store    operation=persist
   └─ notifykit.dispatch (on every node that delivers it, even minutes later via the relay)
notifykit.relay.publish  linked to each notification in the batch
```

Sampling is parent-based: a caller's decision is followed, and new traces
are kept at `tracing.sample_ratio`. Embedded users enable the `otel`
feature and install their own `tracing-opentelemetry` layer;
`notifykit::trace` exposes the propagation helpers.

## Benchmarks

```sh
cargo bench -p notifykit-core                     # hot paths (Criterion)
cargo run --release -p notifykit-server &          # then:
cargo run --release -p notifykit-bench -- --connections 5000 --users 5000 \
    --rate 5000 --duration 10 --target user --delivery ephemeral
```

Measured on one laptop (10 cores, macOS, load generator and server on the
same machine over loopback, single node). These are not cluster numbers.

| Hot path (one core) | Result |
|---|---|
| Dispatch to one user among 1k / 10k / 100k connections | 75 / 91 / 302 ns |
| Broadcast fan-out to 100 / 1k / 10k connections | ~30 / 31 / 20 M deliveries/s |
| Client JSON for a 1 KiB payload: first / cached | 349 ns / 0.4 ns |

| End to end | Throughput | p50 | p99 | Lost |
|---|---|---|---|---|
| Ephemeral, memory: 5k streams, 5k events/s to single users | 5,000/s | 0.38 ms | 3.05 ms | 0 |
| Ephemeral, memory: 1k streams, broadcast 100/s | 100,000 deliveries/s | 2.9 ms | 19.7 ms | 0 |
| Durable, memory store: 5k streams, 2k/s | 2,000/s | 0.24 ms | 2.8 ms | 0 |
| Ephemeral, Redis targeted: 5k streams, 5k/s | 5,000/s | 0.98 ms | 3.2 ms | 0 |
| Durable, PostgreSQL + Redis, 1 tenant, 1k/s | 1,000/s | 3.7 ms | 28 ms | 0 |
| Durable, PostgreSQL + Redis, **1 tenant, 5k/s** | **5,000/s** | 4.0 ms | 45 ms | 0 |
| Durable, PostgreSQL + Redis, 20 tenants, 5k/s | 5,000/s | 16 ms | 42 ms | 0 |
| Ephemeral, NATS: 2k streams, 5k/s | 5,000/s | 0.92 ms | 4.6 ms | 0 |
| Durable, PostgreSQL + NATS, 1 tenant, 5k/s | 5,000/s | 4.6 ms | 40 ms | 0 |
| Ephemeral, Kafka: 2k streams, 5k/s | 5,000/s | 4.8 ms | 33 ms | 0 |
| Durable, PostgreSQL + Kafka, 1 tenant, 5k/s | 5,000/s | 8.1 ms | 25 ms | 0 |

Durable rows use 2,000 streams; PostgreSQL, Redis, NATS (2.11) and Kafka
(4.1, single KRaft node) run in the Colima VM
(about 1 ms per round trip from the host). 5k/s is the highest rate tried,
not a measured ceiling.

* Fan-out is not the bottleneck: the registry moves tens of millions of
  deliveries per second per core.
* **A tenant's durable writes are serialized by design** (commit order =
  cursor order), so round trips per write decide its throughput. Before
  group commit, each write took six round trips (about 3 ms here): one
  tenant topped out at **308/s** with p50 **1.6 s**, and 20 tenants
  reached 987/s at p99 410 ms. Group commit writes everything queued for
  a tenant in one statement. That fixed the write side: 5k/s were
  accepted, but delivery then stalled at about 2.2k/s, because the relay
  published to Redis one event per round trip. Pipelining those publishes
  (`EventBroker::publish_batch`) fixed delivery. Both together give the
  table above, within the 200 ms p99 target.
* When benchmarking on a laptop, keep it awake (`caffeinate -i`). A run
  that slept mid-way showed 561 s latencies: the latency uses wall-clock
  time, which keeps running through sleep.
* The load generator opens streams in batches of 100 (`--batch`). A burst
  larger than the server's listen backlog (`somaxconn`, 128 on macOS)
  drops SYNs, and those streams silently fail to open.

### Multi-node load test

```sh
deploy/loadtest/run.sh up               # 3 nodes, PostgreSQL, Redis, in containers
deploy/loadtest/run.sh scenario all     # load, crashes, a partition; PASS or FAIL
deploy/loadtest/run.sh down
```

Streams and publishes spread over the nodes, so most deliveries cross the
broker; clients reconnect with `Last-Event-ID` and retry on another node.
Every delivery is checked: nothing missing (durable), twice, out of order
or at the wrong user. NATS, Kafka, the split topology and Prometheus +
Grafana with the chart's alerts and dashboard are options. With 3 nodes of
1 CPU on a laptop, every scenario passed, including the relay leader being
killed (another node took over within about 1.5 s) or cut off the network
(about 25 s). Getting there fixed three defects: about 1 MB per open
connection, a relay lock that outlived a partition, and a tenant's writes
stuck behind a silent connection. See
[deploy/loadtest/README.md](deploy/loadtest/README.md).

## Deploying

```sh
docker build -f deploy/docker/Dockerfile -t notifykit/server:0.1.0 .
kubectl create secret generic notifykit-secrets \
  --from-literal=NOTIFYKIT_REDIS__URL=redis://redis:6379 \
  --from-literal=NOTIFYKIT_POSTGRES__URL=postgres://…
helm install notifykit deploy/helm/notifykit \
  --set existingSecret=notifykit-secrets \
  --set config.AUTH__ISSUER=https://idp.example.com/realms/acme
```

* The image is distroless (`nonroot`, no shell). The chart runs it with a
  read-only root filesystem, all capabilities dropped and a
  `RuntimeDefault` seccomp profile.
* Plain settings go in `values.config` (rendered as `NOTIFYKIT_*`). URLs
  with passwords and the HS256 secret go in an existing Secret.
* On shutdown a `preStop` sleep (Kubernetes ≥ 1.30) takes the pod out of
  the Service before SIGTERM closes its streams, so clients reconnect to
  other pods. Probes use `/healthz`, a PodDisruptionBudget keeps one
  replica up, and a ServiceMonitor, alerts (PrometheusRule), a Grafana
  dashboard and an HPA are optional; see [Metrics](#metrics) and the
  [runbook](docs/runbook.md).
* Ports: 8080 HTTP (REST, SSE, WebSocket), 9090 gRPC (h2c; the Service
  marks it `appProtocol: kubernetes.io/h2c`), 9464 metrics.
* `--set split.enabled=true` runs one Deployment per role
  (`<release>-api`, `-gateway`, `-worker`), each with its own
  `split.<role>.replicaCount`, `resources` and `autoscaling`. The
  `<release>` Service reaches the API, `<release>-gateway` the streams, and
  the ingress routes `/v1/stream` and `/v1/ws` to the gateways. The default
  (one Deployment) keeps its selector, so upgrades of existing releases
  work.
* For an ingress, SSE needs buffering off and long timeouts; the chart's
  default ingress annotations do this for ingress-nginx, which also
  upgrades WebSockets on its own. The chart's ingress covers HTTP only:
  gRPC through ingress-nginx needs its own Ingress with
  `nginx.ingress.kubernetes.io/backend-protocol: GRPC` and TLS.

## Layout

```
crates/
  notifykit-types           domain model: ids, Notification, NotificationEvent, Cursor (no async)
  notifykit-core            EventBroker / NotificationStore traits, ConnectionRegistry, NotifyKit engine
  notifykit-broker-memory   tokio::broadcast broker
  notifykit-broker-redis    Redis Pub/Sub broker (reconnects, reports gaps)
  notifykit-storage-memory  bounded in-memory store
  notifykit-storage-postgres PostgreSQL store, outbox relay lease, per-tenant write queue, migrations
  notifykit-auth            JWT verification: OIDC discovery, JWKS cache/rotation, claim mapping
  notifykit-axum            SSE, WebSocket (feature websocket), inbox and publish routers; Authenticator / PublishAuthorizer; JwtAuth (feature jwt)
  notifykit-grpc            gRPC API (Tonic): proto/, Publish and Subscribe
  notifykit-broker-nats     NATS broker (async-nats): per-tenant subjects, confirmed subscriptions
  notifykit-broker-kafka    Kafka broker (rskafka, pure Rust): tenant-keyed partitions, no consumer group
  notifykit-channel-webhook webhooks to subscribed endpoints, signed per Standard Webhooks
  notifykit-channel-email   email over SMTP (lettre, rustls)
  notifykit-channel-push    push through FCM HTTP v1 and APNs (HTTP/2, token auth)
  notifykit-testkit         contract tests every store and broker passes: store_contract_tests!, broker_contract_tests!
  notifykit                 facade crate with feature flags (default: memory, axum; optional: redis, nats, kafka, postgres, jwt, websocket, grpc, webhook, email, push)
apps/
  notifykit-server          the server, as a binary and a library: run(), Server, the Backends registry (Figment config, graceful shutdown, metrics, OTLP)
  notifykit-bench           end-to-end load generator over one or more nodes: latency percentiles, reconnects, checks every delivery
deploy/
  docker/Dockerfile         distroless runtime image
  helm/notifykit            Helm chart, with alerts (PrometheusRule) and a Grafana dashboard
  prometheus/check.sh       promtool checks and unit tests for the alerts
  loadtest/run.sh           multi-node load test in local containers, with faults (see deploy/loadtest/README.md)
docs/
  openapi.json              the HTTP API (OpenAPI 3.1), generated and checked by tests
  runbook.md                what to do when an alert fires; upgrades, backups, failover, secret rotation
sdks/
  typescript go python java dart   client SDKs (see sdks/README.md)
  harness/run.py            starts dev + JWT servers and fault-injecting proxies for SDK tests
```

Configuration: defaults ← `notifykit.toml` (or `$NOTIFYKIT_CONFIG`) ←
`NOTIFYKIT_*` env vars, `__` for nesting, e.g.
`NOTIFYKIT_LISTEN=0.0.0.0:8080`, `NOTIFYKIT_ENGINE__CONNECTION_QUEUE_CAPACITY=512`,
`NOTIFYKIT_BROKER=redis`, `NOTIFYKIT_REDIS__URL=redis://cache:6379`,
`NOTIFYKIT_STORE=postgres`, `NOTIFYKIT_POSTGRES__URL=postgres://…`
(`store` and `broker` name [registered backends](#other-stores-and-brokers)),
`NOTIFYKIT_ENGINE__RETENTION_SECS=604800` (7 days),
`NOTIFYKIT_AUTH__MODE=jwt`, `NOTIFYKIT_AUTH__ISSUER=https://…`.

## Design notes

Where this deliberately differs from the original design document:

* **Crates are added when they have code.** The plan lists ~20 crates; eight
  exist. Migrations live inside `notifykit-storage-postgres`, not in a
  top-level `migrations/`, so they ship with the crate on crates.io. SSE lives in `notifykit-axum` rather than a separate
  `notifykit-transport-sse` until a second HTTP framework needs it.
* **Registry is `DashMap<Recipient, Vec<Slot>>`, not nested DashMaps.** A
  DashMap allocates `next_pow2(4 × cores)` cache-padded shards (128 B each)
  up front, about 8 KiB per map on a 16-core host. One inner map per user
  would cost about 780 MiB at 100k users before holding anything. Users
  rarely have more than a few connections, so a small `Vec` is cheaper.
* **Cursor order must equal commit order, per tenant.** Connections skip
  live events at or below their position, and resume "after N". So a cursor
  that becomes visible after a higher one is lost for good. A `bigserial`
  does exactly that: tx A takes 5, tx B takes 6, B commits first. The
  PostgreSQL store instead bumps a per-tenant counter row (`tenant_heads`)
  and holds its lock until commit, so a tenant's writers commit in cursor
  order (a test checks that readers only ever see a gap-free prefix under
  concurrent writes). The cost is that writes *within one tenant* are
  serialized; tenants run in parallel. Group commit (below) makes that
  cheap: a busy tenant writes many notifications per transaction, and one
  tenant sustained 5k/s in the benchmarks (previously 308/s). The
  alternative, `(xid8, seq)` cursors read
  behind `pg_snapshot_xmin`, avoids serialization but stalls every
  notification behind the oldest open transaction in the whole cluster,
  including the application's long reports.
* **Durable events are published by one ordered relay, not by `send`.**
  Even with commit-ordered cursors, node 1's publish of cursor 5 can be
  overtaken by node 2's publish of 6, or be lost if node 1 dies right after
  commit. The client then holds 6 and will never receive 5. Stores that
  several nodes write provide an `Outbox`: `send` only commits, and one node
  (elected with a PostgreSQL advisory lock on a dedicated connection) reads
  committed events per tenant in cursor order, publishes them, then stores a
  per-tenant checkpoint. It is woken by `NOTIFY`, with a 1 s poll fallback.
  After a failover the next leader resumes from the checkpoint; anything
  republished is dropped by cursor. Tests inject failing and slow publishes
  on the accepting node to prove nothing is lost or reordered. Without an
  outbox (memory store) the single node still publishes inline under a lock.
* **A dead leader frees the relay quickly.** The lock connection sets server
  TCP keepalives (10 s / 5 s × 3) and `tcp_user_timeout` (25 s), so
  PostgreSQL drops a vanished leader's session, and its lock, in about 25 s
  instead of hours. Keepalives alone cover only an idle connection: the
  [load test](deploy/loadtest/README.md) cut the leader off mid-query, and
  the lock stayed held until the partition healed (with Linux defaults, up
  to 15 minutes of retransmissions). Relay queries also have a client-side
  timeout, because `statement_timeout` cannot fire when the server is
  unreachable. `tcp_user_timeout` needs PostgreSQL 12 or later; servers not
  on Linux ignore it.
* **Fan-out on write.** Each user or users notification writes one `inbox`
  row per addressed user, and broadcasts use a partial index. Replay for a
  user costs two bounded index scans however busy the tenant is, and the
  inbox is where per-user read state will live.
* **Payload is stored as `json`, not `jsonb`**, so replayed payloads are
  byte-identical to live ones (`jsonb` reorders keys and drops whitespace).
* **Own schema, own migrations table** (`notifykit._notifykit_migrations`),
  so NotifyKit can share a database with an application that also uses sqlx
  migrations. Every statement is schema-qualified rather than relying on
  `search_path`.
* **Routing keys are structured** (`t:{tenant}` / `t:{tenant}:u:{user}`) and
  ids may not contain `:`, `*`, whitespace or control characters. Otherwise
  tenant `a:u:b` and tenant `a` + user `b` would collide, and ids could
  inject broker wildcards. Event types are restricted so they cannot break
  SSE framing.
* **Serialize once.** Events travel as `Arc<NotificationEvent>`. The payload
  stays raw JSON (`Box<RawValue>`, never re-parsed). The client JSON is built
  lazily once per event and shared by every connection.
* **Memory store cursors start at the wall clock (µs)**, so a client
  holding a cursor from before a restart does not skip new events.
* **Brokers must report gaps, and the engine heals them.** Redis Pub/Sub
  keeps nothing for a disconnected subscriber, so silently reconnecting
  would lose durable events for live clients until they happen to reconnect.
  The broker yields `Interrupted` / `Lagged`, and the engine bumps a resync
  epoch (`tokio::sync::watch`). Each connection replays from its position,
  then drops live duplicates by cursor. This is one store query per
  connection, not a reconnect storm.
* **Every connection has a position from the start.** A fresh connection
  starts at the store head, read after registering. The SSE layer sends it
  as the first `id:`, so dropping before the first durable event loses
  nothing. Live durable events at or below the position are skipped: the
  client has them already, or they predate the connection.
* **The Redis subscriber applies its own backpressure.** redis-rs reads
  Pub/Sub messages into an unbounded queue, so Redis'
  `client-output-buffer-limit` never kicks in. The subscriber drains it
  immediately into a bounded channel (default 16k events) and reports
  overflow as `Lagged`. It also PINGs every 15 s, because a connection that
  dies without a TCP FIN would otherwise never be noticed.
* **Messages on Redis are versioned** (`{"v":1,"event":…}`). Nodes skip
  versions and payloads they cannot decode, so mixed versions during a
  rolling upgrade, or foreign publishers, cannot crash a node.
* **Read state = individual marks + a per-user watermark.** Broadcasts
  have no per-user row, so read state can't live on `inbox`. `read_marks`
  holds "read one" for any kind of target. `read_cursors` holds "read all
  up to cursor N", so marking everything read is one upsert, not one row per
  notification, and it deletes the marks it supersedes. The watermark is
  capped at the tenant head, so a bogus or future cursor can't mark
  notifications that don't exist yet. The unread filter is applied inside
  each index branch, so an `unread=true` page is always full when more
  unread items exist. A broadcast appears in the inbox of every user of the
  tenant, including users created after it was sent.
* **`send_in` runs in a savepoint.** sqlx turns `begin()` inside an open
  transaction into `SAVEPOINT`. A duplicate idempotency key rolls back only
  that savepoint, and the tenant counter bump with it, so cursors stay
  gap-free and the caller's transaction is untouched. `pg_notify` inside it
  is only delivered if the outermost transaction commits. It takes a
  `&mut Transaction`, not a bare connection: on a connection whose
  transaction sqlx didn't start, `begin()` would issue `BEGIN` and our
  commit would commit the caller's work early.
* **Retention prunes only relayed rows**, via an inner join on the relay
  checkpoint (`seq <= relayed_cursor`). A tenant whose relay lags behind
  keeps its unpublished events however old they are. Inbox rows and read
  marks of pruned notifications go in the same statement.
* **`aud` and `iss` are required claims, not just checked when present.**
  jsonwebtoken 12 only requires `exp` by default, and a token *without*
  `aud`/`iss` passes its audience and issuer checks. NotifyKit lists them in
  `required_spec_claims`. A mutation test shows that removing this lets an
  audience-less token in.
* **One `Validation` per allowed algorithm.** jsonwebtoken rejects a
  `Validation` whose algorithm list spans more than the key's family, so
  "RS256 or ES256" can't be one validation. Looking up the token's `alg` in
  that table also enforces the allow-list, before any key is fetched. A key
  whose JWK declares `alg` is only used with that algorithm.
* **JWKS are parsed key by key.** An encryption key or an algorithm the
  library doesn't know is skipped instead of failing the whole set.
* **Publishing fails closed.** A publish token without a tenant claim is
  rejected unless it carries the explicit any-tenant scope, so a
  misconfigured IdP that drops the tenant claim can't grant cross-tenant
  access.
* **Breaking API changes in this phase:** `Authenticator::authenticate`
  returns an `Identity` (recipient + expiry), and `publish_router` takes a
  `PublishAuthorizer` (`InsecureDevAuthenticator` implements both for
  development).
* **The exporter needs explicit buckets.** Without them,
  `metrics-exporter-prometheus` renders histograms as summaries, whose
  quantiles can't be summed across pods, so a cluster-wide p99 would be
  meaningless. The server sets `LATENCY_BUCKETS` for every `_seconds`
  metric and runs the recorder's upkeep itself, as `install_recorder`
  requires.
* **Relay leadership is reported by a drop guard.** Every way out of the
  leading loop (lease lost, shutdown) resets `relay_leader` to 0 and
  `relay_status()` to standby. The metrics test caught a shut-down node
  still claiming leadership, which would have made `sum(relay_leader)`
  read 2 during every rolling deploy. Each relay also reports 0 from the
  start, so "nobody leads" is a 0, not an absent series.
* **Group commit per tenant.** Durable writes queue per tenant
  in-process, before taking a pool connection. One writer task per busy
  tenant takes *everything* queued (up to `max_write_batch`, 500, and about
  4 MiB) and stores it in a single statement. That statement allocates N
  cursors, inserts the rows and inbox entries, and NOTIFYs the relay: one
  round trip without idempotency keys, five with them (lock, look up the
  keys, write). There is no timer. An idle tenant's write goes alone at
  once, and batches grow only while a previous one is in flight.
  Consequences and safeguards, each covered by a test:
  * *Isolation.* A tenant holds at most one connection per node, so a
    burst can't starve other tenants. A test holds one tenant's lock from
    outside, with a pool of two, and another tenant still writes within a
    second.
  * *Correct cursors.* Writes get consecutive cursors in queue order. A
    test checks each caller's reported cursor against the stored row and
    inbox entry.
  * *Idempotency.* Keys are checked under the tenant lock, against the
    table and within the batch: a second write with the same key in one
    batch is a duplicate of the first, with no gap and no split. This also
    holds across nodes.
  * *One bad write fails alone.* If the database refuses one write's data
    (SQLSTATE class 22/23, e.g. a NUL byte), the batch is retried write by
    write, so its neighbours succeed and no cursor is skipped. Timeouts and
    connection errors fail the whole batch instead, since retrying would
    only repeat them.
  * *Clear failure semantics.* A write the writer hasn't *taken* within
    `acquire_timeout` is withdrawn and reported as "tenant busy": it is
    never written later. Once taken, the caller waits for the real outcome,
    bounded by `statement_timeout`. A tenant's queue is capped at
    `max_queued_writes`, and writes beyond it are refused at once.
  * *Bounded memory.* Idle tenants are dropped from the queue map. If a
    writer task dies, its queued callers get an error instead of hanging,
    and the next write starts a fresh writer.

  Several *simultaneously* busy tenants still need one connection each:
  size the pool above the number of tenants you expect to burst at once.
* **The relay pipelines its publishes.** It used to publish a batch to
  Redis one event per round trip, which capped delivery near 1k events/s
  when Redis is 1 ms away. `publish_batch` sends up to 512 `PUBLISH`es per
  round trip on one connection, so order is kept. On failure the whole
  batch is retried, and receivers drop what they already have by cursor.
* **Targeted routing: subscribed before reading.** With Redis, each node
  subscribes only to the channels of users (and tenants) it has
  connections for. That adds a race the broadcast setup didn't have: an
  event published after the store read but before the `SUBSCRIBE` lands
  would be neither replayed nor received. So `connect` waits for the
  broker to confirm the subscription (`EventBroker::watch`) *before*
  reading the store. A test delays `watch` by 300 ms while events stream
  in. With the order reversed it loses exactly that window (e.g. cursors
  15–31); with the right order it loses nothing. One task keeps
  per-key reference counts. It batches concurrent watches into one
  `SUBSCRIBE` (reconnect storms), keeps a key for `engine.watch_linger_secs`
  (30) after its last connection (token refreshes, blips), and a failed
  watch refuses the connection and leaves no counts behind. During a Redis
  outage `watch` returns at once: the reconnect re-subscribes everything
  and reports `Interrupted`, whose resync covers the gap.
* **NATS: one subject per tenant, because order matters.** Redis targets
  single users because one Redis connection delivers every channel in
  publish order. async-nats gives each subscription its own channel, so the
  order *between* subscriptions is lost on the client. A user's direct
  events and their tenant's broadcasts share one cursor sequence. If they
  came in on two subscriptions, a later cursor could overtake an earlier
  one, and the connection would then skip the earlier one as already seen.
  With one subject per tenant, a tenant's events stay in order. Targeted
  mode filters to the watched keys locally.
* **NATS: `flush` is not a confirmation.** In async-nats, `flush` only
  empties the socket buffer. NatsBroker needs a real confirmation in three
  places: a `watch` that has taken effect (the engine reads the store right
  after), a relay batch the server accepted (the relay then moves its
  checkpoint), and re-subscriptions after a reconnect (the gap must be
  reported after them). For each, it sends a request to a subject nobody
  serves. The server answers "no responders" after processing everything
  sent before it on that connection. A test puts 200 ms of latency on the
  subscriber's connection only and publishes from another one: without the
  round trip in `watch`, the event is lost every time.
* **Kafka: no consumer group, offsets from now.** Every node needs every
  event, so each node reads all partitions itself. A consumer group would
  split them and add rebalance pauses. Each partition's end is read
  *before* `subscribe` returns, so nothing published afterwards is missed.
  Consumers wait when the dispatcher is busy instead of dropping, because
  Kafka keeps what isn't read yet. Falling behind retention (a test
  simulates it with `DeleteRecords`) is the one loss, and it is reported as
  `Lagged`.
* **Kafka: consumers never share a connection with publishing.** Kafka
  answers one connection's requests strictly in turn, and a fetch waits up
  to `fetch_max_wait` for data. The first version consumed through the
  publisher's partition client, so every produce to a quiet partition
  waited behind a pending fetch. The benchmark showed it: one tenant
  delivered 640 durable events/s with p50 6 s. Consumers now open their own
  partition clients. A test keeps 3 s fetches waiting and requires each
  publish to arrive within 500 ms; with the shared client restored, the
  first event took 2.5 s. Publishing uses group commit per partition, as
  the PostgreSQL store does: one writer per partition sends everything
  queued in one request. That gives no linger delay when idle and one
  request in flight, so order is kept. An earlier attempt used rskafka's
  `BatchProducer`, which lost 26 of 50,000 sends in the benchmark
  ("BroadcastOnce dropped without producing") and was replaced.
* **Kafka client: rskafka rather than rdkafka.** The design doc named
  `rust-rdkafka`. It wraps librdkafka (C) and would bring cmake, a C
  toolchain and OpenSSL into the Docker build. NotifyKit's pattern
  (produce to a partition, fetch from offsets, no groups) is exactly what
  the pure-Rust rskafka does. The partitioner is Kafka's murmur2, checked
  against Kafka's own test vectors, so outside producers keyed by tenant
  agree with it. Tested against Kafka 4.1 (KRaft).
* **Traces cross nodes through the event.** Each notification carries the
  W3C `traceparent` of the span that accepted it. It survives Redis and
  PostgreSQL but is never sent to clients. The relay *links* its publish
  span to every event in the batch, and each dispatching node *parents*
  its span on it. Spans carry tenant, event type and notification id, never
  user ids (traces often leave your infrastructure). The OTLP/HTTP exporter
  uses the blocking reqwest client, because the SDK's batch processor runs
  on its own threads, not on Tokio.
* **External delivery is a durable queue, in three stages.** The write
  that stores a notification also queues it for dispatch (a row in
  `dispatch_queue`, inside the same group-commit statement), so there is no
  window where it is stored but never sent, or sent but never stored.
  Workers on every node then claim queued notifications, ask each channel
  where they go, and record one `deliveries` row per destination; then
  claim due deliveries and send them. Sending happens outside any
  transaction: a slow SMTP server or webhook never holds a row lock.
* **Claims are leases, not locks.** A claim (`FOR UPDATE SKIP LOCKED`,
  then moving `next_attempt_at` or `available_at` past the lease) counts the
  attempt and returns at once. A worker that dies loses its claims when the
  lease expires, and the next claim is a new attempt: delivery is at least
  once, never zero. A completion only counts if its attempt number is the
  row's latest, so a worker that comes back late can't overwrite what its
  successor recorded. Attempts are cut off at three quarters of the lease,
  so a slow destination is abandoned before someone else may retry it.
* **Push fan-out happens in the database.** A push to a broadcast with
  100,000 registered devices is one `INSERT … SELECT` joining `devices`
  with the inbox (who is addressed), not 100,000 rows through Rust.
  Webhook endpoints and email addresses, known in memory, are bound as
  arrays.
* **A device token has one owner.** Registering a token for another user
  moves it and drops the previous owner's pending pushes to it. A
  reassignment that races a dispatch is caught when the delivery is
  claimed: the claim checks the device still belongs to the recipient. A
  provider saying a token is gone (`UNREGISTERED`, `410`) deletes it,
  unless it changed hands meanwhile.
* **Webhooks are configuration, not per-notification.** Endpoints, their
  secrets and what they subscribe to come from the server's config, so a
  publisher can't make the server call an arbitrary URL (no SSRF through
  the API). Requests follow [Standard Webhooks](https://www.standardwebhooks.com/)
  (`webhook-id` = the notification id on every retry, HMAC-SHA256
  `webhook-signature`), checked against the specification's own example,
  and redirects are never followed.
* **Email addresses come with the notification.** NotifyKit keeps no
  address book: the publisher knows its users' addresses and sends them
  with `channels.email`. Device tokens are different: apps hand them over
  with the user's token, so NotifyKit keeps them.
* Deferred until something consumes them: `RoutingStrategy` and
  `BrokerCapabilities`.

## Roadmap

| Phase | Scope                                                                    | State   |
|-------|--------------------------------------------------------------------------|---------|
| 1     | Workspace, domain model, traits, feature flags, in-memory broker/store   | done    |
| 2     | Axum SSE, registry, bounded queues, Redis Pub/Sub, multi-pod routing     | done    |
| 3     | PostgreSQL (SQLx), outbox + ordered relay, replay, idempotency           | done    |
| 3b    | Inbox + read/ack API, retention, send-in-your-transaction                | done    |
| 4     | JWT/OIDC authentication                                                  | done    |
| 4b    | Prometheus metrics                                                       | done    |
| 4c    | Targeted routing, OpenTelemetry tracing, benchmarks, Docker, Helm        | done    |
| —     | Group commit per tenant, pipelined relay publishing                      | done    |
| 5a    | WebSocket transport, gRPC API (Tonic)                                    | done    |
| 5b    | NATS and Kafka brokers                                                   | done    |
| 5c    | Client SDKs (TypeScript, Java, Go, Python, Dart), CORS                   | done    |
| 5d    | External delivery: webhooks, email, push (FCM, APNs); device registry    | done    |
| —     | OpenAPI 3.1 (Utoipa), execution roles (`api`, `gateway`, `worker`)       | done    |
| —     | Tenant-managed webhook endpoints (SSRF-guarded), secret rotation         | done    |
| —     | Pluggable backends: server registry (`Backends`), contract testkit       | done    |
| —     | Multi-node load test in containers, with crashes and partitions          | done    |

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all --check
```

The SDKs test against real servers through `sdks/harness/run.py` (it builds
`notifykit-server`, starts a dev and a JWT instance and fault-injecting
proxies, then runs the command):

```sh
cd sdks/typescript && npm install && npm test && npm run test:conformance
cd sdks/go         && python3 ../harness/run.py -- go test -race ./...
cd sdks/python     && python3 -m venv .venv && .venv/bin/pip install -e '.[dev]' \
                   && python3 ../harness/run.py -- .venv/bin/pytest -q
cd sdks/java       && python3 ../harness/run.py -- mvn test
cd sdks/dart       && dart pub get && python3 ../harness/run.py -- dart test
```

With `CHROME=/path/to/chromium`, the TypeScript (`npm run test:browser`) and
Dart (`test/browser_test.dart`) SDKs also run in a real browser, from
another origin than the servers.

The JWT HTTP tests need the `jwt` feature. `cargo test --workspace` enables
it through the server; on its own use `cargo test -p notifykit-axum --features jwt`.

The integration tests (`crates/notifykit-broker-redis/tests`,
`crates/notifykit-storage-postgres/tests`) start `redis:7-alpine` and
`postgres:16-alpine` with Testcontainers and need a running Docker daemon.
Testcontainers ignores Docker contexts, so with Colima, OrbStack or Rancher
Desktop point it at the socket first:

```sh
export DOCKER_HOST=$(docker context inspect -f '{{.Endpoints.docker.Host}}')
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option. Each SDK directory carries a
`LICENSE` with both.


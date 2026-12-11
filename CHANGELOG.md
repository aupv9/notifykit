# Changelog

All notable changes to NotifyKit are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions
follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before
1.0, a minor version may contain breaking changes; they are listed under
**Changed**.

## [0.1.0] - 2026-12-11

The first version.

### Added

* **Engine.** Durable and ephemeral notifications to a user, a list of
  users or a whole tenant; per-tenant cursors; replay from a cursor with no
  gap and no duplicate at the handover to live delivery; idempotency keys;
  bounded per-connection queues; retention.
* **Transports.** Server-Sent Events (`/v1/stream`), WebSocket (`/v1/ws`)
  with in-band token renewal, and gRPC (`Publish`, `Subscribe`).
* **Inbox.** Per-user inbox with read state, unread counts and "read all".
* **Stores.** In-memory, and PostgreSQL with an ordered outbox relay,
  per-tenant group commit, and `send_in` to commit a notification inside
  the application's own transaction.
* **Brokers.** In-memory, Redis (targeted or broadcast routing), NATS and
  Kafka; brokers report gaps and connections heal them from the store.
* **External delivery.** Webhooks (Standard Webhooks signatures), email
  over SMTP, and push through FCM and APNs, at least once with retries;
  a device registry; delivery reports; tenant-managed webhook endpoints
  with an SSRF guard and secret rotation; `notifykit-server check-push`.
* **Per-tenant limits** (`engine.limits`, Helm `limits`): a publish rate
  with a burst, and live connections, per tenant and node, with
  per-tenant overrides. Over a limit, publishing and opening a stream
  answer `429` with `Retry-After` (gRPC `RESOURCE_EXHAUSTED`), counted in
  `notifykit_notifications_rejected_total{reason="rate_limited"}` and
  `notifykit_connections_rejected_total{reason="tenant_limit"}`.
* **Authentication.** JWT with OIDC discovery, JWKS caching and rotation,
  or a shared HS256 secret; user and scoped service tokens; CORS and
  WebSocket origin checks.
* **Server.** `notifykit-server` with execution roles (`api`, `gateway`,
  `worker`), a backend registry for other stores and brokers, and the
  OpenAPI 3.1 document at `/v1/openapi.json`.
* **Observability.** Prometheus metrics, OpenTelemetry traces across nodes,
  25 alerts with a runbook, and a Grafana dashboard.
* **Deployment.** A distroless Docker image and a Helm chart (single or
  split by role, PodDisruptionBudget, HPA, ServiceMonitor, PrometheusRule,
  dashboard). A version tag publishes the image for linux/amd64 and
  linux/arm64 to `ghcr.io/aupv9/notifykit`, the chart to
  `oci://ghcr.io/aupv9/charts/notifykit`, and a GitHub release.
* **SDKs.** TypeScript, Go, Python (sync and asyncio), Java and
  Dart/Flutter, with a shared conformance suite run against real servers.
* **Testing.** `notifykit-testkit` contract tests for stores and brokers;
  `notifykit-bench`; a multi-node load test in containers with crashes,
  partitions and frozen nodes (`deploy/loadtest`); a k3d cluster with
  NotifyKit split by role behind Ferrum Gateway through the Kubernetes
  Gateway API (`deploy/ferrum`).
* **Documentation.** The README, a runbook, CONTRIBUTING, SECURITY and
  this changelog.

### Changed

* `Authenticator::authenticate` returns an `Identity` (recipient and
  expiry), and `publish_router` takes a `PublishAuthorizer`
  (`InsecureDevAuthenticator` implements both for development).
* `Channel::destinations` is async and returns a `Result`.
* `notifykit_server::run` returns `Result<(), RunError>`.
* `SendError::RateLimited` and `ConnectError::TooManyConnections` are new
  variants; `OutboxLease` has a `keep_alive` method (by default a no-op).

### Fixed

* Every HTTP connection cost about 1 MB, because each connection's copy of
  the router cloned the OpenAPI document; 1,000 open streams took about
  1 GB. It is now shared (about 45 KB per stream).
* The relay lock outlived a network partition of its holder when the
  partition hit mid-query (keepalives don't apply then). The lock
  connection now sets `tcp_user_timeout`; another node takes over in about
  25 s. Requires PostgreSQL 12 or later.
* A tenant's durable writes could wait as long as the kernel retransmits
  behind a database connection that went silent. A write batch now gives up
  after twice `statement_timeout` plus a second, and pool sessions end
  transactions left idle (`idle_in_transaction_session_timeout`).
* A node stopped accepting connections at about 1,000: containers start
  with a soft limit of 1,024 open files, and every client connection holds
  a socket. `notifykit-server` and `notifykit-bench` now raise the soft
  limit to the hard one at startup and log it.
* A frozen relay leader (a stopped process, a paused VM) kept the lease
  for as long as it was frozen, because its kernel still answered for the
  lock connection: durable events stopped going live meanwhile. PostgreSQL
  now ends the leader's session once it has been silent for
  `postgres.relay_idle_timeout_ms` (10 s; `idle_session_timeout`,
  PostgreSQL 14+), and another node takes over. A leader waiting on a
  failing broker keeps its lease alive.
* A resume cursor ahead of the store (after a restore from a backup) is
  refused with `400 invalid_last_event_id` instead of silently skipping
  notifications.

[0.1.0]: https://github.com/aupv9/notifykit/releases/tag/v0.1.0

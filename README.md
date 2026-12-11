<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-wordmark-dark.svg">
    <img src="assets/logo-wordmark.svg" alt="NotifyKit" width="320">
  </picture>
</h1>

**Real-time notifications for multi-tenant applications, written in Rust.**
Publish a notification once: NotifyKit stores it, streams it to the
recipient's open sessions over SSE, WebSocket or gRPC, keeps it in their
inbox, and delivers it to webhooks, email and push.

[![CI](https://github.com/aupv9/notifykit/actions/workflows/ci.yml/badge.svg)](https://github.com/aupv9/notifykit/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.94+](https://img.shields.io/badge/rust-1.94%2B-orange.svg)](rust-toolchain.toml)
[![Status: pre-1.0](https://img.shields.io/badge/status-pre--1.0-lightgrey.svg)](#project-status)

Run `notifykit-server` and integrate over HTTP from any language, or embed
the engine in an Axum application.

## Highlights

* **Delivery you can reason about.** Durable notifications are committed
  before they are acknowledged, delivered in per-tenant order across nodes,
  and replayed on reconnect from the client's last cursor: no gaps, no
  duplicates. Idempotency keys make publishing safe to retry.
* **Every transport.** Server-Sent Events, WebSocket with in-band token
  renewal, and gRPC; plus a per-user inbox with read state.
* **Beyond the browser.** Webhooks signed per Standard Webhooks, email over
  SMTP, and push through FCM and APNs, at least once, with retries.
  Tenants can manage their own webhook endpoints behind an SSRF guard.
* **Scales out.** PostgreSQL keeps the data; Redis, NATS or Kafka move
  events between nodes. One binary runs every role, or `api`, `gateway`
  and `worker` separately.
* **Secure by default.** JWT and OIDC (discovery, JWKS rotation), tenant
  isolation, scoped publishing tokens, CORS and WebSocket origin checks, and
  per-tenant limits on publishing rate and live connections.
* **Operable.** Prometheus metrics, 25 alerts with a runbook, a Grafana
  dashboard, OpenTelemetry traces across nodes, a Helm chart, and a
  multi-node load test that crashes and partitions nodes on purpose.
* **Clients included.** SDKs for TypeScript, Go, Python, Java and
  Dart/Flutter, tested against real servers with one conformance suite.

## How it works

```mermaid
flowchart LR
    publishers["Your services"] -- "POST /v1/notifications" --> api
    subgraph nk["NotifyKit"]
        api["api"]
        worker["worker<br/>(relay)"]
        gateway["gateway"]
    end
    api -- "commit" --> pg[("PostgreSQL")]
    pg -- "outbox, in order" --> worker
    worker -- "publish" --> broker[["Redis · NATS · Kafka"]]
    broker -- "fan-out" --> gateway
    gateway -- "SSE · WebSocket · gRPC" --> clients["Browsers and apps"]
    gateway -. "replay after cursor" .-> pg
    worker -- "webhooks · email · push" --> external["Endpoints · SMTP · FCM · APNs"]
```

A notification is stored before the publisher gets `202`. One node at a
time, the relay, publishes stored notifications to the broker in cursor
order; every gateway passes them to its connected recipients. A client that
reconnects sends its last cursor and gets what it missed from the store.

## Quick start

```sh
cargo run -p notifykit-server            # 127.0.0.1:8080, in memory, development auth
```

```sh
# Terminal 2: stream user-123's notifications
curl -N http://127.0.0.1:8080/v1/stream \
  -H 'x-notifykit-tenant: company-001' -H 'x-notifykit-user: user-123'

# Terminal 3: publish one
curl -s http://127.0.0.1:8080/v1/notifications -H 'content-type: application/json' -d '{
  "tenant_id": "company-001",
  "target": { "type": "user", "id": "user-123" },
  "event_type": "ORDER_COMPLETED",
  "delivery_mode": "durable",
  "payload": { "order_id": "SO123" }
}'
```

The stream prints `event: ORDER_COMPLETED` with the payload and an `id`; a
client that reconnects with `Last-Event-ID: <id>` resumes from there.

Each release publishes the server image (linux/amd64, linux/arm64) and the
Helm chart to GitHub's registry:

```sh
docker pull ghcr.io/aupv9/notifykit:0.1.0
helm install notifykit oci://ghcr.io/aupv9/charts/notifykit --version 0.1.0 \
  --namespace notifykit --create-namespace -f my-values.yaml
```

The chart expects PostgreSQL and Redis (or NATS, or Kafka); see its
[values](deploy/helm/notifykit/values.yaml).

From an application, use an SDK:

```ts
import { NotifyKit } from "@notifykit/client";

const notify = new NotifyKit({ baseUrl: "https://notify.example.com", token: () => auth.token() });
notify.subscribe({ onNotification: (n) => show(n.type, n.payload) });
```

There are SDKs for [TypeScript](sdks/typescript), [Go](sdks/go),
[Python](sdks/python), [Java](sdks/java) and [Dart/Flutter](sdks/dart). Other
languages can generate a REST client from the
[OpenAPI document](docs/openapi.json).

## Documentation

| Document | Covers |
|---|---|
| [SDKs](sdks/README.md) | TypeScript, Go, Python, Java, Dart: the shared contract |
| [OpenAPI](docs/openapi.json) | The HTTP API (OpenAPI 3.1), also served at `GET /v1/openapi.json` |
| [Runbook](docs/runbook.md) | What to do when an alert fires; upgrades, backups, failover |
| [Helm chart values](deploy/helm/notifykit/values.yaml) | Every deployment setting, commented |
| [Load test](deploy/loadtest/README.md) | A multi-node cluster in containers, with faults |

## Performance

On one laptop (single node, loopback), with PostgreSQL and Redis in a local
VM:

| Workload | Result |
|---|---|
| Durable, one tenant, PostgreSQL + Redis | 5,000 notifications/s, p99 45 ms |
| Ephemeral broadcast to 1,000 streams | 100,000 deliveries/s, p99 20 ms |
| Dispatch to one user among 100,000 connections | 302 ns (one core) |
| Relay leader crash, three nodes under load | another node takes over in about 1.5 s; nothing lost |

These are development-machine numbers, not a capacity plan. The
[multi-node load test](deploy/loadtest/README.md) shows how a cluster
behaves when nodes crash or lose the network.

## Project status

NotifyKit is **pre-1.0** (version 0.1.0): APIs and configuration may still
change. What has been verified, and what not yet:

* **Tested:** unit and integration tests against real PostgreSQL, Redis,
  NATS and Kafka in containers; contract tests for every store and broker;
  the SDKs' conformance suite against real servers; a multi-node load test
  with crashes, graceful stops, network partitions and frozen nodes.
* **Not yet:** a production deployment. Push is verified against faithful
  fakes of FCM and APNs only; run `notifykit-server check-push` with your
  credentials. Per-tenant limits are enforced by each node on its own, not
  across the cluster.
* **Published:** the server image and the Helm chart, on GitHub's
  registry. The crates and the SDK packages are not on crates.io, npm,
  PyPI, Maven Central or pub.dev yet; build them from this repository.

[CHANGELOG.md](CHANGELOG.md) lists what each version contains.

## Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md)
explains how to build, test (including the Docker-backed integration tests
and the SDK suites) and what a change needs. Report security issues
privately, as described in [SECURITY.md](SECURITY.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT), at your option. Each SDK directory carries a
`LICENSE` with both.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in this project by you, as defined in the
Apache-2.0 license, shall be dual licensed as above, without any additional
terms or conditions.

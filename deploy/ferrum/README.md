# NotifyKit behind Ferrum Gateway

A small k3d cluster (one server, one agent) running NotifyKit in split
roles, with [Ferrum Gateway](https://github.com/aupv9/ferrum-gateway) as
the edge proxy in place of ingress-nginx, through the Kubernetes Gateway
API.

`FERRUM_SRC` is a checkout of Ferrum at
[`8476a82`](https://github.com/aupv9/ferrum-gateway/commit/8476a82) or later; older versions
end streams after 30 s (see below).

```sh
FERRUM_SRC=~/src/ferrum-gateway deploy/ferrum/up.sh   # builds, loads and installs everything
deploy/ferrum/down.sh                                 # deletes the cluster
```

| File | |
|---|---|
| `up.sh` | creates the cluster (`k3d-notifykit`, without switching your kubectl context), builds and loads the images, installs Ferrum, PostgreSQL, Redis, NotifyKit and the routes |
| `backing.yaml` | PostgreSQL and Redis, one replica each, and the Secret with their URLs |
| `values.yaml` | NotifyKit chart values: split roles (1 api, 2 gateway, 2 worker), development auth |
| `gateway.yaml` | the `Gateway`, the routes, and a WebSocket Service |

Development auth (anyone may publish) keeps the test simple; never use it
outside a throwaway cluster.

## Routes

| Path | Route | Backend | Why |
|---|---|---|---|
| `/v1/stream` | `HTTPRoute`, `timeouts.request: 0s` | `notifykit-gateway:80` | an SSE response lasts as long as the client: no request deadline, only a 5-minute idle bound |
| `/v1/ws` | `HTTPRoute`, `timeouts.request: 0s` | `notifykit-gateway-ws:80` (`appProtocol: kubernetes.io/ws`) | Ferrum upgrades only to a backend port marked as WebSocket |
| `/notifykit.v1.Notifications/Publish` | `GRPCRoute` | `notifykit:9090` (h2c) | unary call |
| `/notifykit.v1.Notifications/Subscribe` | `GRPCRoute` | `notifykit-gateway:9090` (h2c) | a server stream; GRPCRoutes have no request deadline |
| everything else | `HTTPRoute` | `notifykit:80` | REST: publish, inbox, devices, reports, webhooks |

## Results

Measured in the cluster on one laptop (Colima VM, shared with other
clusters), with `notifykit-bench` running as a pod.

| Test | Result |
|---|---|
| Publish, SSE, WebSocket, gRPC Publish and Subscribe, inbox, OpenAPI through Ferrum | all work |
| SSE, WebSocket and gRPC Subscribe held open for 75 s, with the routes above | stay open, events arrive (before 8476a82: SSE and gRPC cut at 30 s) |
| 2,000 streams, 1,000 durable/s for 30 s, direct to the Services | PASS, p50 5.4 ms, p99 103 ms |
| The same through Ferrum | PASS, p50 3.1 ms, p99 83 ms: no measurable overhead |
| 60 s through Ferrum while deleting a NotifyKit gateway pod, the relay leader and a Ferrum data-plane pod | PASS: 60,000/60,000 delivered, none twice or out of order, 2,004 reconnects; p99 6.9 s during the reconnect storms |

## What the test found

**In NotifyKit (fixed): about 1,000 connections per pod.** Containers start
with a soft limit of 1,024 open files (hard limit 524,288 here), and the
server didn't raise it, so a gateway pod stopped accepting connections at
about a thousand. The server and the load generator now raise the soft
limit to the hard one at startup and log it (`open file limit
limit=524288`); Ferrum already does the same.

**In Ferrum (fixed in [`8476a82`](https://github.com/aupv9/ferrum-gateway/commit/8476a82),
[PR #1](https://github.com/aupv9/ferrum-gateway/pull/1)):**

1. **`timeouts.request: 0s` didn't disable the deadline (F-046).** The
   controller dropped `0s`, and the data plane then applied its 30 s
   default, so SSE streams ended after 30 s. `0s` now removes the request
   deadline; a stream silent for 5 minutes is still closed.
2. **gRPC streams ended after 30 s (F-047).** A `GRPCRoute` has no timeouts,
   so `Subscribe` hit the default and ended as an HTTP/2 reset (clients saw
   `UNKNOWN`). Platform GRPCRoutes now have no request deadline.

Before the fix, the routes here used `timeouts.request: 24h` and an
`HTTPRoute` for `Subscribe`. Still open in Ferrum:

* When an explicit deadline expires mid-stream on a gRPC call, clients get
  an HTTP/2 reset rather than `DEADLINE_EXCEEDED`. No route here sets one.
* WebSocket upgrades need a backend port with
  `appProtocol: kubernetes.io/ws`. NotifyKit serves REST, SSE and
  WebSocket on one port, so the test adds a second Service; a route-level
  switch would avoid it.

## Notes

* k3d nodes on Colima failed to pull from Docker Hub: their DNS answered
  `SERVFAIL` for the CDN's AAAA record. `up.sh` therefore pulls public
  images on the host and loads them into the nodes, saving each for the
  node's platform first (`k3d image import` can't export a multi-platform
  image by name).
* NotifyKit's Helm chart offers an `Ingress` only; with Ferrum the routes
  live in `gateway.yaml`. Gateway API support in the chart would make
  them a value.

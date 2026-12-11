# Multi-node load test

Runs a NotifyKit cluster in local containers: several nodes on PostgreSQL
and a broker, the load generator next to them, and optionally Prometheus
and Grafana with the Helm chart's alerts and dashboard. It measures
throughput and latency, and checks what was delivered: every scenario ends
with PASS or FAIL.

```sh
deploy/loadtest/run.sh up                  # build the images, start 3 nodes on Redis
deploy/loadtest/run.sh scenario all        # run every scenario, print a summary
deploy/loadtest/run.sh down                # remove the containers and volumes
```

Needs Docker with Compose v2.20 or later, and `jq` for the summary. With
`MONITORING=1`, `helm` is also needed, to render the chart's alerts.
Everything runs in the compose project `nk-load`: containers are named
`nk-load-*`. Only Prometheus and Grafana are published on the host, on
random loopback ports (`run.sh status` prints them).

## Settings

Set as environment variables for `up`:

| Variable | Default | |
|---|---|---|
| `NODES` | 3 | nodes running every role (`TOPOLOGY=all`) |
| `TOPOLOGY` | `all` | `split`: `API_NODES`, `GATEWAY_NODES` and `WORKER_NODES` (2 each), as the chart's split mode |
| `BROKER` | `redis` | `redis`, `nats` or `kafka` (single nodes) |
| `MONITORING` | 0 | 1: Prometheus (chart alerts) and Grafana (chart dashboard) |
| `NODE_CPUS`, `NODE_MEMORY` | 1, `1g` | limits per node |
| `BENCH_CPUS`, `PG_CPUS`, `BROKER_CPUS` | 2, 2, 1 | |
| `PG_POOL` | 20 | PostgreSQL connections per node |
| `SKIP_BUILD` | 0 | 1: reuse the images |

Switching broker or topology needs `down` first. `up` again with another
`NODES` rescales.

## Scenarios

`run.sh scenario <name> [flags]`; flags go to the load generator and
override the scenario's.

| Scenario | Load | Faults |
|---|---|---|
| `ephemeral` | 3,000 streams, 3,000/s to single users, 30 s | |
| `durable` | 3,000 streams over 10 tenants, 2,000/s durable, 30 s | |
| `broadcast` | 1,000 streams, 50 broadcasts/s (50,000 deliveries/s), 30 s | |
| `failover` | 2,000 streams, 1,000/s durable, 60 s | at 15 s the relay leader is killed (SIGKILL) for 15 s; at 40 s another node stops gracefully for 10 s |
| `partition` | as `failover` | at 10 s the relay leader is cut off the network for 30 s |
| `freeze` | as `failover`, 45 s | at 10 s the relay leader is frozen (`docker pause`) for 20 s |
| `all` | each of the above but `freeze` | |

Streams are spread over the nodes and publishes go round-robin to all of
them, so most deliveries cross nodes through the broker. Like browsers
behind a load balancer, a stream whose node goes away reconnects to the
next node with `Last-Event-ID`, and a failed publish is retried on the next
node, durable ones with an idempotency key.

A scenario **fails** if a stream never opened, a publish was not accepted,
an event arrived twice, out of order or at the wrong user, or a durable
event never arrived. Ephemeral events sent while a stream was reconnecting
are lost by design, and only reported.

Logs and results go to `deploy/loadtest/.out/`. `down` leaves the images
(`notifykit/server:loadtest`, `notifykit/bench:loadtest`) for the next run.

## Results

One laptop: Colima VM with 6 vCPUs, shared with other workloads. Nodes
limited to 1 CPU and 1 GiB each, PostgreSQL 16, single-node brokers. These
show behavior under faults, not capacity: the durable p99 varied from 39 to
191 ms between identical runs.

Redis, 3 nodes running every role (`scenario all`):

| Scenario | Delivered | p50 | p99 | max | Verdict |
|---|---|---|---|---|---|
| `ephemeral` | 2,997/s | 0.25 ms | 0.89 ms | 6.9 ms | PASS |
| `durable` | 1,997/s | 1.0 ms | 191 ms | 531 ms | PASS |
| `broadcast` | 50,030/s | 2.8 ms | 7.1 ms | 27 ms | PASS |
| `failover` | 999/s, 1,333 reconnects | 0.85 ms | 902 ms | 1.6 s | PASS |
| `partition` | 999/s | 1.8 ms | 24.8 s | 25.7 s | PASS |

Other setups (`durable` / `failover` p99, all PASS): NATS 57 ms / 422 ms,
Kafka 66 ms / 869 ms, `TOPOLOGY=split` on Redis 39 ms / 364 ms.

* **Crash of the relay leader:** another node takes the lease within about
  1.5 s (the p99 of the 5 s around the kill); no event lost, none twice.
* **Graceful stop:** its streams reconnect elsewhere and resume from their
  cursor; the p99 of those 5 s stays under 0.4 s.
* **Leader cut off the network:** durable events stop going live for about
  25 s, until PostgreSQL drops the vanished leader's session and its lock;
  streams on the cut-off node reconnect after their idle timeout (15 s) and
  replay. Nothing is lost.
* **Leader frozen** (`freeze`, PASS, p99 13.1 s, max 13.4 s): PostgreSQL
  ends the frozen leader's silent session after `relay_idle_timeout`
  (10 s), another node takes the lease, and durable events go live again
  about 12 s after the freeze, however long it lasts. Streams on the frozen
  node reconnect elsewhere after their idle timeout and replay (667
  reconnects). Nothing lost, nothing twice. Before the fix the lease
  stayed with the frozen node for all 20 s (p99 19.6 s).
* While a node is down, one publish every 2 s probes it, and its event
  shows up as a max of about 0.55 s (the failed attempt plus the retry).

## What it found

Four defects, all fixed, each with a regression test:

1. **About 1 MB per connection.** `axum::serve` gives every connection its
   own copy of the router's handlers, and the `/v1/openapi.json` handler
   owned the OpenAPI document. 1,000 open streams took about 1 GB, and the
   nodes (1 GiB limit) were OOM-killed when the first scenario opened its
   streams. The document is now shared: about 45 KB per stream
   (`notifykit-axum` test `connection_cost`).
2. **The relay lock outlived a partition.** TCP keepalives only probe an
   idle connection. The leader was cut off mid-query, with PostgreSQL's
   answer unacknowledged, so the kernel retransmitted instead: the lock
   stayed held until the partition healed (52 s), and would have for up to
   15 minutes had the node never come back. The lock connection now sets
   `tcp_user_timeout`, and the relay resumes about 25 s after the cut.
3. **A tenant's writes stuck behind a silent connection.** A group-commit
   batch waited 53 s for the answer to its `COMMIT`; `statement_timeout`
   can't fire when the server is unreachable. Every write of that tenant on
   that node failed meanwhile. A batch now gives up after twice
   `statement_timeout` plus 1 s (an idempotency key makes the retry safe),
   and pool sessions set `idle_in_transaction_session_timeout`, so a node
   cut off mid-transaction can't hold the tenant's cursor lock, which
   every node needs, for hours (`notifykit-storage-postgres` tests
   `a_write_gives_up_when_postgres_goes_silent`,
   `an_abandoned_transaction_frees_the_tenant`).
4. **A frozen leader kept the relay lease.** Paused with `docker pause`,
   the leader's kernel still answered for its lock connection, so neither
   keepalives nor `tcp_user_timeout` fired and durable events stopped going
   live for as long as it stayed frozen. The lock connection now sets
   `idle_session_timeout` (PostgreSQL 14+): a leader silent for
   `relay_idle_timeout` loses its session and the lock, and a live leader
   waiting on a failing broker keeps the lease alive
   (`notifykit-storage-postgres` tests
   `a_frozen_relay_leader_loses_the_lease`,
   `a_waiting_relay_leader_keeps_the_lease_alive`).

## By hand

```sh
run.sh bench --connections 5000 --rate 4000 --duration 60 --delivery durable --timeline 5
run.sh chaos kill leader 20         # kill the relay leader, restart it after 20 s
run.sh chaos pause stream 30        # freeze a node that serves streams
run.sh chaos partition nk-load-node-2 30
run.sh leader                       # which node holds the relay lease
```

`chaos` takes `kill` (SIGKILL), `stop` (SIGTERM, graceful), `pause`
(frozen: sockets stay open) or `partition` (off the network), and a target:
`leader`, `stream` (a node serving streams that isn't the leader) or a
container name. `notifykit-bench --help` lists the load generator's flags.

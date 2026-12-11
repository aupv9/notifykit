# NotifyKit runbook

What to do when a NotifyKit alert fires, and how to carry out routine
operations: upgrades, scaling, backups, failover, secret rotation.

* **Alerts** come from the Helm chart's PrometheusRule
  (`metrics.prometheusRule.enabled=true`). Each alert has a section below,
  named after it; with `metrics.prometheusRule.runbookUrl` set, the alert's
  `runbook_url` links straight to it.
* **Dashboard:** "NotifyKit" in Grafana (`metrics.grafanaDashboard.enabled=true`,
  or import `deploy/helm/notifykit/dashboards/notifykit.json`). Its rows
  follow this runbook: Overview, Publishing and API, Fan-out and
  connections, Store and relay, Channels, Brokers, Authentication.
* **Severities:** `critical` means users are affected now; `warning` means
  degraded or heading there; `info` is worth a look during working hours.

Examples use the release name `notifykit` in namespace `notifykit`; with
split roles the Deployments are `notifykit-api`, `notifykit-gateway` and
`notifykit-worker`, otherwise just `notifykit`.

## Contents

* [First steps in any incident](#first-steps-in-any-incident)
* Alerts
  * Availability: [NotifyKitDown](#notifykitdown),
    [NotifyKitNodeDown](#notifykitnodedown),
    [NotifyKitPublishFailing](#notifykitpublishfailing),
    [NotifyKitHttpErrors](#notifykithttperrors),
    [NotifyKitVersionSkew](#notifykitversionskew)
  * Delivery: [NotifyKitDeliveryLatencyHigh](#notifykitdeliverylatencyhigh),
    [NotifyKitSlowConsumers](#notifykitslowconsumers),
    [NotifyKitBrokerGaps](#notifykitbrokergaps)
  * Relay: [NotifyKitRelayLeaderMissing](#notifykitrelayleadermissing),
    [NotifyKitRelayLeaderDuplicated](#notifykitrelayleaderduplicated),
    [NotifyKitRelayLagging](#notifykitrelaylagging),
    [NotifyKitRelayErrors](#notifykitrelayerrors)
  * Store: [NotifyKitStoreErrors](#notifykitstoreerrors),
    [NotifyKitStoreSlow](#notifykitstoreslow),
    [NotifyKitPostgresPoolSaturated](#notifykitpostgrespoolsaturated),
    [NotifyKitTenantOverloaded](#notifykittenantoverloaded)
  * Channels: [NotifyKitChannelFailures](#notifykitchannelfailures),
    [NotifyKitChannelBacklog](#notifykitchannelbacklog),
    [NotifyKitChannelWorkerErrors](#notifykitchannelworkererrors)
  * Brokers: [NotifyKitRedisSubscriptionDown](#notifykitredissubscriptiondown),
    [NotifyKitNatsDisconnected](#notifykitnatsdisconnected),
    [NotifyKitKafkaConsumerLag](#notifykitkafkaconsumerlag),
    [NotifyKitKafkaOffsetReset](#notifykitkafkaoffsetreset)
  * Authentication: [NotifyKitForgedTokens](#notifykitforgedtokens),
    [NotifyKitJwksRefreshFailing](#notifykitjwksrefreshfailing)
* Procedures: [Deploying and upgrading](#deploying-and-upgrading),
  [Rolling back](#rolling-back), [Scaling](#scaling),
  [Backups and restore](#backups-and-restore),
  [Moving the relay](#moving-the-relay),
  [Broker outages](#broker-outages),
  [Rotating secrets](#rotating-secrets), [Retention](#retention)

## First steps in any incident

1. Open the dashboard's **Overview** row: nodes, open streams, accepted
   per second, delivery p99, relay leaders, versions.
2. Look at the pods and their recent restarts:

   ```sh
   kubectl -n notifykit get pods -l app.kubernetes.io/instance=notifykit
   kubectl -n notifykit describe pod <pod>          # OOMKilled? probes failing?
   kubectl -n notifykit logs deploy/notifykit --since=15m   # or -api, -gateway, -worker
   ```

   Logs are one line per event on stdout. For more detail on a node, add
   `RUST_LOG=info,notifykit=debug` through `extraEnv` (it restarts the pods).
3. `GET /healthz` answers `200` while the engine runs and `503` once it
   shuts down. The startup log line `engine started` shows the node's roles,
   its relay status (`Leading`, `Standby`, `Disabled`) and its channels.
4. A node's raw metrics:

   ```sh
   kubectl -n notifykit port-forward pod/<pod> 9464
   curl -s localhost:9464/metrics | grep '^notifykit_'
   ```

5. Delivery of one notification to webhooks, emails and pushes:
   `GET /v1/notifications/{id}/deliveries?tenant_id=…` with the publisher's
   token shows each delivery's state, attempts and `last_error`.

## Alerts

### NotifyKitDown

**Means:** Prometheus scrapes no healthy NotifyKit node for 2 minutes.

**Impact:** clients can't connect or resume; publishers get errors. Durable
notifications already stored are safe in PostgreSQL.

**Check:**

* `kubectl get pods`: are pods crash-looping? Their logs end with the
  startup error, for example:
  * `store = "…" is not available in this build`: a typo in `config.STORE`
    or `config.BROKER`.
  * `Backend(PoolTimedOut)`: PostgreSQL unreachable or wrong
    `NOTIFYKIT_POSTGRES__URL`.
  * a connection error from Redis, NATS or Kafka: the broker is unreachable.
  * an error fetching the issuer's discovery document or JWKS: the identity
    provider is unreachable (`auth.mode = jwt`).
  * `migration N was previously applied but is missing`: an older image is
    running against a newer schema; see [Rolling back](#rolling-back).
* If the pods are fine, the scrape is broken: `metrics.enabled`, the
  ServiceMonitor's labels, network policies to port 9464.

**Fix:** correct the configuration or restore the dependency; the pods
recover by themselves once they can start.

### NotifyKitNodeDown

**Means:** one node hasn't answered metrics scrapes for 5 minutes.

**Impact:** its streams were closed; clients reconnect to other nodes and
resume from their cursor. If it was the relay leader, another node takes
over: within seconds if the process died (its host closes the lock
connection), in about 25 s if the node vanished from the network
(PostgreSQL notices through keepalives and `tcp_user_timeout`). Meanwhile
durable notifications are stored but not live.

**Check:** `kubectl describe pod`: `OOMKilled` (each open stream has a
queue of up to `engine.connection_queue_capacity` events, 256 by default),
a failing liveness probe, a node being drained.

**Fix:** Kubernetes restarts it. If it was killed for memory, raise
`resources.limits.memory` or spread streams over more gateway replicas.

### NotifyKitPublishFailing

**Means:** `POST /v1/notifications` (or gRPC `Publish`) is refused because
the store (`reason="storage"`) or the broker (`reason="broker"`) is
failing.

**Impact:** publishers get `503 unavailable`. They should retry; durable
publishes with an idempotency key can be retried safely.

**Check:**

* The API logs: `failed to accept notification` lines carry the error.
* `storage`: see [NotifyKitStoreErrors](#notifykitstoreerrors),
  [NotifyKitPostgresPoolSaturated](#notifykitpostgrespoolsaturated) and
  [NotifyKitTenantOverloaded](#notifykittenantoverloaded) (a busy tenant's
  refusals count here too).
* `broker`: ephemeral notifications go straight to the broker. See the
  broker's alerts and [Broker outages](#broker-outages). Durable ones only
  need the store.

**Fix:** restore the failing dependency.

### NotifyKitHttpErrors

**Means:** more than `httpErrorRatio` (5 %) of API requests answer 5xx for
10 minutes.

**Check:** the dashboard's "HTTP requests by status" and "HTTP p99 by
route": which routes, which codes.

* `503` from `/v1/notifications`: see
  [NotifyKitPublishFailing](#notifykitpublishfailing).
* `503 shutting_down` during a rollout is expected and brief: pods refuse
  work while they stop.
* `503` from inbox or device routes: the store; see
  [NotifyKitStoreErrors](#notifykitstoreerrors).

**Fix:** follow the alert for the underlying cause.

### NotifyKitVersionSkew

**Means:** nodes of different versions have run side by side for an hour.

**Impact:** none by itself: the broker message format is versioned and
nodes skip versions they don't understand. It usually means a rollout
stopped halfway.

**Check:** `kubectl rollout status deploy/notifykit` (each role's
Deployment with split roles); pods stuck in `Pending` or failing to start.

**Fix:** finish the rollout or roll it back; see
[Deploying and upgrading](#deploying-and-upgrading).

### NotifyKitDeliveryLatencyHigh

**Means:** p99 from a notification's creation to its fan-out to streams is
above `deliveryLatencyP99Seconds` (1 s; the design target is 200 ms) for
10 minutes, for the `delivery` mode in the alert.

**Check, in this order:**

* `durable`: [relay lag](#notifykitrelaylagging) is part of it. With
  PostgreSQL, durable notifications go live only once the relay publishes
  them.
* Broker health: reconnects, consumer lag (Kafka), gaps.
* Gateway saturation: CPU of the gateway pods, open streams per node.
* Clock skew: the latency is measured on the fan-out node from the
  `created_at` stamped by the accepting node, so skew between nodes adds
  to it. Check NTP on the Kubernetes nodes.

**Fix:** scale gateways (`split.gateway.replicaCount` or the HPA), fix the
broker or the relay.

### NotifyKitSlowConsumers

**Means:** more than `evictionRatio` (5 %) of connections are closed
because their queue filled up.

**Impact:** clients reconnect and replay durable notifications, so nothing
durable is lost; ephemeral ones queued for them are. Reconnects add load.

**Check:** is it all clients (gateways overloaded: CPU, network) or some
(clients on slow networks, or bursts such as large broadcasts)?

**Fix:** scale gateways; or raise `engine.connection_queue_capacity`
(`NOTIFYKIT_ENGINE__CONNECTION_QUEUE_CAPACITY`, default 256), which costs
memory per stream during bursts.

### NotifyKitBrokerGaps

**Means:** the broker reported more than `brokerGapsPer15m` (5) possible
losses in 15 minutes. `kind="interrupted"`: a connection to the broker was
lost and restored. `kind="lagged"`: a node fell behind and messages were
dropped.

**Impact:** each gap makes every connection on that node re-read the store
from its position: durable notifications are recovered, ephemeral ones in
the gap are lost, and PostgreSQL gets a burst of reads.

**Check:** the dashboard's "Brokers" row (reconnects, drops, slow
consumers) and the broker's own health; for `lagged`, the CPU of the
affected nodes.

**Fix:** stabilise the broker or the network. For `lagged`, scale the
nodes or raise the broker's `buffer_capacity` (`[redis]`, `[nats]` or
`[kafka]`).

### NotifyKitRelayLeaderMissing

**Means:** no node holds the relay lease. Only nodes with the `worker` role
(or all roles) relay.

**Impact:** durable notifications are stored but not published live;
connected clients get them only when they reconnect or resume. Webhooks,
emails and pushes don't go through the relay and keep flowing if workers
run.

**Check:**

* Are worker pods running? With split roles, `notifykit-worker`.
* Their logs and `notifykit_relay_errors_total{stage="acquire"}`. The relay
  holds a **session-level advisory lock** in PostgreSQL. Behind a
  transaction-mode pooler (pgbouncer `pool_mode=transaction`) it can't hold
  it; connect directly or through a session-mode pooler.
* PostgreSQL reachable from the workers.

**Fix:** start workers or restore PostgreSQL access; a node takes the lease
within seconds of being able to.

### NotifyKitRelayLeaderDuplicated

**Means:** more than one node reports holding the relay lease.

**Impact:** durable notifications may be published twice and out of order;
connections drop the ones below their position, so some live deliveries are
missed (clients recover them on their next resume).

**Check:** which nodes report `notifykit_relay_leader = 1` ("Relay leader
by node"). Do they reach PostgreSQL through a transaction-mode pooler,
which breaks the advisory lock? Do two installations share one schema but
report under the same job?

**Fix:** connect the relay directly (or in session mode), then restart the
extra leaders (`kubectl delete pod <pod>`).

### NotifyKitRelayLagging

**Means:** p99 from creation to relay publish is above
`relayLagP99Seconds` (10 s) for 5 minutes.

**Impact:** live durable delivery is late by that much.

**Check:**

* "Relay published and errors": is it publishing at the rate durable
  notifications are accepted?
* [NotifyKitRelayErrors](#notifykitrelayerrors): failures make it retry.
* PostgreSQL latency ("Store p99 by operation") and the broker's publish
  path.
* A failover shows as a short spike: the new leader publishes the backlog.

**Fix:** remove the slowdown (database, broker). The relay can't be scaled
out (one leader by design), but it publishes in batches; a large backlog
after an outage drains by itself.

### NotifyKitRelayErrors

**Means:** the relay has been failing for 10 minutes at a `stage`:
`acquire` (taking the lease), `read` (reading the outbox), `publish`
(sending to the broker), `commit` (recording its progress), `keep_alive`
(holding the lease while the broker fails: another node took it).

**Impact:** it retries; until it succeeds, live durable delivery stalls.
Retried batches are re-published, and connections drop what they already
have by cursor.

**Check:** the worker logs. `acquire`, `read`, `commit`, `keep_alive`:
PostgreSQL; `publish`: the broker.

**Fix:** restore the dependency.

### NotifyKitStoreErrors

**Means:** store calls fail, by `operation` (`persist`, `replay`, `inbox`,
`mark_read`, `unread_count`, `prune`, `record_dispatched`,
`complete_deliveries`, `delivery_report`, `devices`).

**Check:** the logs of the failing nodes; PostgreSQL availability and its
own logs. Calls are cut at `postgres.statement_timeout_ms` (5 s) and wait
at most `postgres.acquire_timeout` (5 s) for a pooled connection.

**Fix:** restore PostgreSQL, or see
[NotifyKitPostgresPoolSaturated](#notifykitpostgrespoolsaturated) and
[NotifyKitStoreSlow](#notifykitstoreslow).

### NotifyKitStoreSlow

**Means:** p99 of a store `operation` is above `storeLatencyP99Seconds`
(1 s) for 10 minutes.

**Check:** in PostgreSQL, `pg_stat_activity` (long or blocked queries),
locks, CPU and I/O, autovacuum. Retention deletes old rows in batches of
5,000 every `engine.prune_interval_secs` (10 min); a first run after
enabling retention on a large table takes a while.

**Fix:** relieve the database (bigger instance, vacuum, fewer concurrent
callers). NotifyKit's indexes come with its migrations; don't drop them.

### NotifyKitPostgresPoolSaturated

**Means:** a node uses every connection of its pool
(`postgres.max_connections`, default 10) for 5 minutes.

**Impact:** callers wait for a connection and fail after
`postgres.acquire_timeout` (5 s).

**Check:** is the database slow (connections held longer), or is the load
simply higher?

**Fix:** if the database has headroom, raise
`NOTIFYKIT_POSTGRES__MAX_CONNECTIONS`. Budget: nodes × `max_connections`,
plus one connection per relay candidate, must stay below PostgreSQL's
`max_connections`. Otherwise fix the slowness first.

### NotifyKitTenantOverloaded

**Means:** durable writes of a tenant are refused because its queue is
full (`postgres.max_queued_writes`, 10,000) or didn't start within
`acquire_timeout`.

**Impact:** that tenant's publishers get `503`; other tenants are
unaffected (each tenant has its own write queue).

**Check:** metrics carry no tenant label. The API logs do: `failed to
accept notification` with `tenant … has … durable writes queued already`
or `… didn't start within …`.

**Fix:** have the tenant slow down or batch on its side. If the database
has headroom, raise `postgres.max_write_batch` (500; more writes per
statement) or `max_queued_writes`.

### NotifyKitChannelFailures

**Means:** more than `channelFailureRatio` (10 %) of a channel's attempts
are given up for good: the destination refused them permanently, or they
ran out of `channels.max_attempts` (10). Push tokens the provider calls
dead (`gone`) don't count.

**Check:** the delivery report of a few recent notifications (see
[First steps](#first-steps-in-any-incident)): `last_error` says why.

* `webhook`: the endpoint answers 4xx (wrong URL, auth, payload rejected).
  Tenants' own endpoints show their `wh_…` id; a tenant can fix or disable
  it through `/v1/webhooks`.
* `email`: permanent SMTP refusals (`550 user unknown`), or our
  credentials refused.
* `push`: misconfigured credentials or app; run
  `kubectl exec deploy/notifykit-worker -- notifykit-server check-push`.

**Fix:** correct the destination or the credentials.

### NotifyKitChannelBacklog

**Means:** p99 from a delivery becoming due to a worker picking it up is
above `channelQueueLagP99Seconds` (60 s) for 10 minutes.

**Check:** "Attempt duration p99": a slow destination holds worker slots
for up to its timeout. "Attempts by outcome": many retries add work.

**Fix:** more workers (`split.worker.replicaCount`, or the HPA on this
metric) or more slots per node (`NOTIFYKIT_CHANNELS__CONCURRENCY`, 64).
Keep `channels.lease_ms` (60 s) above every channel's timeout, or slow
attempts get claimed twice.

### NotifyKitChannelWorkerErrors

**Means:** a stage of the channel workers has been failing for 10 minutes:
`dispatch`, `claim`, `complete`, `destinations` (looking up a tenant's
webhook endpoints), `attempt`.

**Impact:** workers retry; deliveries wait. Nothing is lost: work stays
queued in the store.

**Check:** the worker logs; nearly always PostgreSQL.

**Fix:** see [NotifyKitStoreErrors](#notifykitstoreerrors).

### NotifyKitRedisSubscriptionDown

**Means:** a node has been without its Redis subscription for 2 minutes.

**Impact:** its clients get no live events from other nodes meanwhile.
When the subscription comes back, the node reports a gap and its
connections re-read the store: durable notifications arrive late,
ephemeral ones are lost.

**Check:** Redis availability, `NOTIFYKIT_REDIS__URL`, network policies.

**Fix:** restore Redis; nodes reconnect by themselves.

### NotifyKitNatsDisconnected

**Means:** a node has been disconnected from NATS for 2 minutes.

**Impact and fix:** as for
[NotifyKitRedisSubscriptionDown](#notifykitredissubscriptiondown), with
`NOTIFYKIT_NATS__URL`.

### NotifyKitKafkaConsumerLag

**Means:** a node is more than `kafkaConsumerLag` (10,000) records behind
on a partition for 10 minutes.

**Impact:** its clients get events late; nothing is lost while the records
are within the topic's retention.

**Check:** the node's CPU; Kafka's own latency; "Kafka and decoding
errors".

**Fix:** scale the nodes, or relieve Kafka. Don't add partitions while
nodes run: tenants move between partitions.

### NotifyKitKafkaOffsetReset

**Means:** a node fell behind the topic's retention: records were deleted
before it read them.

**Impact:** the node reported a gap; durable notifications were re-read
from the store, ephemeral ones in between are lost.

**Fix:** give the topic a longer `retention.ms`, or keep nodes from
falling that far behind (see
[NotifyKitKafkaConsumerLag](#notifykitkafkaconsumerlag)).

### NotifyKitForgedTokens

**Means:** more than `forgedTokensPerSecond` (1/s) tokens are rejected for
a bad signature or an unknown key, for 5 minutes.

**Check:**

* Right after a key rotation at the identity provider: tokens signed with
  the new key name a `kid` NotifyKit refetches the JWKS for, at most once
  per refresh interval; a burst of `unknown_key` that stops by itself is
  that.
* `auth.issuer` / `auth.jwks_url` point at the wrong identity provider or
  realm.
* Otherwise, someone is presenting forged tokens: look at the ingress logs
  for their source.

**Fix:** correct the configuration, or block the source at the ingress.

### NotifyKitJwksRefreshFailing

**Means:** fetching the identity provider's keys has failed for 30 minutes
without a single success.

**Impact:** none yet: cached keys still verify tokens. When the provider
rotates its keys, every user is locked out.

**Check:** from a pod, can the JWKS URL be reached (egress rules, DNS,
TLS)? The worker logs show the error.

**Fix:** restore access to the identity provider.

## Procedures

### Deploying and upgrading

* `helm upgrade` rolls pods one at a time. A stopping pod leaves the
  Service first (`preStop`), then closes its streams; clients reconnect to
  other pods and resume from their cursor.
* **Database migrations** run when a node starts (`postgres.migrate`, on by
  default), serialised across nodes by an advisory lock. They are forward
  only: **take a backup before upgrading** to a version that adds one (the
  release notes say so; `crates/notifykit-storage-postgres/migrations/`
  lists them).
* Nodes of the old and new version can run together during the rollout:
  broker messages carry a format version.
* Watch the dashboard during the rollout: Versions, HTTP 5xx, delivery
  p99, relay leaders.

### Rolling back

* Without a migration in between: `helm rollback notifykit <revision>`.
* Across a migration: the older image refuses to start with `migration N
  was previously applied but is missing in the resolved migrations`. Every
  migration so far adds tables or columns, so the older version can run on
  the newer schema with `NOTIFYKIT_POSTGRES__MIGRATE=false`:

  ```sh
  helm rollback notifykit <revision>
  helm upgrade notifykit deploy/helm/notifykit --reuse-values \
    --set config.POSTGRES__MIGRATE=false
  ```

  Turn it back on with the next upgrade. If a migration ever changes or
  removes something, its release notes say so, and rolling back means
  restoring the backup.

### Scaling

| Role | Scale on | How |
|---|---|---|
| `api` | CPU, request rate | `split.api.replicaCount` or `split.api.autoscaling` |
| `gateway` | open streams (`notifykit_connections_active`), memory | `split.gateway.*` |
| `worker` | `notifykit_channel_queue_lag_seconds` | `split.worker.*`; one of them relays at a time |

Without split roles every replica does everything (`replicaCount`,
`autoscaling`). Each node opens up to `postgres.max_connections`
connections to PostgreSQL; keep the total within the database's limit.

### Backups and restore

Everything durable lives in one PostgreSQL schema (`notifykit` by default):
`notifications`, `inbox`, `read_marks`, `read_cursors`, `tenant_heads`,
`relay_checkpoints`, `dispatch_queue`, `deliveries`, `devices`,
`webhook_endpoints`, and `_notifykit_migrations`. Brokers hold nothing
that needs a backup.

```sh
pg_dump --schema=notifykit --format=custom -f notifykit.dump "$DATABASE_URL"
```

Prefer continuous archiving (point-in-time recovery) if the database
offers it: anything after the last backup is lost on restore.

**After a restore, clients' saved cursors may be ahead of the store.** A
cursor handed out after the backup was taken is higher than anything the
restored database has. NotifyKit refuses such a cursor (`400
invalid_last_event_id` on streams and WebSockets, `INVALID_ARGUMENT` on
gRPC): the SDKs then reconnect without it and report the stream as not
resumed, so apps reload their inbox. Clients of your own should do the
same. Expect a burst of these `400`s on `/v1/stream` right after a
restore; it fades as clients reconnect.

Data from after the backup point is lost: notifications, read marks,
devices and webhook endpoints registered since then.

### Moving the relay

The relay moves by itself when its node dies. To move it deliberately
(say, to drain a Kubernetes node), delete the leading pod; another worker
takes the lease within seconds and continues from the stored checkpoint.
The leader is the pod with `notifykit_relay_leader = 1`, or with `relay =
Leading` in its startup log.

### Broker outages

| Broker | During the outage | Afterwards |
|---|---|---|
| Redis, NATS | Events between nodes are lost; each node's own clients still get what that node accepts | Nodes report a gap: durable notifications are re-read from the store; ephemeral ones in between are lost |
| Kafka | Events wait in Kafka | Nodes resume from their offsets: late, not lost (unless retention passed) |

Publishing durable notifications keeps working throughout: they only need
PostgreSQL. Ephemeral publishes fail while the broker is down
([NotifyKitPublishFailing](#notifykitpublishfailing), `reason="broker"`).

### Rotating secrets

| Secret | How |
|---|---|
| Identity provider signing keys (`auth.mode = jwt`) | Rotate at the provider and keep the old key published until tokens signed with it expire. NotifyKit fetches keys it doesn't know (at most once per refresh interval). |
| `auth.hs256_secret` | Takes effect on restart, and tokens signed with the old secret fail at once: rotate together with the token issuer, in a quiet window. |
| Static webhook secrets (`channels.webhooks[].secret`) | One secret per endpoint: have the receiver accept both the old and the new one, change the Secret, restart, then drop the old one at the receiver. |
| Tenants' webhook secrets | `POST /v1/webhooks/{id}/rotate-secret` with `grace_secs`: both secrets sign meanwhile. |
| FCM service account, APNs key | Update the Secret (`NOTIFYKIT_CHANNELS__FCM__SERVICE_ACCOUNT_JSON`, `NOTIFYKIT_CHANNELS__APNS__KEY`), restart, then `notifykit-server check-push`. |
| PostgreSQL, Redis, NATS, Kafka, SMTP passwords | Add the new credential at the service, update the Secret, `kubectl rollout restart`, then remove the old one. |

### Retention

`engine.retention_secs` (30 days; `0` keeps everything) applies on the
relay leader's next prune run (every `engine.prune_interval_secs`, 10 min,
5,000 rows at a time). Notifications the relay hasn't published yet are
never pruned. Lowering it deletes data for good, and clients resuming from
a cursor older than the window miss what was pruned (they should reload
their inbox). `notifykit_pruned_total` shows it at work.

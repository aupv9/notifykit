//! SQL text, schema-qualified once at startup.
//!
//! Every statement names its schema explicitly instead of relying on
//! `search_path`, so it behaves the same on any connection, including one an
//! application hands us inside its own transaction.

use notifykit_core::StorageError;

/// Columns needed to rebuild a `NotificationEvent` (see `row::EventRow`).
const EVENT_COLUMNS: &str = "n.id, n.seq, n.tenant_id, n.target, n.event_type, \
     n.payload::text AS payload, n.created_at, n.trace_context";

pub(crate) struct Sql {
    pub lock_head: String,
    pub find_by_keys: String,
    pub write_batch: String,
    pub replay: String,
    pub head: String,
    pub try_lock: &'static str,
    pub pending: String,
    pub checkpoint: String,
    pub inbox: String,
    pub unread_count: String,
    pub mark_read: String,
    pub mark_all_read: String,
    pub prune: String,
    pub claim_dispatches: String,
    pub record_dispatched: String,
    pub claim_deliveries: String,
    pub stale_deliveries: String,
    pub complete: String,
    pub report_head: String,
    pub report_rows: String,
    pub register_device: String,
    pub unregister_device: String,
    pub devices: String,
    pub lock_webhooks: &'static str,
    pub count_webhooks: String,
    pub insert_webhook: String,
    pub list_webhooks: String,
    pub get_webhook: String,
    pub update_webhook: String,
    pub delete_webhook: String,
}

const WEBHOOK_COLUMNS: &str = "tenant_id, id, url, description, event_types, enabled, secret, \
     previous_secret, previous_secret_expires_at, created_at, updated_at";

/// `$platform:$token` destination split back into the `devices` key.
const DEVICE_PLATFORM: &str = "left(c.destination, position(':' in c.destination) - 1)";
const DEVICE_TOKEN: &str = "substr(c.destination, position(':' in c.destination) + 1)";

impl Sql {
    pub fn new(schema: &str) -> Self {
        let s = schema;
        Self {
            // Takes the tenant's row lock until commit without moving the
            // cursor, so idempotency keys can be checked before allocating.
            lock_head: format!(
                "INSERT INTO {s}.tenant_heads AS h (tenant_id, last_cursor) VALUES ($1, 0) \
                 ON CONFLICT (tenant_id) DO UPDATE SET last_cursor = h.last_cursor"
            ),
            find_by_keys: format!(
                "SELECT n.idempotency_key, {EVENT_COLUMNS} FROM {s}.notifications n \
                 WHERE n.tenant_id = $1 AND n.idempotency_key = ANY($2::text[])"
            ),
            // A whole batch of one tenant in one statement, hence one
            // implicit transaction and one round trip:
            // * `head` takes the tenant's row lock (held until commit, so
            //   cursors become visible in order) and allocates $2 cursors;
            //   writes get base+1 ..= base+$2 in array order.
            // * Data-modifying CTEs always run to completion, referenced or not.
            // * pg_notify is delivered at commit, and only if it commits.
            write_batch: format!(
                "WITH head AS ( \
                   INSERT INTO {s}.tenant_heads AS h (tenant_id, last_cursor) VALUES ($1, $2) \
                   ON CONFLICT (tenant_id) DO UPDATE SET last_cursor = h.last_cursor + $2 \
                   RETURNING last_cursor - $2 AS base \
                 ), events AS ( \
                   INSERT INTO {s}.notifications \
                     (tenant_id, seq, id, target, is_broadcast, event_type, payload, \
                      idempotency_key, created_at, trace_context, channels) \
                   SELECT $1, head.base + e.ord, e.id, e.target::jsonb, e.is_broadcast, \
                          e.event_type, e.payload::json, e.idempotency_key, e.created_at, \
                          e.trace_context, e.channels::json \
                   FROM head, unnest($3::uuid[], $4::text[], $5::bool[], $6::text[], \
                                     $7::text[], $8::text[], $9::timestamptz[], $10::text[], \
                                     $14::text[]) \
                     WITH ORDINALITY AS e(id, target, is_broadcast, event_type, payload, \
                                          idempotency_key, created_at, trace_context, \
                                          channels, ord) \
                 ), inbox AS ( \
                   INSERT INTO {s}.inbox (tenant_id, user_id, seq) \
                   SELECT $1, u.user_id, head.base + u.ord \
                   FROM head, unnest($11::text[], $12::int8[]) AS u(user_id, ord) \
                 ), dispatch AS ( \
                   INSERT INTO {s}.dispatch_queue (tenant_id, seq, available_at) \
                   SELECT $1, head.base + d.ord, now() \
                   FROM head, unnest($14::text[]) WITH ORDINALITY AS d(channels, ord) \
                   WHERE d.channels IS NOT NULL \
                 ) \
                 SELECT head.base FROM head, LATERAL (SELECT pg_notify($13, '')) AS woke"
            ),
            // Each branch reads at most $4 rows from an index, so the cost
            // depends on the page size, not on how busy the tenant is.
            replay: format!(
                "WITH picked AS ( \
                   (SELECT seq FROM {s}.inbox \
                    WHERE tenant_id = $1 AND user_id = $2 AND seq > $3 ORDER BY seq LIMIT $4) \
                   UNION \
                   (SELECT seq FROM {s}.notifications \
                    WHERE tenant_id = $1 AND is_broadcast AND seq > $3 ORDER BY seq LIMIT $4) \
                 ) \
                 SELECT {EVENT_COLUMNS} FROM {s}.notifications n \
                 JOIN (SELECT seq FROM picked ORDER BY seq LIMIT $4) p \
                   ON n.tenant_id = $1 AND n.seq = p.seq \
                 ORDER BY n.seq"
            ),
            head: format!("SELECT last_cursor FROM {s}.tenant_heads WHERE tenant_id = $1"),
            try_lock: "SELECT pg_try_advisory_lock($1)",
            // Tenants with unpublished events, least recently relayed first so
            // a tenant with a huge backlog can't starve the others; then up to
            // $2 events of each, in cursor order.
            pending: format!(
                "SELECT {EVENT_COLUMNS} FROM ( \
                   SELECT h.tenant_id, COALESCE(c.relayed_cursor, 0) AS relayed \
                   FROM {s}.tenant_heads h \
                   LEFT JOIN {s}.relay_checkpoints c ON c.tenant_id = h.tenant_id \
                   WHERE h.last_cursor > COALESCE(c.relayed_cursor, 0) \
                   ORDER BY c.relayed_at ASC NULLS FIRST \
                   LIMIT $1 \
                 ) p \
                 CROSS JOIN LATERAL ( \
                   SELECT * FROM {s}.notifications n \
                   WHERE n.tenant_id = p.tenant_id AND n.seq > p.relayed \
                   ORDER BY n.seq LIMIT $2 \
                 ) n \
                 ORDER BY n.tenant_id, n.seq"
            ),
            inbox: inbox(s),
            unread_count: unread_count(s),
            mark_read: format!(
                "WITH target AS ( \
                   SELECT n.seq FROM {s}.notifications n \
                   WHERE n.tenant_id = $1 AND n.id = $3 \
                     AND (n.is_broadcast OR EXISTS ( \
                       SELECT 1 FROM {s}.inbox i \
                       WHERE i.tenant_id = $1 AND i.user_id = $2 AND i.seq = n.seq)) \
                 ), marked AS ( \
                   INSERT INTO {s}.read_marks (tenant_id, user_id, seq, read_at) \
                   SELECT $1, $2, seq, now() FROM target \
                   ON CONFLICT DO NOTHING \
                 ) \
                 SELECT EXISTS (SELECT 1 FROM target)"
            ),
            // The watermark never exceeds the tenant head, so a cursor from
            // the future can't mark notifications that don't exist yet.
            mark_all_read: format!(
                "WITH head AS ( \
                   SELECT COALESCE((SELECT last_cursor FROM {s}.tenant_heads WHERE tenant_id = $1), 0) AS seq \
                 ), upserted AS ( \
                   INSERT INTO {s}.read_cursors AS c (tenant_id, user_id, read_through, updated_at) \
                   SELECT $1, $2, LEAST(COALESCE($3::bigint, head.seq), head.seq), now() FROM head \
                   ON CONFLICT (tenant_id, user_id) DO UPDATE \
                   SET read_through = GREATEST(c.read_through, EXCLUDED.read_through), updated_at = now() \
                   RETURNING read_through \
                 ), cleaned AS ( \
                   DELETE FROM {s}.read_marks m USING upserted u \
                   WHERE m.tenant_id = $1 AND m.user_id = $2 AND m.seq <= u.read_through \
                 ) \
                 SELECT read_through FROM upserted"
            ),
            // Bounded batch; only rows the relay already published.
            prune: format!(
                "WITH doomed AS ( \
                   SELECT n.tenant_id, n.seq FROM {s}.notifications n \
                   JOIN {s}.relay_checkpoints c ON c.tenant_id = n.tenant_id \
                   WHERE n.created_at < $1 AND n.seq <= c.relayed_cursor \
                   LIMIT $2 \
                 ), gone AS ( \
                   DELETE FROM {s}.notifications n USING doomed d \
                   WHERE n.tenant_id = d.tenant_id AND n.seq = d.seq \
                   RETURNING n.tenant_id, n.seq \
                 ), inbox_gone AS ( \
                   DELETE FROM {s}.inbox i USING gone g \
                   WHERE i.tenant_id = g.tenant_id AND i.seq = g.seq \
                 ), marks_gone AS ( \
                   DELETE FROM {s}.read_marks m USING gone g \
                   WHERE m.tenant_id = g.tenant_id AND m.seq = g.seq \
                 ), dispatch_gone AS ( \
                   DELETE FROM {s}.dispatch_queue q USING gone g \
                   WHERE q.tenant_id = g.tenant_id AND q.seq = g.seq \
                 ), deliveries_gone AS ( \
                   DELETE FROM {s}.deliveries d USING gone g \
                   WHERE d.tenant_id = g.tenant_id AND d.seq = g.seq \
                 ) \
                 SELECT count(*) FROM gone"
            ),
            // Claims are leases: the row stays, with available_at moved past
            // the lease. SKIP LOCKED lets several workers claim at once.
            claim_dispatches: format!(
                "WITH due AS ( \
                   SELECT tenant_id, seq FROM {s}.dispatch_queue \
                   WHERE available_at <= now() ORDER BY available_at LIMIT $1 \
                   FOR UPDATE SKIP LOCKED \
                 ), claimed AS ( \
                   UPDATE {s}.dispatch_queue q \
                   SET available_at = now() + $2 * interval '1 millisecond' \
                   FROM due WHERE q.tenant_id = due.tenant_id AND q.seq = due.seq \
                   RETURNING q.tenant_id, q.seq \
                 ) \
                 SELECT {EVENT_COLUMNS}, n.channels::text AS channels \
                 FROM claimed c JOIN {s}.notifications n \
                   ON n.tenant_id = c.tenant_id AND n.seq = c.seq"
            ),
            // Fixed destinations come as arrays; device destinations are
            // expanded here, from the inbox (who is addressed) or the whole
            // tenant (broadcasts), so a large fan-out never leaves the server.
            record_dispatched: format!(
                "WITH fixed AS ( \
                   INSERT INTO {s}.deliveries (tenant_id, seq, channel, destination, state, \
                     attempts, next_attempt_at, created_at, updated_at) \
                   SELECT f.tenant_id, f.seq, f.channel, f.destination, 'pending', 0, now(), now(), now() \
                   FROM unnest($1::text[], $2::int8[], $3::text[], $4::text[]) \
                     AS f(tenant_id, seq, channel, destination) \
                   ON CONFLICT (tenant_id, seq, channel, destination) DO NOTHING \
                 ), to_devices AS ( \
                   INSERT INTO {s}.deliveries (tenant_id, seq, channel, destination, recipient, \
                     state, attempts, next_attempt_at, created_at, updated_at) \
                   SELECT x.tenant_id, x.seq, x.channel, v.platform || ':' || v.token, v.user_id, \
                          'pending', 0, now(), now(), now() \
                   FROM unnest($5::text[], $6::int8[], $7::text[]) AS x(tenant_id, seq, channel) \
                   JOIN {s}.notifications n ON n.tenant_id = x.tenant_id AND n.seq = x.seq \
                   JOIN {s}.devices v ON v.tenant_id = x.tenant_id \
                   WHERE n.is_broadcast OR EXISTS ( \
                     SELECT 1 FROM {s}.inbox i \
                     WHERE i.tenant_id = x.tenant_id AND i.seq = x.seq AND i.user_id = v.user_id) \
                   ON CONFLICT (tenant_id, seq, channel, destination) DO NOTHING \
                 ), done AS ( \
                   DELETE FROM {s}.dispatch_queue q \
                   USING unnest($8::text[], $9::int8[]) AS k(tenant_id, seq) \
                   WHERE q.tenant_id = k.tenant_id AND q.seq = k.seq \
                 ) \
                 SELECT 1"
            ),
            // Each claim counts an attempt and leases the row. `owned` is
            // false for a device delivery whose device has changed hands
            // since it was dispatched.
            claim_deliveries: format!(
                "WITH due AS ( \
                   SELECT id, next_attempt_at AS due_at FROM {s}.deliveries \
                   WHERE state = 'pending' AND next_attempt_at <= now() \
                   ORDER BY next_attempt_at LIMIT $1 \
                   FOR UPDATE SKIP LOCKED \
                 ), c AS ( \
                   UPDATE {s}.deliveries d \
                   SET attempts = d.attempts + 1, \
                       next_attempt_at = now() + $2 * interval '1 millisecond', updated_at = now() \
                   FROM due WHERE d.id = due.id \
                   RETURNING d.id, d.tenant_id, d.seq, d.channel, d.destination, d.recipient, \
                             d.attempts, due.due_at \
                 ) \
                 SELECT c.id AS delivery_id, c.channel, c.destination, c.recipient, c.attempts, \
                        c.due_at, \
                        (c.recipient IS NULL OR EXISTS ( \
                          SELECT 1 FROM {s}.devices v \
                          WHERE v.platform = {DEVICE_PLATFORM} AND v.token = {DEVICE_TOKEN} \
                            AND v.tenant_id = c.tenant_id AND v.user_id = c.recipient)) AS owned, \
                        {EVENT_COLUMNS}, n.channels::text AS channels \
                 FROM c JOIN {s}.notifications n ON n.tenant_id = c.tenant_id AND n.seq = c.seq"
            ),
            stale_deliveries: format!(
                "UPDATE {s}.deliveries SET state = 'failed', updated_at = now(), \
                   last_error = 'the device was registered by another user' \
                 WHERE id = ANY($1::int8[]) AND state = 'pending'"
            ),
            // Only the latest claim may complete a delivery. A device the
            // provider called gone is forgotten, if its owner hasn't changed.
            complete: format!(
                "WITH c AS ( \
                   UPDATE {s}.deliveries d SET \
                     state = u.state, \
                     next_attempt_at = COALESCE(u.next_attempt_at, d.next_attempt_at), \
                     last_error = u.error, \
                     delivered_at = CASE WHEN u.state = 'delivered' THEN now() END, \
                     updated_at = now() \
                   FROM unnest($1::int8[], $2::int4[], $3::text[], $4::timestamptz[], \
                               $5::text[], $6::bool[]) \
                     AS u(id, attempt, state, next_attempt_at, error, gone) \
                   WHERE d.id = u.id AND d.attempts = u.attempt AND d.state = 'pending' \
                   RETURNING d.tenant_id, d.destination, d.recipient, u.gone \
                 ), forgotten AS ( \
                   DELETE FROM {s}.devices v USING c \
                   WHERE c.gone AND c.recipient IS NOT NULL \
                     AND v.platform = {DEVICE_PLATFORM} AND v.token = {DEVICE_TOKEN} \
                     AND v.tenant_id = c.tenant_id AND v.user_id = c.recipient \
                 ) \
                 SELECT count(*) FROM c"
            ),
            report_head: format!(
                "SELECT n.seq, EXISTS ( \
                   SELECT 1 FROM {s}.dispatch_queue q \
                   WHERE q.tenant_id = n.tenant_id AND q.seq = n.seq) AS dispatching \
                 FROM {s}.notifications n WHERE n.tenant_id = $1 AND n.id = $2"
            ),
            report_rows: format!(
                "SELECT channel, destination, recipient, state, attempts, last_error, \
                        next_attempt_at, delivered_at \
                 FROM {s}.deliveries WHERE tenant_id = $1 AND seq = $2 \
                 ORDER BY channel, destination"
            ),
            // A token moving to another user takes nothing of the previous
            // owner's with it.
            register_device: format!(
                "WITH dropped AS ( \
                   DELETE FROM {s}.deliveries d \
                   WHERE d.state = 'pending' AND d.recipient IS NOT NULL \
                     AND d.destination = $1 || ':' || $2 \
                     AND (d.tenant_id, d.recipient) IS DISTINCT FROM ($3, $4) \
                 ) \
                 INSERT INTO {s}.devices AS v (platform, token, tenant_id, user_id, registered_at) \
                 VALUES ($1, $2, $3, $4, now()) \
                 ON CONFLICT (platform, token) DO UPDATE \
                 SET tenant_id = EXCLUDED.tenant_id, user_id = EXCLUDED.user_id, \
                     registered_at = now()"
            ),
            unregister_device: format!(
                "WITH gone AS ( \
                   DELETE FROM {s}.devices \
                   WHERE platform = $1 AND token = $2 AND tenant_id = $3 AND user_id = $4 \
                   RETURNING platform \
                 ), dropped AS ( \
                   DELETE FROM {s}.deliveries d USING gone \
                   WHERE d.state = 'pending' AND d.recipient IS NOT NULL \
                     AND d.destination = $1 || ':' || $2 \
                 ) \
                 SELECT EXISTS (SELECT 1 FROM gone)"
            ),
            devices: format!(
                "SELECT platform, token, registered_at FROM {s}.devices \
                 WHERE tenant_id = $1 AND user_id = $2 ORDER BY registered_at"
            ),
            lock_webhooks: "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            count_webhooks: format!(
                "SELECT count(*) FROM {s}.webhook_endpoints WHERE tenant_id = $1"
            ),
            insert_webhook: format!(
                "INSERT INTO {s}.webhook_endpoints ({WEBHOOK_COLUMNS}) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)"
            ),
            list_webhooks: format!(
                "SELECT {WEBHOOK_COLUMNS} FROM {s}.webhook_endpoints WHERE tenant_id = $1 \
                 ORDER BY created_at, id"
            ),
            get_webhook: format!(
                "SELECT {WEBHOOK_COLUMNS} FROM {s}.webhook_endpoints WHERE tenant_id = $1 AND id = $2"
            ),
            // Optimistic: only if nobody changed it since it was read.
            update_webhook: format!(
                "UPDATE {s}.webhook_endpoints SET url = $3, description = $4, event_types = $5, \
                   enabled = $6, secret = $7, previous_secret = $8, \
                   previous_secret_expires_at = $9, updated_at = $10 \
                 WHERE tenant_id = $1 AND id = $2 AND updated_at = $11"
            ),
            delete_webhook: format!(
                "DELETE FROM {s}.webhook_endpoints WHERE tenant_id = $1 AND id = $2"
            ),
            checkpoint: format!(
                "INSERT INTO {s}.relay_checkpoints AS c (tenant_id, relayed_cursor, relayed_at) \
                 SELECT tenant_id, relayed_cursor, now() \
                 FROM unnest($1::text[], $2::bigint[]) AS u(tenant_id, relayed_cursor) \
                 ON CONFLICT (tenant_id) DO UPDATE \
                 SET relayed_cursor = GREATEST(c.relayed_cursor, EXCLUDED.relayed_cursor), \
                     relayed_at = now()"
            ),
        }
    }
}

/// `$1` tenant, `$2` user: the user's "read all" watermark, 0 if none.
fn read_through(s: &str) -> String {
    format!(
        "SELECT COALESCE((SELECT read_through FROM {s}.read_cursors \
                          WHERE tenant_id = $1 AND user_id = $2), 0) AS through"
    )
}

/// `$1` tenant, `$2` user, `$3` before (exclusive), `$4` limit, `$5` unread
/// only. Newest first. Same two-branch shape as replay; the unread filter
/// sits inside each branch so a page is never short because of read items.
fn inbox(s: &str) -> String {
    let rc = read_through(s);
    let unread = |seq: &str| {
        format!(
            "(NOT $5 OR ({seq} > rc.through AND NOT EXISTS ( \
               SELECT 1 FROM {s}.read_marks m \
               WHERE m.tenant_id = $1 AND m.user_id = $2 AND m.seq = {seq})))"
        )
    };
    let (unread_inbox, unread_broadcast) = (unread("i.seq"), unread("n.seq"));
    format!(
        "WITH rc AS ({rc}), picked AS ( \
           (SELECT i.seq FROM {s}.inbox i, rc \
            WHERE i.tenant_id = $1 AND i.user_id = $2 AND i.seq < $3 AND {unread_inbox} \
            ORDER BY i.seq DESC LIMIT $4) \
           UNION \
           (SELECT n.seq FROM {s}.notifications n, rc \
            WHERE n.tenant_id = $1 AND n.is_broadcast AND n.seq < $3 AND {unread_broadcast} \
            ORDER BY n.seq DESC LIMIT $4) \
         ) \
         SELECT {EVENT_COLUMNS}, (n.seq <= rc.through OR m.seq IS NOT NULL) AS read \
         FROM (SELECT seq FROM picked ORDER BY seq DESC LIMIT $4) p \
         JOIN {s}.notifications n ON n.tenant_id = $1 AND n.seq = p.seq \
         CROSS JOIN rc \
         LEFT JOIN {s}.read_marks m ON m.tenant_id = $1 AND m.user_id = $2 AND m.seq = n.seq \
         ORDER BY n.seq DESC"
    )
}

/// `$1` tenant, `$2` user.
fn unread_count(s: &str) -> String {
    let rc = read_through(s);
    format!(
        "WITH rc AS ({rc}) \
         SELECT count(*) FROM ( \
           SELECT i.seq FROM {s}.inbox i, rc \
           WHERE i.tenant_id = $1 AND i.user_id = $2 AND i.seq > rc.through \
           UNION ALL \
           SELECT n.seq FROM {s}.notifications n, rc \
           WHERE n.tenant_id = $1 AND n.is_broadcast AND n.seq > rc.through \
         ) unread \
         WHERE NOT EXISTS ( \
           SELECT 1 FROM {s}.read_marks m \
           WHERE m.tenant_id = $1 AND m.user_id = $2 AND m.seq = unread.seq)"
    )
}

/// The schema name is spliced into SQL text, so it must be a plain,
/// unquoted identifier.
pub(crate) fn validate_schema(schema: &str) -> Result<(), StorageError> {
    let mut chars = schema.chars();
    let valid_start = chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_');
    let valid_rest = chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if valid_start && valid_rest && schema.len() <= 48 {
        Ok(())
    } else {
        Err(StorageError::Backend(
            format!("invalid schema name {schema:?}: use [a-z_][a-z0-9_]*, at most 48 characters")
                .into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_names() {
        for ok in ["notifykit", "_nk", "tenant_2"] {
            assert!(validate_schema(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "1abc",
            "Notify",
            "a-b",
            "a;drop table x",
            "a\"b",
            &"x".repeat(49),
        ] {
            assert!(validate_schema(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn statements_are_schema_qualified() {
        let sql = Sql::new("nk_test");
        for statement in [
            &sql.lock_head,
            &sql.find_by_keys,
            &sql.write_batch,
            &sql.replay,
            &sql.pending,
            &sql.checkpoint,
            &sql.inbox,
            &sql.unread_count,
            &sql.mark_read,
            &sql.mark_all_read,
            &sql.prune,
            &sql.claim_dispatches,
            &sql.record_dispatched,
            &sql.claim_deliveries,
            &sql.stale_deliveries,
            &sql.complete,
            &sql.report_head,
            &sql.report_rows,
            &sql.register_device,
            &sql.unregister_device,
            &sql.devices,
            &sql.count_webhooks,
            &sql.insert_webhook,
            &sql.list_webhooks,
            &sql.get_webhook,
            &sql.update_webhook,
            &sql.delete_webhook,
        ] {
            assert!(statement.contains("nk_test."), "{statement}");
            // Every table is qualified, not only one of them.
            let words: Vec<&str> = statement.split_whitespace().collect();
            for pair in words.windows(2) {
                let [keyword, name] = pair else { continue };
                let names_a_table = ["FROM", "JOIN", "INTO", "UPDATE"].contains(keyword);
                let ours = [
                    "notifications",
                    "inbox",
                    "deliveries",
                    "devices",
                    "dispatch_queue",
                    "tenant_heads",
                    "read_marks",
                    "read_cursors",
                    "relay_checkpoints",
                    "webhook_endpoints",
                ]
                .contains(name);
                assert!(!(names_a_table && ours), "unqualified {name}: {statement}");
            }
        }
    }
}

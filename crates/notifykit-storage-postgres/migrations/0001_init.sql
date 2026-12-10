-- NotifyKit durable store.
--
-- Runs with search_path set to the configured schema (default `notifykit`),
-- so these tables never mix with the application's own.

-- Per-tenant cursor allocator.
--
-- Persisting a notification bumps its tenant's row and keeps the row lock
-- until commit. Writers of one tenant are therefore serialized, and within a
-- tenant cursors are committed in the order they are assigned: a reader can
-- never see cursor N+1 while N is still in flight. A plain sequence can't
-- promise that; replay and the relay depend on it. A rolled-back transaction
-- also rolls back its bump, so cursors stay gap-free.
CREATE TABLE tenant_heads (
    tenant_id   text   PRIMARY KEY,
    last_cursor bigint NOT NULL
);

CREATE TABLE notifications (
    tenant_id       text        NOT NULL,
    seq             bigint      NOT NULL,
    id              uuid        NOT NULL,
    target          jsonb       NOT NULL,
    is_broadcast    boolean     NOT NULL,
    event_type      text        NOT NULL,
    -- json, not jsonb: kept byte for byte, so replayed payloads are identical
    -- to live ones.
    payload         json        NOT NULL,
    idempotency_key text,
    created_at      timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, seq)
);

CREATE UNIQUE INDEX notifications_idempotency_key
    ON notifications (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX notifications_broadcast
    ON notifications (tenant_id, seq)
    WHERE is_broadcast;

-- One row per addressed user (fan-out on write), so replaying one user's
-- notifications is an index range scan however large the tenant is.
CREATE TABLE inbox (
    tenant_id text   NOT NULL,
    user_id   text   NOT NULL,
    seq       bigint NOT NULL,
    PRIMARY KEY (tenant_id, user_id, seq)
);

-- How far the outbox relay has published each tenant.
CREATE TABLE relay_checkpoints (
    tenant_id      text        PRIMARY KEY,
    relayed_cursor bigint      NOT NULL,
    relayed_at     timestamptz NOT NULL
);

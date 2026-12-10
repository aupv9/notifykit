-- External delivery: webhooks, email, push.

-- What a notification asked of external channels. NULL when it goes out
-- through none; '{}' when only subscriptions (webhooks) take it.
ALTER TABLE notifications ADD COLUMN channels json;

-- Notifications waiting to be dispatched, written by the same statement that
-- stores them. Workers claim rows by moving available_at past now (a lease).
CREATE TABLE dispatch_queue (
    tenant_id    text        NOT NULL,
    seq          bigint      NOT NULL,
    available_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, seq)
);

CREATE INDEX dispatch_queue_available ON dispatch_queue (available_at);

-- One row per notification, channel and destination. A claim moves
-- next_attempt_at past now (a lease) and counts the attempt.
CREATE TABLE deliveries (
    id              bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id       text        NOT NULL,
    seq             bigint      NOT NULL,
    channel         text        NOT NULL,
    destination     text        NOT NULL,
    -- The device's owner, for device destinations ("platform:token").
    recipient       text,
    -- pending | delivered | failed
    state           text        NOT NULL,
    attempts        integer     NOT NULL,
    next_attempt_at timestamptz NOT NULL,
    last_error      text,
    delivered_at    timestamptz,
    created_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL,
    UNIQUE (tenant_id, seq, channel, destination)
);

CREATE INDEX deliveries_due ON deliveries (next_attempt_at) WHERE state = 'pending';

-- A device changing hands drops its pending deliveries to the old owner.
CREATE INDEX deliveries_pending_devices ON deliveries (destination)
    WHERE state = 'pending' AND recipient IS NOT NULL;

-- Push devices. A token belongs to one user at a time.
CREATE TABLE devices (
    platform      text        NOT NULL,
    token         text        NOT NULL,
    tenant_id     text        NOT NULL,
    user_id       text        NOT NULL,
    registered_at timestamptz NOT NULL,
    PRIMARY KEY (platform, token)
);

CREATE INDEX devices_owner ON devices (tenant_id, user_id);

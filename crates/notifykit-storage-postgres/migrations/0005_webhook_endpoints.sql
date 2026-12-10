-- Webhook endpoints that tenants manage themselves through the API.
CREATE TABLE webhook_endpoints (
    tenant_id                  text        NOT NULL,
    id                         text        NOT NULL,
    url                        text        NOT NULL,
    description                text        NOT NULL,
    -- Empty: every event type.
    event_types                text[]      NOT NULL,
    enabled                    boolean     NOT NULL,
    secret                     text        NOT NULL,
    -- After a rotation, the previous secret signs too until it expires.
    previous_secret            text,
    previous_secret_expires_at timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

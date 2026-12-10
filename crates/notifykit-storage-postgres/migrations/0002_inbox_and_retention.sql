-- Read state, notification lookup by id, and retention.

-- POST /inbox/{id}/read looks notifications up by id.
CREATE UNIQUE INDEX notifications_id ON notifications (tenant_id, id);

-- Retention scans by age.
CREATE INDEX notifications_created_at ON notifications (created_at);

-- Retention deletes inbox rows and read marks by (tenant, seq), across users.
CREATE INDEX inbox_seq ON inbox (tenant_id, seq);

-- Notifications a user marked read one by one. Broadcasts have no inbox row,
-- so read state lives here for every kind of target.
CREATE TABLE read_marks (
    tenant_id text        NOT NULL,
    user_id   text        NOT NULL,
    seq       bigint      NOT NULL,
    read_at   timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, user_id, seq)
);

CREATE INDEX read_marks_seq ON read_marks (tenant_id, seq);

-- "Mark all as read": everything at or below read_through is read.
CREATE TABLE read_cursors (
    tenant_id    text        NOT NULL,
    user_id      text        NOT NULL,
    read_through bigint      NOT NULL,
    updated_at   timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, user_id)
);

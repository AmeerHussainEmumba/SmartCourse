-- Recreates an empty identity.outbox. Rows that existed when it was dropped are not
-- restored, and nothing writes to it any more: this only lets an older
-- version start.
SET search_path TO identity, public;

CREATE TABLE outbox (
    id             BIGINT      PRIMARY KEY DEFAULT nextval('event_seq'),
    event_id       UUID        NOT NULL UNIQUE,
    aggregate_type TEXT        NOT NULL,
    aggregate_id   UUID        NOT NULL,
    event_type     TEXT        NOT NULL,
    schema_version INT         NOT NULL,
    payload        BYTEA       NOT NULL,
    headers        JSONB       NOT NULL DEFAULT '{}',
    occurred_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ,
    attempts       INT         NOT NULL DEFAULT 0,
    last_error     TEXT,
    trace_id       TEXT,
    span_id        TEXT,
    actor_id       UUID
);
CREATE INDEX idx_outbox_unpublished ON outbox(id) WHERE published_at IS NULL;

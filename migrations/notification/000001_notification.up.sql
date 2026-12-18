-- notification: fed only by Kafka (schema redesign). It keeps the names and
-- addresses its mails need and one row per mail. Course titles travel in each
-- event that causes a mail, so there is no titles table; no processed_events
-- either: recipients skip an event whose event_seq is not newer, and the
-- primary key of deliveries stops a mail being queued twice.
CREATE SCHEMA IF NOT EXISTS notification;
SET search_path TO notification, public;

-- recipients: each user's email, name and status, from identity's events. A
-- user who is not active gets no mail; a deleted user's row keeps no email or
-- name (it stays for last_event_seq).
CREATE TABLE recipients (
    user_id        UUID        PRIMARY KEY,
    email          TEXT        NOT NULL,
    full_name      TEXT        NOT NULL DEFAULT '',
    status         TEXT        NOT NULL CHECK (status IN ('pending', 'active', 'suspended', 'deleted')),
    last_event_seq BIGINT      NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- deliveries: one row per mail. pending until sent or failed (params and
-- traceparent are cleared then); a row is held while claimed_at is younger
-- than the lease: by a send in progress, or as the back-off after a send
-- that failed for a reason that may pass (an SMTP outage). A pending row whose recipient is not
-- in recipients yet waits for it. Every row is deleted 30 days after
-- created_at.
CREATE TABLE deliveries (
    event_id     UUID        NOT NULL,
    kind         TEXT        NOT NULL,
    recipient_id UUID        NOT NULL,
    params       JSONB,
    status       TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent', 'failed')),
    attempts     INT         NOT NULL DEFAULT 0,
    claimed_at   TIMESTAMPTZ,
    traceparent  TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, kind, recipient_id),
    CHECK (status = 'pending' OR (params IS NULL AND traceparent IS NULL))
);
CREATE INDEX idx_deliveries_pending ON deliveries (created_at) WHERE status = 'pending';
CREATE INDEX idx_deliveries_created ON deliveries (created_at);

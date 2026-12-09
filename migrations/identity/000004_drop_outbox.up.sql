-- Drops identity.outbox (ADR-0037): events are published by Temporal workflows now.
-- The migration refuses to run while the outbox still holds an event nobody has
-- published, because dropping the table would lose it: drain the relay first
-- (deploy the version before ADR-0037, wait for outbox_backlog to reach 0),
-- then migrate. event_seq keeps the ordering numbers going (000003).
SET search_path TO identity, public;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM outbox WHERE published_at IS NULL) THEN
        RAISE EXCEPTION 'identity.outbox still has unpublished rows: let the previous version drain it before dropping the table';
    END IF;
END
$$;

DROP TABLE outbox;

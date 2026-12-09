-- identity.event_seq: the ordering counter every event of this service carries
-- (header outbox_id until the rename, then event_seq), now owned by the schema
-- instead of the outbox table. Events are published by Temporal workflows, not
-- relayed from an outbox, but consumers still ignore an event older than the
-- one they stored (last_event_id guards), so the writing transaction still
-- takes a number from one monotonic sequence. The table outbox keeps using it
-- as its id default until the outbox is dropped, so rows relayed from the
-- outbox and events published by workflows never share a number.
SET search_path TO identity, public;
ALTER SEQUENCE outbox_id_seq RENAME TO event_seq;
ALTER SEQUENCE event_seq OWNED BY NONE;

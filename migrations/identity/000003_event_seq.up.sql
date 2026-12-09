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

-- flow_results: what a workflow activity that changed this schema returned, keyed
-- by the activity's identity (workflow id, run id, activity id). The activity
-- writes its row in the same transaction as the change, so Temporal retrying an
-- activity whose acknowledgement was lost finds its own committed result and
-- returns it instead of changing the data twice. Rows are pruned by age.
CREATE TABLE flow_results (
    key        TEXT        PRIMARY KEY,
    result     JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_flow_results_created_at ON flow_results (created_at);

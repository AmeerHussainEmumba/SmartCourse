-- role_change_seqs: per user, the newest role change (identity's event_seq of
-- user_role_changed) whose course side has run a step. Every role-change
-- course step (withdraw the user's enrollments, claim their live courses for
-- archives, unarchive what a demotion archived, record a reactivation) raises
-- it first, in its own statement, and stops when a newer change is already
-- recorded: a role change whose course side starts late (its workflow stalled
-- before starting it) can no longer undo a newer change's.
SET search_path TO course, public;

CREATE TABLE role_change_seqs (
    user_id    UUID        PRIMARY KEY,
    last_seq   BIGINT      NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

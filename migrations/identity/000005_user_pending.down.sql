-- Refuses while a pending user exists: removing the status would leave rows that
-- violate the old constraint, and activating or deleting them silently is not this
-- migration's decision. Activate them (let the sweeper run) or delete them first.
SET search_path TO identity, public;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM users WHERE status = 'pending') THEN
        RAISE EXCEPTION 'identity.users still has pending users; activate or delete them before migrating down';
    END IF;
END $$;

DROP INDEX IF EXISTS idx_users_pending_created;
ALTER TABLE users DROP CONSTRAINT users_status_check;
ALTER TABLE users ADD CONSTRAINT users_status_check
    CHECK (status IN ('active', 'suspended', 'deleted'));

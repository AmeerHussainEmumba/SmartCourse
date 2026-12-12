-- identity.users.status gains 'pending' (ADR-0038 (b)): the API saves a new user as
-- pending, in the same transaction as the email-verification token, and the
-- registration workflow activates it. A pending user cannot log in. The column
-- default stays 'active' for rows created by any other path; the API names the
-- status it wants.
SET search_path TO identity, public;

ALTER TABLE users DROP CONSTRAINT users_status_check;
ALTER TABLE users ADD CONSTRAINT users_status_check
    CHECK (status IN ('pending', 'active', 'suspended', 'deleted'));

-- The sweeper looks for pending users older than a grace period.
CREATE INDEX idx_users_pending_created ON users (created_at) WHERE status = 'pending';

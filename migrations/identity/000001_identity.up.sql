-- identity schema (redesign of 2026-12-17; schema doc "Schema identity").
-- Users, their role, their sessions and their one-time links. No table keeps a
-- used or replaced token. UUIDv7 ids are made by the application.

CREATE SCHEMA IF NOT EXISTS identity;
SET search_path TO identity, public;

-- roles: the three fixed roles, data rather than a type baked into the schema,
-- so a role can later carry permissions.
CREATE TABLE roles (
    id   SMALLINT PRIMARY KEY,
    name CITEXT   NOT NULL UNIQUE
);
INSERT INTO roles (id, name) VALUES (1, 'student'), (2, 'instructor'), (3, 'admin');

-- users: email, password hash, name and status. Signup saves only the email;
-- the password and name are set when the emailed link is clicked, so nobody can
-- pre-register someone else's address. Every user that is not pending has both.
CREATE TABLE users (
    id            UUID        PRIMARY KEY,
    email         CITEXT      NOT NULL,
    password_hash TEXT,
    full_name     TEXT,
    status        TEXT        NOT NULL
                  CHECK (status IN ('pending', 'active', 'suspended', 'deleted')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT users_set_unless_pending
        CHECK (status = 'pending' OR (password_hash IS NOT NULL AND full_name IS NOT NULL))
);
-- A deleted account frees its address; a suspended one keeps it.
CREATE UNIQUE INDEX uq_users_email ON users (email) WHERE status <> 'deleted';

-- user_roles: the user's role. The primary key on user_id allows one role per
-- user today and widens to (user_id, role_id) later with no data to move.
CREATE TABLE user_roles (
    user_id UUID     PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    role_id SMALLINT NOT NULL REFERENCES roles (id)
);
-- The last-admin check reads only admins.
CREATE INDEX idx_user_roles_role ON user_roles (role_id);

-- sessions: one row per signed-in device. Expiry is computed, not stored: a
-- session ends 7 days after rotated_at and never later than 30 days after
-- created_at. current_hash is the SHA-256 of the current refresh secret; it needs
-- no index (sessions are found by id).
CREATE TABLE sessions (
    id           UUID        PRIMARY KEY,
    user_id      UUID        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    current_hash BYTEA       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    rotated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_sessions_user ON sessions (user_id);
CREATE INDEX idx_sessions_rotated_at ON sessions (rotated_at);
CREATE INDEX idx_sessions_created_at ON sessions (created_at);

-- email_verification_tokens: the one live verification link per user, valid
-- 1 day after created_at. A resend replaces it (and pushes the cleanup back);
-- a used link is deleted.
CREATE TABLE email_verification_tokens (
    user_id    UUID        PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    token_hash BYTEA       NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- The cleanup finds expired links.
CREATE INDEX idx_email_verification_created_at ON email_verification_tokens (created_at);

-- password_reset_tokens: the one live reset link per user, with a fixed
-- lifetime from created_at; a used link is deleted.
CREATE TABLE password_reset_tokens (
    user_id    UUID        PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    token_hash BYTEA       NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- flow_results: what a workflow step returned, so a retried step (activation,
-- role change, bootstrap admin) returns its first answer instead of running
-- twice. Pruned after the Temporal retention period.
CREATE TABLE flow_results (
    key        TEXT        PRIMARY KEY,
    result     JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_flow_results_created_at ON flow_results (created_at);

-- event_seq numbers each identity event, taken under the row lock of the change,
-- so a mirror skips an event whose number is not greater than the one it holds.
CREATE SEQUENCE event_seq;

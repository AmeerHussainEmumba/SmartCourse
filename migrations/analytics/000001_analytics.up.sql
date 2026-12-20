-- analytics: fed only by Kafka (schema redesign). Three mirrors, guarded by
-- last_event_seq (an event whose event_seq is not newer changes nothing), and
-- one row per failed workflow. Every figure is counted from the mirrors when
-- asked (cached 10 s); no stored totals, no processed_events.
CREATE SCHEMA IF NOT EXISTS analytics;
SET search_path TO analytics, public;

-- user_mirror: each user's role and status, from identity's events.
CREATE TABLE user_mirror (
    user_id        UUID        PRIMARY KEY,
    role           TEXT        NOT NULL,
    status         TEXT        NOT NULL,
    last_event_seq BIGINT      NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_user_mirror_role_active ON user_mirror (role) WHERE status = 'active';

-- course_mirror: each course's instructor and status. deleted is a tombstone
-- (pruned after 90 days) so a late event cannot bring the course back.
-- published is set only by course_published: an archive or unarchive event
-- that arrives first (late publish, or a course never published) still
-- records its status and seq, so the older publish cannot win, and a course
-- never published is not counted even when its status says live.
CREATE TABLE course_mirror (
    course_id      UUID        PRIMARY KEY,
    instructor_id  UUID,
    status         TEXT        NOT NULL CHECK (status IN ('live', 'archived', 'deleted')),
    published      BOOLEAN     NOT NULL DEFAULT false,
    last_event_seq BIGINT      NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_course_mirror_live ON course_mirror (course_id) WHERE status = 'live' AND published;
CREATE INDEX idx_course_mirror_instructor ON course_mirror (instructor_id);

-- enrollment_mirror: each enrollment's course, student, status and dates.
CREATE TABLE enrollment_mirror (
    enrollment_id  UUID        PRIMARY KEY,
    course_id      UUID        NOT NULL,
    student_id     UUID        NOT NULL,
    status         TEXT        NOT NULL CHECK (status IN ('active', 'completed', 'withdrawn')),
    enrolled_at    TIMESTAMPTZ,
    completed_at   TIMESTAMPTZ,
    last_event_seq BIGINT      NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_enrollment_mirror_course ON enrollment_mirror (course_id, enrolled_at);
CREATE INDEX idx_enrollment_mirror_kept ON enrollment_mirror (course_id) WHERE status <> 'withdrawn';
CREATE INDEX idx_enrollment_mirror_student ON enrollment_mirror (student_id) WHERE status <> 'withdrawn';

-- workflow_failures: one row per failed workflow, with its step and reason.
CREATE TABLE workflow_failures (
    event_id    UUID        PRIMARY KEY,
    workflow    TEXT        NOT NULL,
    course_id   UUID,
    failed_step TEXT        NOT NULL,
    reason      TEXT        NOT NULL,
    failed_at   TIMESTAMPTZ NOT NULL
);
CREATE INDEX idx_workflow_failures_workflow ON workflow_failures (workflow, failed_at);
CREATE INDEX idx_workflow_failures_failed_at ON workflow_failures (failed_at DESC);

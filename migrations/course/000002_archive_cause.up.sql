-- Why a course is archived, when it matters (DR-036): 'demoted' when the
-- system archived it because its instructor's role changed from instructor to
-- another while active. A promotion back to instructor unarchives exactly
-- these. NULL for every other archive (the owner's own, or a suspension's or
-- deletion's), and cleared whenever the course is unarchived.
SET search_path TO course, public;

ALTER TABLE courses ADD COLUMN archive_cause TEXT;
ALTER TABLE courses ADD CONSTRAINT courses_archive_cause_check
    CHECK (archive_cause IS NULL OR (archive_cause = 'demoted' AND archived_at IS NOT NULL));

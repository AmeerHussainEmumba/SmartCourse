SET search_path TO course, public;

ALTER TABLE courses DROP CONSTRAINT IF EXISTS courses_archive_cause_check;
ALTER TABLE courses DROP COLUMN IF EXISTS archive_cause;

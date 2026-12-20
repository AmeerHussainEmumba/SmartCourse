// Package stats serves course's steps of the twice-daily stats check
// (sequence doc, flow 21): the owner's counts, and the row-by-row repair that
// re-sends what analytics has wrong as full-state resync events.
package stats

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	statsrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Resync event types.
const (
	EventCourseState     = "resync.course_state"
	EventEnrollmentState = "resync.enrollment_state"
)

// Service serves the steps.
type Service struct{ repo *statsrepo.Repository }

// NewService returns the service on db.
func NewService(db *gorm.DB) *Service { return &Service{repo: statsrepo.New(db)} }

// CourseIDs pages the published courses.
func (s *Service) CourseIDs(ctx context.Context, in statsflow.PageInput) (statsflow.IDs, error) {
	limit := in.Limit
	if limit <= 0 || limit > statsflow.Page {
		limit = statsflow.Page
	}
	list, err := s.repo.CourseIDs(ctx, in.After, limit)
	if err != nil {
		return statsflow.IDs{}, err
	}
	out := statsflow.IDs{IDs: list}
	if len(list) == limit {
		out.Next = &list[len(list)-1]
	}
	return out, nil
}

// Counts reads the owner's figures of courses (no locks).
func (s *Service) Counts(ctx context.Context, in statsflow.IDsInput) (statsflow.Counts, error) {
	if len(in.IDs) > statsflow.Page {
		in.IDs = in.IDs[:statsflow.Page]
	}
	list, err := s.repo.Counts(ctx, in.IDs)
	return statsflow.Counts{Courses: list}, err
}

// DirectoryDigests reads a page of user_directory (no locks) as digests
// salted with the run's salt, for the 07:00 run's row-by-row compare with
// identity.
func (s *Service) DirectoryDigests(ctx context.Context, in statsflow.DigestInput) (statsflow.Digests, error) {
	limit := in.Limit
	if limit <= 0 || limit > statsflow.Page {
		limit = statsflow.Page
	}
	if len(in.IDs) > statsflow.Page {
		in.IDs = in.IDs[:statsflow.Page]
	}
	if len(in.IDs) > 0 {
		limit = len(in.IDs)
	}
	rows, err := s.repo.DirectoryRows(ctx, in.After, in.Upto, in.IDs, limit)
	if err != nil {
		return statsflow.Digests{}, err
	}
	out := statsflow.Digests{Rows: make([]statsflow.Digest, 0, len(rows))}
	for _, r := range rows {
		out.Rows = append(out.Rows, statsflow.Digest{UserID: r.UserID, Hash: statsflow.DirectoryDigest(in.Salt, r.UserID, r.FullName)})
	}
	if len(in.IDs) == 0 && len(rows) == limit {
		last := rows[len(rows)-1].UserID
		out.Next = &last
	}
	return out, nil
}

type repairResult struct {
	Result statsflow.Repaired     `json:"result"`
	Events []eventflow.EventInput `json:"events"`
}

// Repair compares one page of analytics' rows of a course with the owner's,
// read FOR SHARE in a single statement, and describes a full-state resync
// event (its event_seq taken under the lock) for every row analytics has
// wrong or lacks, and for the course's status on the first page. Rows
// analytics has that the owner does not are returned as Missing. The owner
// reads at most statsflow.Page rows, so a step's lock and its events stay one
// page whatever analytics has (Repaired.Through).
func (s *Service) Repair(ctx context.Context, f step.Flow, in statsflow.RepairInput) (statsflow.Repaired, []eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (repairResult, error) {
		repo := s.repo.WithTx(tx)
		if err := repo.TakeCourseLock(ctx, in.CourseID); err != nil {
			return repairResult{}, err
		}
		course, err := repo.LockCourse(ctx, in.CourseID)
		if err != nil {
			return repairResult{}, err
		}
		var out repairResult
		if in.After == nil && course.Status != in.AnalyticsStatus {
			// Every contract field is present: a deleted course has no
			// instructor (null).
			payload := map[string]any{"course_id": in.CourseID, "status": course.Status, "instructor_id": nil}
			if course.Status != "deleted" {
				payload["instructor_id"] = course.InstructorID
			}
			ev, err := f.EventAbout(ctx, tx, EventCourseState, "course", in.CourseID, in.CourseID, payload, nil)
			if err != nil {
				return repairResult{}, err
			}
			out.Events = append(out.Events, ev)
		}
		var upto *uuid.UUID
		if !in.Last && len(in.Rows) > 0 {
			upto = &in.Rows[len(in.Rows)-1].EnrollmentID
		}
		owned := []statsrepo.Enrollment{}
		if course.Status != "deleted" {
			if owned, err = repo.LockEnrollments(ctx, in.CourseID, in.After, upto, statsflow.Page); err != nil {
				return repairResult{}, err
			}
		}
		// A full page of owner rows may stop short of the asked range: the
		// step covers only up to its last row, and the workflow resumes there.
		var through *uuid.UUID
		if len(owned) == statsflow.Page {
			through = &owned[len(owned)-1].ID
			out.Result.Through = through
		}
		theirs := map[uuid.UUID]string{}
		for _, r := range in.Rows {
			theirs[r.EnrollmentID] = r.Status
		}
		mine := map[uuid.UUID]bool{}
		for _, e := range owned {
			mine[e.ID] = true
			if st, ok := theirs[e.ID]; ok && st == e.Status {
				continue
			}
			payload := map[string]any{
				"enrollment_id": e.ID, "course_id": in.CourseID, "student_id": e.StudentID, "status": e.Status,
				"enrolled_at": e.EnrolledAt.UTC().Format(time.RFC3339Nano), "completed_at": nil,
			}
			if e.CompletedAt != nil {
				payload["completed_at"] = e.CompletedAt.UTC().Format(time.RFC3339Nano)
			}
			ev, err := f.EventAbout(ctx, tx, EventEnrollmentState, "enrollment", e.ID, e.ID, payload, nil)
			if err != nil {
				return repairResult{}, err
			}
			out.Events = append(out.Events, ev)
			out.Result.Resent++
		}
		out.Result.Missing = []uuid.UUID{}
		for _, r := range in.Rows {
			if through != nil && r.EnrollmentID.String() > through.String() {
				break // past what this step read of the owner's rows
			}
			if !mine[r.EnrollmentID] {
				out.Result.Missing = append(out.Result.Missing, r.EnrollmentID)
			}
		}
		return out, nil
	})
	return res.Result, res.Events, err
}

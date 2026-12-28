package course

import (
	"context"

	"github.com/google/uuid"

	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
)

// Student is one row of the student list; StudentCursor pages it.
type (
	Student       = courserepo.Student
	StudentCursor = courserepo.StudentCursor
)

// Students is GET /courses/{id}/students: the active students of the caller's
// course, newest first, so the instructor can choose whom to remove.
func (s *Service) Students(ctx context.Context, caller Caller, courseID uuid.UUID, after *StudentCursor, limit int) ([]Student, error) {
	if _, err := s.owned(ctx, s.repo, caller, courseID, false); err != nil {
		return nil, mapErr(err)
	}
	list, err := s.repo.ActiveStudents(ctx, courseID, after, limit)
	return list, unavailableIf(err)
}

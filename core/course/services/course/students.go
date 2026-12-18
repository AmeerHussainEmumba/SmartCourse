package course

import (
	"context"

	"github.com/google/uuid"

	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
)

// Students is GET /courses/{id}/students: the active students of the caller's
// course, newest first, so the instructor can choose whom to remove.
func (s *Service) Students(ctx context.Context, caller Caller, courseID uuid.UUID, after *enrollmentrepo.Cursor, limit int) ([]enrollmentrepo.Student, error) {
	if _, err := s.owned(ctx, s.repo, caller, courseID, false); err != nil {
		return nil, mapErr(err)
	}
	list, err := enrollmentrepo.New(s.repo.DB()).ActiveStudents(ctx, courseID, after, limit)
	return list, unavailableIf(err)
}

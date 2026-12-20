package mappers_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
)

// What this file checks: the enrollment, certificate and draft-changes
// mappers carry every field, derive the status from the timestamps, and a
// completed enrollment reports every lesson done even when the live version
// has lessons the student never opened.

func TestEnrollmentRow_ActiveCarriesProgressAndCourse(t *testing.T) {
	e := domain.Enrollment{ID: uuid.New(), CourseID: uuid.New(), EnrolledAt: time.Now().UTC()}
	out := mappers.EnrollmentRow(enrollmentrepo.Row{Enrollment: e, CourseSlug: "go-101", CourseTitle: "Go 101", Done: 2, Total: 5})
	require.Equal(t, e.ID, out.ID)
	require.Equal(t, e.CourseID, out.CourseID)
	require.Equal(t, domain.EnrollmentActive, out.Status)
	require.Equal(t, "go-101", out.CourseSlug)
	require.Equal(t, "Go 101", out.CourseTitle)
	require.EqualValues(t, 2, *out.LessonsCompleted)
	require.EqualValues(t, 5, *out.LessonsTotal)
	require.Nil(t, out.CompletedAt)
}

func TestEnrollmentRow_ACompletedCourseCountsEveryLessonDone(t *testing.T) {
	done := time.Now().UTC()
	out := mappers.EnrollmentRow(enrollmentrepo.Row{Enrollment: domain.Enrollment{ID: uuid.New(), CompletedAt: &done}, Done: 3, Total: 7})
	require.Equal(t, domain.EnrollmentCompleted, out.Status)
	require.EqualValues(t, 7, *out.LessonsCompleted, "a later version's new lessons do not undo a completion")
	require.EqualValues(t, 7, *out.LessonsTotal)
	require.Equal(t, &done, out.CompletedAt)
}

func TestEnrollment_WithdrawnStatus(t *testing.T) {
	w := time.Now().UTC()
	out := mappers.Enrollment(domain.Enrollment{ID: uuid.New(), WithdrawnAt: &w})
	require.Equal(t, domain.EnrollmentWithdrawn, out.Status)
	require.Equal(t, &w, out.WithdrawnAt)
	require.Nil(t, out.LessonsTotal, "the single enrollment view carries no progress")
}

func TestCertificate_CarriesTheStoredCopies(t *testing.T) {
	c := domain.Certificate{ID: uuid.New(), VerificationCode: "ABC-123", CourseID: uuid.New(), StudentName: "Ann", CourseTitle: "Go", IssuedAt: time.Now().UTC(), StudentID: uuid.New()}
	out := mappers.Certificate(c)
	require.Equal(t, c.ID, out.ID)
	require.Equal(t, "ABC-123", out.VerificationCode)
	require.Equal(t, c.CourseID, out.CourseID)
	require.Equal(t, "Ann", out.StudentName)
	require.Equal(t, "Go", out.CourseTitle)
	require.Equal(t, c.IssuedAt, out.IssuedAt)
}

func TestChanges_ListsAddedAndRemovedLessons(t *testing.T) {
	a, r := uuid.New(), uuid.New()
	out := mappers.Changes(coursesvc.DraftChanges{
		Added:          []courserepo.LessonDiff{{LessonKey: a, Title: "New"}},
		Removed:        []courserepo.LessonDiff{{LessonKey: r, Title: "Old"}},
		ActiveStudents: 4,
	})
	require.Len(t, out.Added, 1)
	require.Equal(t, a, out.Added[0].LessonKey)
	require.Equal(t, "New", out.Added[0].Title)
	require.Len(t, out.Removed, 1)
	require.Equal(t, r, out.Removed[0].LessonKey)
	require.EqualValues(t, 4, out.ActiveStudentsAffected)
}

func TestChanges_NoChangeIsTwoEmptyListsNotNull(t *testing.T) {
	out := mappers.Changes(coursesvc.DraftChanges{})
	require.NotNil(t, out.Added)
	require.NotNil(t, out.Removed)
	require.Empty(t, out.Added)
	require.Zero(t, out.ActiveStudentsAffected)
}

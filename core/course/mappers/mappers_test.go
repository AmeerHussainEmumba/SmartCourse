package mappers_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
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

func TestRequest_NilIsAbsentAndEveryFieldIsCarried(t *testing.T) {
	require.Nil(t, mappers.Request(nil))
	out := mappers.Request(&domain.Request{Action: "withdraw", State: domain.RequestRejected, Reason: "not_authorized", Message: "No."})
	require.Equal(t, &apiv1.RequestStatus{Action: "withdraw", Status: domain.RequestRejected, Reason: "not_authorized", Message: "No."}, out)
}

func TestEnrollmentView_WithoutARowCarriesTheRefusal(t *testing.T) {
	id, course := uuid.New(), uuid.New()
	for _, st := range []string{domain.EnrollmentPending, domain.EnrollmentRejected, domain.EnrollmentFailed} {
		v := enrollmentsvc.View{Enrollment: domain.Enrollment{ID: id, StudentID: uuid.New(), CourseID: course}, Status: st}
		if st != domain.EnrollmentPending {
			v.Request = &domain.Request{Action: "enroll", State: st, Reason: "course_full", Message: "Full."}
		}
		out := mappers.EnrollmentView(v)
		want := apiv1.EnrollmentResponse{ID: id, CourseID: course, Status: st}
		if v.Request != nil {
			want.Reason, want.Message = "course_full", "Full."
		}
		require.Equal(t, want, out, st)
		require.Nil(t, out.EnrolledAt, "no row, no enrolled_at")
		require.Nil(t, out.LastRequest, "the refusal is the reason, not a last request")
	}
}

func TestEnrollmentView_ARowWithItsStatusAndLastRequest(t *testing.T) {
	at := time.Now().UTC()
	e := domain.Enrollment{ID: uuid.New(), CourseID: uuid.New(), EnrolledAt: at}
	out := mappers.EnrollmentView(enrollmentsvc.View{Enrollment: e, Status: domain.EnrollmentWithdrawing})
	require.Equal(t, domain.EnrollmentWithdrawing, out.Status, "the view's status, not the row's")
	require.Equal(t, &at, out.EnrolledAt)
	require.Nil(t, out.LastRequest)
	require.Empty(t, out.Reason)

	req := &domain.Request{Action: "withdraw", State: domain.RequestFailed, Reason: "workflow_failed", Message: "Try again."}
	out = mappers.EnrollmentView(enrollmentsvc.View{Enrollment: e, Status: domain.EnrollmentActive, Request: req})
	require.Equal(t, domain.EnrollmentActive, out.Status)
	require.Equal(t, mappers.Request(req), out.LastRequest)
	require.Empty(t, out.Reason)
}

func TestStudentStatus_CarriesEveryField(t *testing.T) {
	at, w := time.Now().UTC(), time.Now().UTC()
	e := domain.Enrollment{ID: uuid.New(), StudentID: uuid.New(), CourseID: uuid.New(), EnrolledAt: at, WithdrawnAt: &w}
	req := &domain.Request{Action: "remove", State: domain.RequestPending}
	out := mappers.StudentStatus(enrollmentsvc.View{Enrollment: e, Status: domain.EnrollmentWithdrawn, Request: req})
	require.Equal(t, apiv1.StudentStatusResponse{
		EnrollmentID: e.ID, CourseID: e.CourseID, StudentID: e.StudentID, Status: domain.EnrollmentWithdrawn,
		EnrolledAt: at, WithdrawnAt: &w, LastRequest: &apiv1.RequestStatus{Action: "remove", Status: domain.RequestPending},
	}, out)
}

func TestProgress_CarriesStatusCompletionAndRequest(t *testing.T) {
	k := uuid.New()
	out := mappers.Progress(enrollmentsvc.ProgressView{Done: []uuid.UUID{k}, Total: 2, Percent: 50, Status: domain.EnrollmentCompleting})
	require.Equal(t, apiv1.ProgressResponse{Status: domain.EnrollmentCompleting, CompletedLessonKeys: []uuid.UUID{k}, LessonsCompleted: 1, LessonsTotal: 2, Percent: 50}, out)

	req := &domain.Request{Action: "complete_course", State: domain.RequestRejected, Reason: "name_pending", Message: "Wait."}
	out = mappers.Progress(enrollmentsvc.ProgressView{Done: []uuid.UUID{}, Status: domain.EnrollmentActive, Request: req})
	require.Equal(t, mappers.Request(req), out.LastRequest)
	require.False(t, out.CourseCompleted)
	out = mappers.Progress(enrollmentsvc.ProgressView{Done: []uuid.UUID{k}, Total: 1, Percent: 100, Status: domain.EnrollmentCompleted, CourseCompleted: true})
	require.True(t, out.CourseCompleted)
	require.Nil(t, out.LastRequest)
}

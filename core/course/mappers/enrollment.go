package mappers

import (
	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
)

// Enrollment maps an enrollment row.
func Enrollment(e domain.Enrollment) apiv1.EnrollmentResponse {
	at := e.EnrolledAt
	return apiv1.EnrollmentResponse{ID: e.ID, CourseID: e.CourseID, Status: e.Status(), EnrolledAt: &at, CompletedAt: e.CompletedAt, WithdrawnAt: e.WithdrawnAt}
}

// EnrollmentView maps the status read of an enrollment: a row with its
// status, or (pending, rejected, failed) the id and course alone, with the
// enroll's refusal as reason and message.
func EnrollmentView(v enrollmentsvc.View) apiv1.EnrollmentResponse {
	switch v.Status {
	case domain.EnrollmentPending, domain.EnrollmentRejected, domain.EnrollmentFailed:
		out := apiv1.EnrollmentResponse{ID: v.Enrollment.ID, CourseID: v.Enrollment.CourseID, Status: v.Status}
		if v.Request != nil {
			out.Reason, out.Message = v.Request.Reason, v.Request.Message
		}
		return out
	}
	out := Enrollment(v.Enrollment)
	out.Status = v.Status
	out.LastRequest = Request(v.Request)
	return out
}

// StudentStatus maps the instructor's status read of a student.
func StudentStatus(v enrollmentsvc.View) apiv1.StudentStatusResponse {
	e := v.Enrollment
	return apiv1.StudentStatusResponse{
		EnrollmentID: e.ID, CourseID: e.CourseID, StudentID: e.StudentID, Status: v.Status,
		EnrolledAt: e.EnrolledAt, CompletedAt: e.CompletedAt, WithdrawnAt: e.WithdrawnAt, LastRequest: Request(v.Request),
	}
}

// Progress maps the progress read.
func Progress(p enrollmentsvc.ProgressView) apiv1.ProgressResponse {
	return apiv1.ProgressResponse{
		Status: p.Status, CourseCompleted: p.CourseCompleted, CompletedLessonKeys: p.Done,
		LessonsCompleted: len(p.Done), LessonsTotal: p.Total, Percent: p.Percent, LastRequest: Request(p.Request),
	}
}

// Request maps a request that has not changed its resource, or nil.
func Request(r *domain.Request) *apiv1.RequestStatus {
	if r == nil {
		return nil
	}
	return &apiv1.RequestStatus{Action: r.Action, Status: r.State, Reason: r.Reason, Message: r.Message}
}

// EnrollmentRow maps a row of the student's list.
func EnrollmentRow(r enrollmentsvc.Row) apiv1.EnrollmentResponse {
	out := Enrollment(r.Enrollment)
	out.CourseSlug, out.CourseTitle = r.CourseSlug, r.CourseTitle
	done, total := r.Done, r.Total
	if r.CompletedAt != nil {
		done = total
	}
	out.LessonsCompleted, out.LessonsTotal = &done, &total
	return out
}

// Certificate maps a certificate for its owner.
func Certificate(c domain.Certificate) apiv1.CertificateResponse {
	return apiv1.CertificateResponse{ID: c.ID, VerificationCode: c.VerificationCode, CourseID: c.CourseID, StudentName: c.StudentName, CourseTitle: c.CourseTitle, IssuedAt: c.IssuedAt}
}

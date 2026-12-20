package mappers

import (
	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
)

// Enrollment maps an enrollment.
func Enrollment(e domain.Enrollment) apiv1.EnrollmentResponse {
	return apiv1.EnrollmentResponse{ID: e.ID, CourseID: e.CourseID, Status: e.Status(), EnrolledAt: e.EnrolledAt, CompletedAt: e.CompletedAt, WithdrawnAt: e.WithdrawnAt}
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

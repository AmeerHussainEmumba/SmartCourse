package mappers

import (
	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

func ToEnrollmentResponse(e *domain.Enrollment) apiv1.EnrollmentResponse {
	resp := apiv1.EnrollmentResponse{
		ID: e.ID.String(), CourseID: e.CourseID.String(), Status: string(e.Status),
		EnrolledAt: e.EnrolledAt.Format("2006-01-02T15:04:05Z07:00"),
	}
	if e.WithdrawnAt != nil {
		s := e.WithdrawnAt.Format("2006-01-02T15:04:05Z07:00")
		resp.WithdrawnAt = &s
	}
	return resp
}

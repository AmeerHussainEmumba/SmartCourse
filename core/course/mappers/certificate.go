package mappers

import (
	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

const timeFormat = "2006-01-02T15:04:05Z07:00"

func ToCertificateResponse(c *domain.Certificate) apiv1.CertificateResponse {
	resp := apiv1.CertificateResponse{
		ID: c.ID.String(), EnrollmentID: c.EnrollmentID.String(), CourseID: c.CourseID.String(),
		CourseTitle: c.CourseTitle, StudentName: c.StudentName, VerificationCode: c.VerificationCode,
		IssuedAt: c.IssuedAt.Format(timeFormat),
	}
	if c.CourseVersionID != nil {
		s := c.CourseVersionID.String()
		resp.CourseVersionID = &s
	}
	return resp
}

func ToVerificationResponse(c *domain.Certificate) apiv1.VerificationResponse {
	return apiv1.VerificationResponse{
		CourseTitle: c.CourseTitle, StudentName: c.StudentName, IssuedAt: c.IssuedAt.Format(timeFormat),
	}
}

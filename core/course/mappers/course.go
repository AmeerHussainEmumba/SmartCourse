package mappers

import (
	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

func ToCourseResponse(c *domain.Course) apiv1.CourseResponse {
	resp := apiv1.CourseResponse{
		ID: c.ID.String(), Slug: c.Slug, InstructorID: c.InstructorID.String(),
		EnrollmentLimit: c.EnrollmentLimit, EnrollmentCount: c.EnrollmentCount,
	}
	if c.PublishedVersionID != nil {
		s := c.PublishedVersionID.String()
		resp.PublishedVersionID = &s
	}
	if c.DraftVersionID != nil {
		s := c.DraftVersionID.String()
		resp.DraftVersionID = &s
	}
	return resp
}

func ToVersionResponse(v *domain.CourseVersion) apiv1.VersionResponse {
	return apiv1.VersionResponse{
		ID: v.ID.String(), State: string(v.State), Title: v.Title,
		Description: v.Description, Category: v.Category, Level: v.Level, Tags: []string(v.Tags),
	}
}

func ToModuleResponse(m *domain.Module) apiv1.ModuleResponse {
	return apiv1.ModuleResponse{ID: m.ID.String(), Position: m.Position, Title: m.Title}
}

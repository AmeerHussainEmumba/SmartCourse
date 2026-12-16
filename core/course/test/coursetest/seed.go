package coursetest

import (
	"context"
	"testing"

	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func NewCourse(t *testing.T, svc *coursesvc.Service, instructorID uuid.UUID, slug, title string) (courseID, draftID uuid.UUID) {
	t.Helper()
	c, v, err := svc.CreateCourse(context.Background(), instructorID, apiv1.CreateCourseRequest{Title: title, Slug: slug, Description: "d " + title})
	if err != nil {
		t.Fatalf("CreateCourse: %v", err)
	}
	return uuid.MustParse(c.ID), uuid.MustParse(v.ID)
}

// seedInstructor seeds course.instructor_mirror (what ListCatalogue joins
// against), mirroring what the course relay handler does in production in
// response to identity.user_registered. The course schema has no identity
// tables (ADR-0024), so nothing else is seeded.
func SeedInstructor(t *testing.T, env *testenv.Env) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	if err := env.DB.Exec(`INSERT INTO instructor_mirror (user_id, full_name) VALUES (?, 'Test Instructor')`, id).Error; err != nil {
		t.Fatalf("seed instructor_mirror: %v", err)
	}
	return id
}

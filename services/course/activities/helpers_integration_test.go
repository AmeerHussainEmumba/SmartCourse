//go:build integration

package activities_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/course"
)

func seedInstructor(t *testing.T, env *testenv.Env) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	if err := env.DB.Exec(`INSERT INTO instructor_mirror (user_id, full_name) VALUES (?, 'Activities Instructor')`, id).Error; err != nil {
		t.Fatalf("seed instructor_mirror: %v", err)
	}
	return id
}

func draftWithOneLesson(t *testing.T, env *testenv.Env, svc *course.Service, slug string) (courseID, versionID, instr uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	instr = seedInstructor(t, env)
	cResp, vResp, err := svc.CreateCourse(ctx, instr, course.CreateCourseRequest{Title: "Go Concurrency", Slug: slug, Description: "d"})
	if err != nil {
		t.Fatal(err)
	}
	courseID, versionID = uuid.MustParse(cResp.ID), uuid.MustParse(vResp.ID)
	mod, err := svc.AddModule(ctx, courseID, instr, course.CreateModuleRequest{Title: "M", Position: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AddLesson(ctx, courseID, instr, uuid.MustParse(mod.ID), course.CreateLessonRequest{Title: "L", Position: 1, ContentType: "text", Content: map[string]any{"b": "x"}, DurationS: 5}); err != nil {
		t.Fatal(err)
	}
	return courseID, versionID, instr
}

func count(t *testing.T, db *gorm.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.Raw(query, args...).Row().Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// publishViaService publishes a draft by calling the course service's publish
// steps directly, in the order of the graph: the setup the request-flow tests
// need (a published course). The steps themselves are tested through the internal
// API (services/course/internalapi) and the workflow in libs/contracts/publishflow.
func publishViaService(t *testing.T, svc *course.Service, in publishflow.PublishWorkflowInput) {
	t.Helper()
	ctx := context.Background()
	must := func(name string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("publish setup, %s: %v", name, err)
		}
	}
	must("ValidateMetadata", svc.ValidateMetadata(ctx, in.VersionID))
	must("VerifyAssets", svc.VerifyAssets(ctx, in.VersionID))
	must("ComputeMetadata", svc.ComputeMetadata(ctx, in.VersionID))
	outline, err := svc.BuildOutline(ctx, in.CourseID, in.VersionID)
	must("BuildOutline", err)
	must("IndexSearch", svc.IndexSearch(ctx, outline))
	must("WarmCache", svc.WarmCache(ctx, outline))
	_, err = svc.PromoteAndPublish(ctx, eventflow.NewFlow(), in.CourseID, in.VersionID, in.OldVersionID, in.Title)
	must("PromoteAndPublish", err)
}

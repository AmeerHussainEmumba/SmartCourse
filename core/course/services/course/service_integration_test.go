//go:build integration

// What this file checks, against real Postgres (RFC §18.2): the full
// author -> add module -> add lesson -> publish -> appears in catalogue ->
// detail round trip, blue-green promotion (old version superseded, new one
// ready), ownership enforcement (an instructor can't edit another's
// course), and that publishing an empty draft is rejected. Run with
// `make test-integration`; see docs/guides/testing.md.
//
// As of M2, Service.Publish starts a real Temporal workflow and needs a
// real client.Client to do it — these tests construct Service with a nil
// one (see newTestService) and drive the publish activities directly via
// runPublishPipeline instead of calling Publish, exercising the exact same
// Postgres/Redis effects (ValidateMetadata through PromoteAndPublish)
// without requiring a live Temporal server in this test tier.
// core/course/publishflow is where
// PublishCourseWorkflow's own orchestration (branching, concurrency,
// failure handling) is tested, via Temporal's own TestWorkflowEnvironment
// against these same real Activities — see docs/guides/testing.md for why
// the split exists and what each side actually covers.
package course_test

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// seedInstructor seeds course.instructor_mirror (what ListCatalogue joins
// against), mirroring what the course relay handler does in production in
// response to identity.user_registered. The course schema has no identity
// tables (ADR-0024), so nothing else is seeded.
func seedInstructor(t *testing.T, env *testenv.Env) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	if err := env.DB.Exec(`INSERT INTO instructor_mirror (user_id, full_name) VALUES (?, 'Test Instructor')`, id).Error; err != nil {
		t.Fatalf("seed instructor_mirror: %v", err)
	}
	return id
}

// newTestService builds a Service with no Temporal client — correct for
// every test in this file, since none of them call Publish directly (see
// runPublishPipeline). A nil client would panic if Publish were called on
// it; it's never called.
func newTestService(env *testenv.Env) *coursesvc.Service {
	r := flowtest.Runner(env.DB)
	testRunners.Store(env.DB, r)
	return coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, nil, "").WithRunner(r)
}

// testRunners holds the in-process flow runner of each service newTestService
// built, so a test can read back the events its flows produced.
var testRunners sync.Map

func runnerOf(env *testenv.Env) *eventflowtest.Inline {
	r, _ := testRunners.Load(env.DB)
	return r.(*eventflowtest.Inline)
}

// runPublishPipeline drives the course currently drafted under courseID
// through RFC §7.4's activity graph in the same order
// publishflow.PublishCourseWorkflow does, calling the same exported
// Service methods the real workflow's Activities forward to — real
// Postgres, real Redis, nothing mocked, just without a live Temporal
// server orchestrating it. Returns the final publish status so callers can
// assert on it the way they used to assert on Publish's old synchronous
// return value.
func runPublishPipeline(t *testing.T, svc *coursesvc.Service, courseID, instructorID uuid.UUID) *apiv1.PublishStatusResponse {
	t.Helper()
	ctx := context.Background()

	c, err := svc.GetCourse(ctx, courseID)
	if err != nil {
		t.Fatalf("GetCourse: %v", err)
	}
	if c.DraftVersionID == nil {
		t.Fatal("expected a draft version to publish")
	}
	draftID := *c.DraftVersionID
	oldID := c.PublishedVersionID

	if err := svc.ValidateMetadata(ctx, draftID); err != nil {
		t.Fatalf("ValidateMetadata: %v", err)
	}
	if err := svc.VerifyAssets(ctx, draftID); err != nil {
		t.Fatalf("VerifyAssets: %v", err)
	}
	if err := svc.ComputeMetadata(ctx, draftID); err != nil {
		t.Fatalf("ComputeMetadata: %v", err)
	}
	outline, err := svc.BuildOutline(ctx, courseID, draftID)
	if err != nil {
		t.Fatalf("BuildOutline: %v", err)
	}
	if err := svc.IndexSearch(ctx, outline); err != nil {
		t.Fatalf("IndexSearch: %v", err)
	}
	if err := svc.WarmCache(ctx, outline); err != nil {
		t.Fatalf("WarmCache: %v", err)
	}
	title := outline.Title
	if err := flowtest.Promote(svc, ctx, courseID, draftID, oldID, title); err != nil {
		t.Fatalf("PromoteAndPublish: %v", err)
	}

	status, err := svc.GetPublishStatus(ctx, courseID, instructorID)
	if err != nil {
		t.Fatalf("GetPublishStatus: %v", err)
	}
	return status
}

func TestCoursePublish_FullLifecycle(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instructorID := seedInstructor(t, env)

	courseResp, versionResp, err := svc.CreateCourse(ctx, instructorID, apiv1.CreateCourseRequest{
		Title: "Intro to Go", Slug: "intro-to-go", Description: "Learn Go",
	})
	if err != nil {
		t.Fatalf("CreateCourse: %v", err)
	}
	if versionResp.State != "draft" {
		t.Fatalf("expected new version to be draft, got %s", versionResp.State)
	}
	courseID := uuid.MustParse(courseResp.ID)

	// Publishing with no modules must fail (ValidateMetadata, RFC §7.4).
	if err := svc.ValidateMetadata(ctx, uuid.MustParse(versionResp.ID)); err == nil {
		t.Fatal("expected ValidateMetadata to fail with no modules")
	}

	mod, err := svc.AddModule(ctx, courseID, instructorID, apiv1.CreateModuleRequest{Title: "Basics", Position: 1})
	if err != nil {
		t.Fatalf("AddModule: %v", err)
	}
	moduleID := uuid.MustParse(mod.ID)

	if _, err := svc.AddLesson(ctx, courseID, instructorID, moduleID, apiv1.CreateLessonRequest{
		Title: "Hello World", Position: 1, ContentType: "text",
		Content: map[string]any{"body": "fmt.Println(\"hello\")"}, DurationS: 300,
	}); err != nil {
		t.Fatalf("AddLesson: %v", err)
	}

	published := runPublishPipeline(t, svc, courseID, instructorID)
	if published.State != "ready" {
		t.Fatalf("expected published version state 'ready', got %s", published.State)
	}

	// Catalogue must now list it.
	catalogue, err := svc.ListCatalogue(ctx, 20, "", "", "", "")
	if err != nil {
		t.Fatalf("ListCatalogue: %v", err)
	}
	found := false
	for _, item := range catalogue.Items {
		if item.Slug == "intro-to-go" {
			found = true
			if item.InstructorName != "Test Instructor" {
				t.Errorf("expected instructor name joined in catalogue row, got %q", item.InstructorName)
			}
		}
	}
	if !found {
		t.Fatal("expected published course to appear in catalogue")
	}

	// Detail must show the module and lesson.
	detail, err := svc.GetPublishedDetail(ctx, "intro-to-go")
	if err != nil {
		t.Fatalf("GetPublishedDetail: %v", err)
	}
	if len(detail.Modules) != 1 || len(detail.Modules[0].Lessons) != 1 {
		t.Fatalf("expected 1 module with 1 lesson in detail, got %+v", detail.Modules)
	}

	// IndexSearch's write side (ADR-0025, pulled forward from M3): the
	// published course must be findable by a real full-text query, not
	// just present in the catalogue's plain substring filter.
	results, err := svc.SearchCourses(ctx, "Go", 20)
	if err != nil {
		t.Fatalf("SearchCourses: %v", err)
	}
	searchFound := false
	for _, r := range results {
		if r.Slug == "intro-to-go" {
			searchFound = true
		}
	}
	if !searchFound {
		t.Fatalf("expected full-text search for %q to find intro-to-go, got %+v", "Go", results)
	}
}

func TestUpdateDraft_RejectsNonOwner(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()

	owner := seedInstructor(t, env)
	other := seedInstructor(t, env)

	courseResp, _, err := svc.CreateCourse(ctx, owner, apiv1.CreateCourseRequest{Title: "Owned Course", Slug: "owned-course"})
	if err != nil {
		t.Fatalf("CreateCourse: %v", err)
	}
	courseID := uuid.MustParse(courseResp.ID)

	_, err = svc.UpdateDraft(ctx, courseID, other, apiv1.UpdateDraftRequest{Title: "Hijacked"})
	if err == nil {
		t.Fatal("expected a non-owning instructor to be rejected")
	}
	appErr, ok := apperrors.As(err)
	if !ok || appErr.Code != "not_found" {
		t.Fatalf("expected not_found error (F-36: ownership denial must not reveal existence), got: %v", err)
	}
}

func TestCreateCourse_RejectsInvalidSlug(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instructorID := seedInstructor(t, env)

	_, _, err := svc.CreateCourse(ctx, instructorID, apiv1.CreateCourseRequest{Title: "Bad Slug", Slug: "Not A Valid Slug!"})
	if err == nil {
		t.Fatal("expected invalid slug format to be rejected")
	}
}

// --- supervisor-flagged gaps: module/lesson update, course archive, catalogue filters ---

func TestUpdateModule_UpdatesTitle_RejectsNonOwner(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instructorID := seedInstructor(t, env)

	courseResp, _, err := svc.CreateCourse(ctx, instructorID, apiv1.CreateCourseRequest{Title: "Edit Me", Slug: "edit-me"})
	if err != nil {
		t.Fatalf("CreateCourse: %v", err)
	}
	courseID := uuid.MustParse(courseResp.ID)

	mod, err := svc.AddModule(ctx, courseID, instructorID, apiv1.CreateModuleRequest{Title: "Original", Position: 1})
	if err != nil {
		t.Fatalf("AddModule: %v", err)
	}
	moduleID := uuid.MustParse(mod.ID)

	updated, err := svc.UpdateModule(ctx, courseID, instructorID, moduleID, apiv1.UpdateModuleRequest{Title: "Renamed"})
	if err != nil {
		t.Fatalf("UpdateModule: %v", err)
	}
	if updated.Title != "Renamed" {
		t.Fatalf("expected title 'Renamed', got %q", updated.Title)
	}

	other := seedInstructor(t, env)
	if _, err := svc.UpdateModule(ctx, courseID, other, moduleID, apiv1.UpdateModuleRequest{Title: "Hijacked"}); err == nil {
		t.Fatal("expected a non-owning instructor to be rejected")
	}
}

func TestUpdateLesson_UpdatesContentAndRecomputesTotals(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instructorID := seedInstructor(t, env)

	courseResp, _, err := svc.CreateCourse(ctx, instructorID, apiv1.CreateCourseRequest{Title: "Lesson Edit", Slug: "lesson-edit"})
	if err != nil {
		t.Fatalf("CreateCourse: %v", err)
	}
	courseID := uuid.MustParse(courseResp.ID)

	mod, err := svc.AddModule(ctx, courseID, instructorID, apiv1.CreateModuleRequest{Title: "Basics", Position: 1})
	if err != nil {
		t.Fatalf("AddModule: %v", err)
	}
	moduleID := uuid.MustParse(mod.ID)

	lesson, err := svc.AddLesson(ctx, courseID, instructorID, moduleID, apiv1.CreateLessonRequest{
		Title: "Draft Lesson", Position: 1, ContentType: "text",
		Content: map[string]any{"body": "v1"}, DurationS: 60,
	})
	if err != nil {
		t.Fatalf("AddLesson: %v", err)
	}
	lessonID := uuid.MustParse(lesson.ID)

	updated, err := svc.UpdateLesson(ctx, courseID, instructorID, lessonID, apiv1.UpdateLessonRequest{
		Title: "Final Lesson", ContentType: "video",
		Content: map[string]any{"url": "https://example.com/video"}, DurationS: 600,
	})
	if err != nil {
		t.Fatalf("UpdateLesson: %v", err)
	}
	if updated.Title != "Final Lesson" || updated.ContentType != "video" || updated.DurationS != 600 {
		t.Fatalf("unexpected updated lesson: %+v", updated)
	}
	// LessonKey must survive the update unchanged — progress tracks on it, not ID (ADR-0011).
	if updated.LessonKey != lesson.LessonKey {
		t.Fatalf("expected lesson_key to stay stable, got %q want %q", updated.LessonKey, lesson.LessonKey)
	}

	runPublishPipeline(t, svc, courseID, instructorID)
	detail, err := svc.GetPublishedDetail(ctx, "lesson-edit")
	if err != nil {
		t.Fatalf("GetPublishedDetail: %v", err)
	}
	if len(detail.Modules) != 1 || len(detail.Modules[0].Lessons) != 1 || detail.Modules[0].Lessons[0].DurationS != 600 {
		t.Fatalf("expected published detail to reflect the updated lesson's duration, got %+v", detail.Modules)
	}
}

// TestUpdateLesson_OmittingContentPreservesIt is the regression test for a
// confirmed bug: a PATCH that only means to change title/duration_s (no
// "content" field in the request — the ordinary way to call PATCH) must
// not wipe the lesson's existing content. It previously did: Content had
// no required binding, so an omitted field bound to nil, which was
// marshalled and written over the stored content as literal JSON null.
func TestUpdateLesson_OmittingContentPreservesIt(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instructorID := seedInstructor(t, env)

	courseResp, _, err := svc.CreateCourse(ctx, instructorID, apiv1.CreateCourseRequest{Title: "Keep Content", Slug: "keep-content"})
	if err != nil {
		t.Fatalf("CreateCourse: %v", err)
	}
	courseID := uuid.MustParse(courseResp.ID)

	mod, err := svc.AddModule(ctx, courseID, instructorID, apiv1.CreateModuleRequest{Title: "Basics", Position: 1})
	if err != nil {
		t.Fatalf("AddModule: %v", err)
	}
	moduleID := uuid.MustParse(mod.ID)

	lesson, err := svc.AddLesson(ctx, courseID, instructorID, moduleID, apiv1.CreateLessonRequest{
		Title: "Draft Lesson", Position: 1, ContentType: "text",
		Content: map[string]any{"body": "important content"}, DurationS: 60,
	})
	if err != nil {
		t.Fatalf("AddLesson: %v", err)
	}
	lessonID := uuid.MustParse(lesson.ID)

	// No Content field set — simulates a client PATCHing only duration_s.
	updated, err := svc.UpdateLesson(ctx, courseID, instructorID, lessonID, apiv1.UpdateLessonRequest{
		Title: "Draft Lesson", ContentType: "text", DurationS: 120,
	})
	if err != nil {
		t.Fatalf("UpdateLesson: %v", err)
	}
	if updated.DurationS != 120 {
		t.Fatalf("expected duration_s to be updated to 120, got %d", updated.DurationS)
	}
	if updated.Content["body"] != "important content" {
		t.Fatalf("expected content to survive an update that omitted it, got %+v", updated.Content)
	}

	// Re-fetch independently of the returned response, straight from the
	// published detail, so the assertion isn't just checking what the
	// method happens to echo back.
	runPublishPipeline(t, svc, courseID, instructorID)
	detail, err := svc.GetPublishedDetail(ctx, "keep-content")
	if err != nil {
		t.Fatalf("GetPublishedDetail: %v", err)
	}
	if len(detail.Modules) != 1 || len(detail.Modules[0].Lessons) != 1 {
		t.Fatalf("expected 1 module with 1 lesson, got %+v", detail.Modules)
	}
	if detail.Modules[0].Lessons[0].Content["body"] != "important content" {
		t.Fatalf("expected persisted content to still carry 'important content', got %+v", detail.Modules[0].Lessons[0].Content)
	}
}

func TestArchiveCourse_HidesFromCatalogueAndDetail_RejectsNonOwner(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instructorID := seedInstructor(t, env)

	courseResp, _, err := svc.CreateCourse(ctx, instructorID, apiv1.CreateCourseRequest{Title: "Archive Me", Slug: "archive-me"})
	if err != nil {
		t.Fatalf("CreateCourse: %v", err)
	}
	courseID := uuid.MustParse(courseResp.ID)

	mod, err := svc.AddModule(ctx, courseID, instructorID, apiv1.CreateModuleRequest{Title: "Basics", Position: 1})
	if err != nil {
		t.Fatalf("AddModule: %v", err)
	}
	if _, err := svc.AddLesson(ctx, courseID, instructorID, uuid.MustParse(mod.ID), apiv1.CreateLessonRequest{
		Title: "Lesson", Position: 1, ContentType: "text", Content: map[string]any{"body": "x"}, DurationS: 60,
	}); err != nil {
		t.Fatalf("AddLesson: %v", err)
	}
	runPublishPipeline(t, svc, courseID, instructorID)

	other := seedInstructor(t, env)
	if err := svc.ArchiveCourse(ctx, courseID, other); err == nil {
		t.Fatal("expected a non-owning instructor to be rejected")
	}

	if err := svc.ArchiveCourse(ctx, courseID, instructorID); err != nil {
		t.Fatalf("ArchiveCourse: %v", err)
	}

	// course.course_archived must be produced by the same transaction as
	// archived_at — this is the only channel enrollment.Handlers'
	// handleCourseArchived has to react and withdraw active students (RFC §4.4: no
	// direct cross-module call exists). The rejected non-owner produced none.
	var archivedEventCount int
	for _, e := range runnerOf(env).Events() {
		if e.EventType == "course.course_archived" && e.AggregateID == courseID {
			archivedEventCount++
		}
	}
	if archivedEventCount != 1 {
		t.Fatalf("expected exactly 1 course.course_archived event, got %d", archivedEventCount)
	}

	catalogue, err := svc.ListCatalogue(ctx, 20, "", "", "", "")
	if err != nil {
		t.Fatalf("ListCatalogue: %v", err)
	}
	for _, item := range catalogue.Items {
		if item.Slug == "archive-me" {
			t.Fatal("expected archived course to be absent from the catalogue")
		}
	}

	if _, err := svc.GetPublishedDetail(ctx, "archive-me"); err == nil {
		t.Fatal("expected archived course detail to be not found")
	}
}

func TestListCatalogue_FiltersByCategoryLevelAndSearch(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instructorID := seedInstructor(t, env)

	beginner, backend := "beginner", "backend"
	publish := func(title, slug string, category, level *string) {
		t.Helper()
		cResp, _, err := svc.CreateCourse(ctx, instructorID, apiv1.CreateCourseRequest{
			Title: title, Slug: slug, Category: category, Level: level,
		})
		if err != nil {
			t.Fatalf("CreateCourse %s: %v", slug, err)
		}
		courseID := uuid.MustParse(cResp.ID)
		mod, err := svc.AddModule(ctx, courseID, instructorID, apiv1.CreateModuleRequest{Title: "M1", Position: 1})
		if err != nil {
			t.Fatalf("AddModule %s: %v", slug, err)
		}
		if _, err := svc.AddLesson(ctx, courseID, instructorID, uuid.MustParse(mod.ID), apiv1.CreateLessonRequest{
			Title: "L1", Position: 1, ContentType: "text", Content: map[string]any{"body": "x"}, DurationS: 60,
		}); err != nil {
			t.Fatalf("AddLesson %s: %v", slug, err)
		}
		runPublishPipeline(t, svc, courseID, instructorID)
	}
	publish("Go for Beginners", "go-for-beginners", &backend, &beginner)
	publish("Rust Internals", "rust-internals", nil, nil)

	byCategory, err := svc.ListCatalogue(ctx, 20, "", "backend", "", "")
	if err != nil {
		t.Fatalf("ListCatalogue by category: %v", err)
	}
	if len(byCategory.Items) != 1 || byCategory.Items[0].Slug != "go-for-beginners" {
		t.Fatalf("expected category filter to return only go-for-beginners, got %+v", byCategory.Items)
	}

	bySearch, err := svc.ListCatalogue(ctx, 20, "", "", "", "rust")
	if err != nil {
		t.Fatalf("ListCatalogue by search: %v", err)
	}
	if len(bySearch.Items) != 1 || bySearch.Items[0].Slug != "rust-internals" {
		t.Fatalf("expected search 'rust' to return only rust-internals, got %+v", bySearch.Items)
	}

	byLevel, err := svc.ListCatalogue(ctx, 20, "", "", "beginner", "")
	if err != nil {
		t.Fatalf("ListCatalogue by level: %v", err)
	}
	if len(byLevel.Items) != 1 || byLevel.Items[0].Slug != "go-for-beginners" {
		t.Fatalf("expected level filter to return only go-for-beginners, got %+v", byLevel.Items)
	}
}

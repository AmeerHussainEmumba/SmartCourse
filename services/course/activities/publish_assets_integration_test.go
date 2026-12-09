//go:build integration

package activities_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/activities"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/assets"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/course"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/internal/miniotest"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/publishflow"
)

// The real VerifyAssets, against a real MinIO, through the Activities:
// a draft that references an asset which was never uploaded fails the publish
// cleanly (publish_failed with a readable error, live version untouched, no
// course_published event), and a draft whose asset was uploaded publishes.

// runPublish drives the activities in the order of the publish graph
// (libs/contracts/publishflow.ActivityNames), the way the publishing worker's
// workflow does, and on the first failure records it with MarkPublishFailed.
// It calls the Activities methods directly: the workflow itself lives in
// services/course/publishflow, and the combined workflow+activities path is proven by
// the container E2E tests (E01, E12).
func runPublish(t *testing.T, a *activities.Activities, in publishflow.PublishWorkflowInput) error {
	t.Helper()
	ctx := context.Background()
	a.WithFlow(func(context.Context) eventflow.Flow { return eventflow.NewFlow() })
	fail := func(name string, err error) error {
		var appErr *temporal.ApplicationError
		if !errors.As(err, &appErr) || appErr.Type() != publishflow.FailureType {
			t.Fatalf("%s failed with %v, want an ApplicationError of type %s", name, err, publishflow.FailureType)
		}
		ev, mErr := a.MarkPublishFailed(ctx, in.VersionID, appErr.Message(), name)
		if mErr != nil {
			t.Fatalf("MarkPublishFailed: %v", mErr)
		}
		record(a, ev)
		return err
	}
	if err := a.ValidateMetadata(ctx, in.VersionID); err != nil {
		return fail(publishflow.ActivityValidateMetadata, err)
	}
	if err := a.VerifyAssets(ctx, in.VersionID); err != nil {
		return fail(publishflow.ActivityVerifyAssets, err)
	}
	if err := a.ComputeMetadata(ctx, in.VersionID); err != nil {
		return fail(publishflow.ActivityComputeMetadata, err)
	}
	outline, err := a.BuildOutline(ctx, in.CourseID, in.VersionID)
	if err != nil {
		return fail(publishflow.ActivityBuildOutline, err)
	}
	if err := a.IndexSearch(ctx, *outline); err != nil {
		return fail(publishflow.ActivityIndexSearch, err)
	}
	if err := a.WarmCache(ctx, *outline); err != nil {
		return fail(publishflow.ActivityWarmCache, err)
	}
	ev, err := a.PromoteAndPublish(ctx, in.CourseID, in.VersionID, in.OldVersionID, in.Title)
	if err != nil {
		return fail(publishflow.ActivityPromoteAndPublish, err)
	}
	record(a, ev)
	return nil
}

// recorded holds the events the publish activities returned, per Activities: what
// the workflow would hand to the publish step.
var recorded sync.Map

func record(a *activities.Activities, ev *eventflow.EventInput) {
	if ev == nil {
		return
	}
	v, _ := recorded.LoadOrStore(a, &[]eventflow.EventInput{})
	p := v.(*[]eventflow.EventInput)
	*p = append(*p, *ev)
}

// countEvents is how many events of eventType for aggregateID the activities
// returned.
func countEvents(a *activities.Activities, eventType string, aggregateID uuid.UUID) int {
	v, ok := recorded.Load(a)
	if !ok {
		return 0
	}
	n := 0
	for _, e := range *v.(*[]eventflow.EventInput) {
		if e.EventType == eventType && e.AggregateID == aggregateID {
			n++
		}
	}
	return n
}

func seedInstructor(t *testing.T, env *testenv.Env) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	if err := env.DB.Exec(`INSERT INTO instructor_mirror (user_id, full_name) VALUES (?, 'Activities Instructor')`, id).Error; err != nil {
		t.Fatalf("seed instructor_mirror: %v", err)
	}
	return id
}

func TestActivities_MissingAsset_FailsCleanly_LiveVersionUntouched(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	m := miniotest.Setup(t)
	store, err := assets.New(m.Config)
	if err != nil {
		t.Fatal(err)
	}
	svc := course.NewService(course.NewRepository(env.DB), env.RDB, nil, "").WithAssetStore(store)
	acts := activities.NewActivities(svc)
	ctx := context.Background()
	instr := seedInstructor(t, env)

	cResp, vResp, err := svc.CreateCourse(ctx, instr, course.CreateCourseRequest{Title: "Live Title", Slug: "asset-live", Description: "d"})
	if err != nil {
		t.Fatal(err)
	}
	courseID, v1 := uuid.MustParse(cResp.ID), uuid.MustParse(vResp.ID)
	mod, err := svc.AddModule(ctx, courseID, instr, course.CreateModuleRequest{Title: "M", Position: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AddLesson(ctx, courseID, instr, uuid.MustParse(mod.ID), course.CreateLessonRequest{Title: "L", Position: 1, ContentType: "text", Content: map[string]any{"b": "x"}, DurationS: 5}); err != nil {
		t.Fatal(err)
	}
	if err := runPublish(t, acts, publishflow.PublishWorkflowInput{CourseID: courseID, VersionID: v1, Title: "Live Title"}); err != nil {
		t.Fatalf("first publish: %v", err)
	}

	// A second draft whose lesson references an asset nobody uploaded.
	v2 := uuid.Must(uuid.NewV7())
	if err := env.DB.Exec(`INSERT INTO course_versions (id, course_id, version_number, state, title, description, tags) VALUES (?, ?, 2, 'draft', 'Draft Title', 'd', '{}')`, v2, courseID).Error; err != nil {
		t.Fatal(err)
	}
	if err := env.DB.Exec(`UPDATE courses SET draft_version_id = ? WHERE id = ?`, v2, courseID).Error; err != nil {
		t.Fatal(err)
	}
	mod2, err := svc.AddModule(ctx, courseID, instr, course.CreateModuleRequest{Title: "M2", Position: 1})
	if err != nil {
		t.Fatal(err)
	}
	missing := "courses/" + courseID.String() + "/assets/" + uuid.NewString() + ".mp4"
	if _, err := svc.AddLesson(ctx, courseID, instr, uuid.MustParse(mod2.ID), course.CreateLessonRequest{
		Title: "Video", Position: 1, ContentType: "video", Content: map[string]any{}, AssetKey: &missing, DurationS: 60,
	}); err != nil {
		t.Fatal(err)
	}

	err = runPublish(t, acts, publishflow.PublishWorkflowInput{CourseID: courseID, VersionID: v2, OldVersionID: &v1, Title: "Draft Title"})
	if err == nil {
		t.Fatal("publish succeeded although a lesson references a missing asset")
	}

	var state string
	var perr *string
	env.DB.Raw(`SELECT state::text, publish_error FROM course_versions WHERE id = ?`, v2).Row().Scan(&state, &perr)
	if state != "publish_failed" || perr == nil || !strings.Contains(*perr, "asset not found") {
		t.Fatalf("v2 state=%q publish_error=%v, want publish_failed with the generic asset-not-found reason", state, perr)
	}
	var published *uuid.UUID
	env.DB.Raw(`SELECT published_version_id FROM courses WHERE id = ?`, courseID).Row().Scan(&published)
	if published == nil || *published != v1 {
		t.Fatalf("live version changed: %v, want %s", published, v1)
	}
	var v1State string
	env.DB.Raw(`SELECT state::text FROM course_versions WHERE id = ?`, v1).Row().Scan(&v1State)
	if v1State != "ready" {
		t.Fatalf("live version state %q, want ready", v1State)
	}
	detail, err := svc.GetPublishedDetail(ctx, "asset-live")
	if err != nil || detail.Version.Title != "Live Title" {
		t.Fatalf("students no longer see the live version: %v %+v", err, detail)
	}
	var events int
	events = countEvents(acts, "course.course_published", courseID)
	if events != 1 {
		t.Fatalf("%d course_published events, want only the first publish's", events)
	}

	// Upload the asset for real, point the lesson at it, and the same version publishes.
	resp, err := svc.CreateUploadURL(ctx, instr, course.UploadURLRequest{CourseID: courseID.String(), ContentType: "video/mp4", SizeBytes: 16})
	if err != nil {
		t.Fatal(err)
	}
	if got := miniotest.Upload(t, resp.UploadURL, resp.Headers, []byte("0123456789abcdef")); got != 200 {
		t.Fatalf("upload status %d", got)
	}
	if err := env.DB.Exec(`UPDATE lessons SET asset_key = ? WHERE asset_key = ?`, resp.AssetKey, missing).Error; err != nil {
		t.Fatal(err)
	}
	if err := runPublish(t, acts, publishflow.PublishWorkflowInput{CourseID: courseID, VersionID: v2, OldVersionID: &v1, Title: "Draft Title"}); err != nil {
		t.Fatalf("publish after uploading the asset: %v", err)
	}
	env.DB.Raw(`SELECT published_version_id FROM courses WHERE id = ?`, courseID).Row().Scan(&published)
	if published == nil || *published != v2 {
		t.Fatalf("published = %v, want %s", published, v2)
	}
}

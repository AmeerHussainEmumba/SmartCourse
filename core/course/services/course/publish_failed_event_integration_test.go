//go:build integration

// What this file checks, against real Postgres: course.publish_failed is
// described in the transaction that moves a version to publish_failed, once per
// failure. A repeated failure step, a reconciler pass that loses to a
// completion, and a successful publish produce none; a retry-then-fail-again is
// a second failure and produces a second event. The reason is bounded.
package course_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// payloadsOf decodes the publish_failed payloads of evs.
func payloadsOf(t *testing.T, evs []eventflow.EventInput) []domain.PublishFailedPayload {
	t.Helper()
	var out []domain.PublishFailedPayload
	for _, e := range evs {
		var p domain.PublishFailedPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			t.Fatal(err)
		}
		out = append(out, p)
	}
	return out
}

// failedBy are the publish_failed events the failure step returned for svc.
func failedBy(t *testing.T, svc *coursesvc.Service, courseID uuid.UUID) []domain.PublishFailedPayload {
	t.Helper()
	return payloadsOf(t, flowtest.Produced(svc, domain.EventPublishFailed, courseID))
}

func TestMarkPublishFailed_ReturnsPublishFailedWithTheTransition(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, draft := coursetest.NewCourse(t, svc, instr, "pf-basic", "Failing Course")

	if err := flowtest.MarkFailed(svc, ctx, draft, "asset not found", "VerifyAssets"); err != nil {
		t.Fatal(err)
	}
	evs := failedBy(t, svc, courseID)
	if len(evs) != 1 {
		t.Fatalf("publish_failed events: %d, want 1", len(evs))
	}
	p := evs[0]
	if p.CourseID != courseID || p.VersionID != draft || p.VersionNumber != 1 || p.Title != "Failing Course" ||
		p.InstructorID != instr || p.FailedActivity != "VerifyAssets" || p.Reason != "asset not found" || p.FailedAt.IsZero() {
		t.Errorf("payload = %+v", p)
	}
	if first := flowtest.Produced(svc, domain.EventPublishFailed, courseID)[0]; first.AggregateType != "course" || first.Seq == 0 {
		t.Errorf("event envelope = %+v, want aggregate course and an ordering number", first)
	}

	// A repeat of the failure step after the first one committed (another workflow
	// run, or two at once) changes nothing and produces no event, however many
	// times it runs.
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := flowtest.MarkFailed(svc, ctx, draft, "asset not found", "VerifyAssets"); err != nil {
				t.Errorf("repeat: %v", err)
			}
		}()
	}
	wg.Wait()
	if n := len(failedBy(t, svc, courseID)); n != 1 {
		t.Fatalf("publish_failed events after repeated and concurrent failure steps: %d, want 1", n)
	}
}

func TestMarkPublishFailed_ASecondFailureAfterARetryIsASecondEvent(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, draft := coursetest.NewCourse(t, svc, instr, "pf-twice", "Twice")

	if err := flowtest.MarkFailed(svc, ctx, draft, "first", "ValidateMetadata"); err != nil {
		t.Fatal(err)
	}
	// The instructor publishes again (publish_failed -> publishing) and it fails again.
	if err := env.DB.Exec(`UPDATE course_versions SET state = 'publishing' WHERE id = ?`, draft).Error; err != nil {
		t.Fatal(err)
	}
	if err := flowtest.MarkFailed(svc, ctx, draft, "second", "BuildOutline"); err != nil {
		t.Fatal(err)
	}
	evs := failedBy(t, svc, courseID)
	if len(evs) != 2 || evs[0].Reason != "first" || evs[1].Reason != "second" || evs[1].FailedActivity != "BuildOutline" {
		t.Fatalf("events = %+v, want one per failure", evs)
	}
}

func TestMarkPublishFailed_ReasonAndActivityAreBounded(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	instr := coursetest.SeedInstructor(t, env)
	courseID, draft := coursetest.NewCourse(t, svc, instr, "pf-long", "Long")

	long := strings.Repeat("é", 5000) + string([]byte{0xff}) + "tail"
	if err := flowtest.MarkFailed(svc, context.Background(), draft, long, strings.Repeat("A", 1000)); err != nil {
		t.Fatal(err)
	}
	evs := failedBy(t, svc, courseID)
	if len(evs) != 1 {
		t.Fatalf("events: %d", len(evs))
	}
	if n := len([]rune(evs[0].Reason)); n != 500 {
		t.Errorf("reason has %d characters, want it cut to 500", n)
	}
	if n := len(evs[0].FailedActivity); n != 100 {
		t.Errorf("failed_activity has %d characters, want 100", n)
	}
}

func TestReconcile_ReleaseProducesPublishFailedOnce(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	instr := coursetest.SeedInstructor(t, env)
	fake := &reconcileFake{describe: func(string) (enumspb.WorkflowExecutionStatus, error) {
		return enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, nil
	}}
	svc := newReconcileSvc(env, fake)
	_, vid := publishingVersion(t, env, svc, instr, "pf-recon")

	// Two replicas reconcile at once, then a third pass: one failure, one event.
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := svc.ReconcileStalePublishes(context.Background()); err != nil {
				t.Errorf("reconcile: %v", err)
			}
		}()
	}
	wg.Wait()
	if _, err := svc.ReconcileStalePublishes(context.Background()); err != nil {
		t.Fatal(err)
	}
	evs := payloadsOf(t, fake.events)
	if len(evs) != 1 {
		t.Fatalf("publish_failed events after reconciliation: %d, want 1", len(evs))
	}
	if evs[0].VersionID != vid || evs[0].FailedActivity != domain.FailedActivityReconciler || !strings.Contains(strings.ToLower(evs[0].Reason), "terminated") {
		t.Errorf("payload = %+v", evs[0])
	}
}

func TestReconcile_LosingToACompletionProducesNoPublishFailed(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	instr := coursetest.SeedInstructor(t, env)
	var svc *coursesvc.Service
	var courseID, vid uuid.UUID
	fake := &reconcileFake{}
	fake.describe = func(string) (enumspb.WorkflowExecutionStatus, error) {
		if err := flowtest.Promote(svc, context.Background(), courseID, vid, nil, "Race"); err != nil {
			t.Errorf("promote: %v", err)
		}
		return enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, nil
	}
	svc = newReconcileSvc(env, fake)
	courseID, vid = publishingVersion(t, env, svc, instr, "pf-race")
	if _, err := svc.ReconcileStalePublishes(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(fake.events); n != 0 {
		t.Fatalf("publish_failed events for a publish that completed: %d, want 0", n)
	}
}

func TestPublishSuccess_ProducesNoPublishFailed(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	instr := coursetest.SeedInstructor(t, env)
	courseID, _ := coursetest.NewCourse(t, svc, instr, "pf-ok", "Fine")
	authorDraft(t, svc, courseID, instr, 1, 1)
	runPublishPipeline(t, svc, courseID, instr)
	if n := len(failedBy(t, svc, courseID)); n != 0 {
		t.Fatalf("publish_failed events for a successful publish: %d", n)
	}
}

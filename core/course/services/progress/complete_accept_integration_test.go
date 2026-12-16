//go:build integration

// PUT /enrollments/{id}/lessons/{lessonKey}/complete answers 202 (ADR-0038): what
// the service checks from its own schema before it starts the workflow, and what
// it starts. Against real Postgres with a fake Flows.
package progress_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	progressrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/progress"
	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/progresstest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/google/uuid"
)

type started struct {
	name, id string
	in       any
}

// fakeDispatcher records the workflows the service starts; it never runs them.
type fakeDispatcher struct {
	mu        sync.Mutex
	accepts   []started
	acceptErr error
}

func (f *fakeDispatcher) Run(context.Context, string, string, any) (json.RawMessage, error) {
	return nil, errors.New("fakeDispatcher: completing a lesson must not wait for the workflow")
}

func (f *fakeDispatcher) Start(_ context.Context, name, id string, in any, _ ...eventflow.StartOption) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.acceptErr != nil {
		return f.acceptErr
	}
	f.accepts = append(f.accepts, started{name, id, in})
	return nil
}

func acceptFixture(t *testing.T) (*testenv.Env, *progresssvc.Service, *fakeDispatcher) {
	t.Helper()
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	f := &fakeDispatcher{}
	return env, progresssvc.NewService(progressrepo.NewRepository(env.DB)).WithRunner(f), f
}

// A valid completion starts one CompleteLessonWorkflow with the three ids and
// writes nothing itself.
func TestMarkComplete_StartsTheWorkflowAndWritesNothing(t *testing.T) {
	env, svc, f := acceptFixture(t)
	enrollment, keys, student := progresstest.SeedEnrollmentWithTwoLessons(t, env)

	if err := svc.MarkComplete(context.Background(), student, enrollment, keys[0]); err != nil {
		t.Fatal(err)
	}

	if len(f.accepts) != 1 || f.accepts[0].name != courseflow.CompleteLessonWorkflowName {
		t.Fatalf("started %+v, want one %s", f.accepts, courseflow.CompleteLessonWorkflowName)
	}
	in, ok := f.accepts[0].in.(courseflow.CompleteLessonInput)
	if !ok || in.StudentID != student || in.EnrollmentID != enrollment || in.LessonKey != keys[0] {
		t.Errorf("input = %+v, want the student, enrollment and lesson", f.accepts[0].in)
	}
	var done int64
	env.DB.Raw(`SELECT count(*) FROM lesson_progress WHERE enrollment_id = ? AND completed_at IS NOT NULL`, enrollment).Row().Scan(&done)
	if done != 0 {
		t.Errorf("%d lessons completed by the API itself, want 0 (the workflow does it)", done)
	}
}

// Refusals the API can see on its own start nothing.
func TestMarkComplete_CheapRefusals_StartNothing(t *testing.T) {
	env, svc, f := acceptFixture(t)
	ctx := context.Background()
	enrollment, keys, student := progresstest.SeedEnrollmentWithTwoLessons(t, env)

	for _, c := range []struct {
		name       string
		student    uuid.UUID
		enrollment uuid.UUID
		lesson     uuid.UUID
		code       string
	}{
		{"unknown enrollment", student, uuid.New(), keys[0], "not_found"},
		{"another student's enrollment", uuid.New(), enrollment, keys[0], "not_your_enrollment"},
		{"a lesson of another course", student, enrollment, uuid.New(), "lesson_not_found"},
	} {
		if err := svc.MarkComplete(ctx, c.student, c.enrollment, c.lesson); progresstest.Code(err) != c.code {
			t.Errorf("%s: %v, want %s", c.name, err, c.code)
		}
	}
	env.DB.Exec(`UPDATE enrollments SET status = 'withdrawn', withdrawn_at = now() WHERE id = ?`, enrollment)
	if err := svc.MarkComplete(ctx, student, enrollment, keys[0]); progresstest.Code(err) != "enrollment_not_active" {
		t.Errorf("withdrawn enrollment: %v, want enrollment_not_active", err)
	}
	if len(f.accepts) != 0 {
		t.Errorf("%d workflows started for refused requests, want 0", len(f.accepts))
	}
}

// A completed enrollment re-confirming a lesson is accepted and starts nothing:
// there is nothing left to change (RFC 8.3).
func TestMarkComplete_CompletedEnrollment_IsAcceptedAndStartsNothing(t *testing.T) {
	env, svc, f := acceptFixture(t)
	enrollment, keys, student := progresstest.SeedEnrollmentWithTwoLessons(t, env)
	env.DB.Exec(`UPDATE enrollments SET status = 'completed', completed_at = now() WHERE id = ?`, enrollment)

	if err := svc.MarkComplete(context.Background(), student, enrollment, keys[0]); err != nil {
		t.Fatalf("a completed enrollment must accept a repeat: %v", err)
	}
	if len(f.accepts) != 0 {
		t.Errorf("%d workflows started, want 0", len(f.accepts))
	}
}

// Temporal unreachable: the error (a 503 from the real runner) comes back.
func TestMarkComplete_StartFailureIsReturned(t *testing.T) {
	env, svc, f := acceptFixture(t)
	f.acceptErr = apperrors.ErrUnavailable
	enrollment, keys, student := progresstest.SeedEnrollmentWithTwoLessons(t, env)
	if err := svc.MarkComplete(context.Background(), student, enrollment, keys[0]); err == nil {
		t.Fatal("want the start error")
	}
}

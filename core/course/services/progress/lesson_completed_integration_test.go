//go:build integration

// What this file checks, against real Postgres: progress.lesson_completed is
// produced once per lesson completion, in the same transaction as the
// lesson_progress update. An idempotent repeat, a concurrent duplicate and a
// rejected request produce nothing; a completion that finishes the course
// produces the lesson event and then course_completed.
package progress_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	progressrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/progress"
	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func eventCount(t *testing.T, env *testenv.Env, eventType string, enrollmentID uuid.UUID) int64 {
	t.Helper()
	return int64(len(producedEvents(env, eventType, enrollmentID)))
}

// runners holds the in-process flow runner of each database connection, so a
// test can read back the events its flows produced.
var runners sync.Map

// newSvc is a progress service whose workflow runs in process over env.DB.
func newSvc(env *testenv.Env) *progresssvc.Service {
	r, _ := runners.LoadOrStore(env.DB, flowtest.Runner(env.DB))
	return progresssvc.NewService(progressrepo.NewRepository(env.DB)).WithRunner(r.(*eventflowtest.Inline))
}

// producedEvents are the events of eventType for aggregateID (the enrollment) the
// flows produced, in order; an empty aggregateID matches any.
func producedEvents(env *testenv.Env, eventType string, aggregateID uuid.UUID) []eventflow.EventInput {
	r, ok := runners.Load(env.DB)
	if !ok {
		return nil
	}
	var out []eventflow.EventInput
	for _, e := range r.(*eventflowtest.Inline).Events() {
		if e.EventType == eventType && (aggregateID == uuid.Nil || e.AggregateID == aggregateID) {
			out = append(out, e)
		}
	}
	return out
}

func TestMarkComplete_WritesLessonCompletedOncePerLesson(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newSvc(env)
	ctx := context.Background()
	enrollmentID, lessonKeys, studentID := seedEnrollmentWithTwoLessons(t, env)

	if err := svc.MarkComplete(ctx, studentID, enrollmentID, lessonKeys[0]); err != nil {
		t.Fatal(err)
	}
	if n := eventCount(t, env, domain.EventLessonCompleted, enrollmentID); n != 1 {
		t.Fatalf("lesson_completed events after one completion: %d, want 1", n)
	}
	// The idempotent repeat (RFC §8.3) changes no row and must write nothing.
	for range 3 {
		if err := svc.MarkComplete(ctx, studentID, enrollmentID, lessonKeys[0]); err != nil {
			t.Fatal(err)
		}
	}
	if n := eventCount(t, env, domain.EventLessonCompleted, enrollmentID); n != 1 {
		t.Fatalf("lesson_completed events after repeats of the same lesson: %d, want 1", n)
	}

	first := producedEvents(env, domain.EventLessonCompleted, enrollmentID)[0]
	if first.AggregateType != "enrollment" {
		t.Errorf("aggregate_type = %q, want enrollment", first.AggregateType)
	}
	var p domain.LessonCompletedPayload
	if err := json.Unmarshal(first.Payload, &p); err != nil {
		t.Fatal(err)
	}
	var rowDone string
	_ = env.DB.Raw(`SELECT to_char(completed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US') FROM lesson_progress WHERE enrollment_id = ? AND lesson_key = ?`,
		enrollmentID, lessonKeys[0]).Row().Scan(&rowDone)
	if p.EnrollmentID != enrollmentID || p.StudentID != studentID || p.LessonKey != lessonKeys[0] || p.CompletedAt.IsZero() {
		t.Errorf("payload = %+v", p)
	}
	if got := p.CompletedAt.UTC().Format("2006-01-02T15:04:05.000000"); got != rowDone {
		t.Errorf("payload completed_at %s differs from the lesson_progress row %s", got, rowDone)
	}
	if n := eventCount(t, env, domain.EventCourseCompleted, enrollmentID); n != 0 {
		t.Errorf("course_completed written after 1 of 2 lessons: %d", n)
	}

	// The last lesson writes its own lesson event and then course_completed.
	if err := svc.MarkComplete(ctx, studentID, enrollmentID, lessonKeys[1]); err != nil {
		t.Fatal(err)
	}
	if n := eventCount(t, env, domain.EventLessonCompleted, enrollmentID); n != 2 {
		t.Errorf("lesson_completed events after both lessons: %d, want 2", n)
	}
	if n := eventCount(t, env, domain.EventCourseCompleted, enrollmentID); n != 1 {
		t.Errorf("course_completed events: %d, want 1", n)
	}
	lessons, completed := producedEvents(env, domain.EventLessonCompleted, enrollmentID), producedEvents(env, domain.EventCourseCompleted, enrollmentID)
	if last := lessons[len(lessons)-1]; last.Seq >= completed[0].Seq {
		t.Errorf("lesson_completed (seq %d) must precede course_completed (seq %d)", last.Seq, completed[0].Seq)
	}
	// A completed enrollment re-confirming a lesson stays silent.
	if err := svc.MarkComplete(ctx, studentID, enrollmentID, lessonKeys[1]); err != nil {
		t.Fatal(err)
	}
	if n := eventCount(t, env, domain.EventLessonCompleted, enrollmentID); n != 2 {
		t.Errorf("lesson_completed events after a repeat on a completed enrollment: %d, want 2", n)
	}
}

func TestMarkComplete_ConcurrentSameLessonWritesLessonCompletedOnce(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newSvc(env)
	enrollmentID, lessonKeys, studentID := seedEnrollmentWithTwoLessons(t, env)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := svc.MarkComplete(context.Background(), studentID, enrollmentID, lessonKeys[0]); err != nil {
				t.Errorf("MarkComplete: %v", err)
			}
		}()
	}
	wg.Wait()
	if n := eventCount(t, env, domain.EventLessonCompleted, enrollmentID); n != 1 {
		t.Fatalf("lesson_completed events after 8 concurrent completions of one lesson: %d, want 1", n)
	}
}

func TestMarkComplete_RejectedRequestWritesNoLessonEvent(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newSvc(env)
	enrollmentID, _, studentID := seedEnrollmentWithTwoLessons(t, env)

	if err := svc.MarkComplete(context.Background(), studentID, enrollmentID, uuid.New()); err == nil {
		t.Fatal("an unknown lesson key must be rejected")
	}
	if err := svc.MarkComplete(context.Background(), uuid.New(), enrollmentID, uuid.New()); err == nil {
		t.Fatal("another student must be rejected")
	}
	if n := eventCount(t, env, domain.EventLessonCompleted, enrollmentID); n != 0 {
		t.Fatalf("lesson_completed events after rejected requests: %d, want 0", n)
	}
}

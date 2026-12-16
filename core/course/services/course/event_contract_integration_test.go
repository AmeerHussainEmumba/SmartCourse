//go:build integration

// What this file checks, against real Postgres: every course event the course
// service produces (course_published, course_archived, publish_failed), by the
// real service methods, conforms to the Protobuf contract in libs/events.
// course_published and course_archived are built from maps, so unlike
// PublishFailedPayload there is no struct for the unit test to inspect; the event
// the step returns is the only place a renamed key shows up. See core/course/progress/payload_contract_test.go.
package course_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/eventstest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func TestEventContract_CourseEventsConformToLibsEvents(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)

	// course_published.
	pubID, draft := coursetest.NewCourse(t, svc, instr, "contract-pub", "Contract Pub")
	authorDraft(t, svc, pubID, instr, 1, 1)
	if err := flowtest.Promote(svc, ctx, pubID, draft, nil, "Contract Pub"); err != nil {
		t.Fatal(err)
	}
	// course_archived.
	arcID, _ := coursetest.NewCourse(t, svc, instr, "contract-arc", "Contract Arc")
	if err := svc.ArchiveCourse(ctx, arcID, instr); err != nil {
		t.Fatal(err)
	}
	// publish_failed.
	_, failDraft := coursetest.NewCourse(t, svc, instr, "contract-fail", "Contract Fail")
	if err := flowtest.MarkFailed(svc, ctx, failDraft, "asset not found", "VerifyAssets"); err != nil {
		t.Fatal(err)
	}

	events := runnerOf(env).Events() // course_archived
	for _, typ := range []string{"course.course_published", "course.publish_failed"} {
		events = append(events, flowtest.Produced(svc, typ, uuid.Nil)...)
	}
	seen := map[string]int{}
	for _, ev := range events {
		eventstest.RequireConforms(t, ev.EventType, ev.Payload)
		seen[ev.EventType]++
	}
	for _, typ := range []string{"course.course_published", "course.course_archived", "course.publish_failed"} {
		if seen[typ] == 0 {
			t.Errorf("no %s event was produced, so its contract was not checked (saw %v)", typ, seen)
		}
	}
}

//go:build integration

// What this file checks, against real Postgres: the enrollment events the
// service writes (student_enrolled, student_withdrawn) conform to the Protobuf
// contract in libs/events. They are built from maps, so the event a flow returns
// is the only place a renamed key shows up. See
// core/course/progress/payload_contract_test.go.
package enrollment_test

import (
	"context"
	"testing"

	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/enrollmenttest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/eventstest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func TestEventContract_EnrollmentEventsConformToLibsEvents(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(runner)
	ctx := context.Background()
	courseID := enrollmenttest.SeedCourse(t, env, nil)
	studentID := enrollmenttest.SeedStudent(t, env)

	e, err := flowtest.Enroll(ctx, svc, studentID, courseID)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Withdraw(ctx, studentID, e.ID); err != nil {
		t.Fatal(err)
	}

	seen := map[string]int{}
	for _, ev := range runner.Events() {
		eventstest.RequireConforms(t, ev.EventType, ev.Payload)
		seen[ev.EventType]++
	}
	for _, typ := range []string{"enrollment.student_enrolled", "enrollment.student_withdrawn"} {
		if seen[typ] == 0 {
			t.Errorf("no %s event was produced, so its contract was not checked (saw %v)", typ, seen)
		}
	}
}

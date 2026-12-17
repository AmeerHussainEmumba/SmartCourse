package certificatetest

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	certificateconsumer "github.com/AmeerHussainEmumba/SmartCourse/core/course/consumers/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

type Fixture struct {
	StudentID    uuid.UUID
	CourseID     uuid.UUID
	VersionID    uuid.UUID
	EnrollmentID uuid.UUID
}

// seedCompletedEnrollment builds a published course titled "Go Concurrency"
// and a completed enrollment for a student whose mirrored name is "Ada
// Lovelace", via raw SQL so this file depends on no other module (RFC §4.4
// applies to test code too).
func SeedCompletedEnrollment(t *testing.T, env *testenv.Env) Fixture {
	t.Helper()
	return SeedEnrollment(t, env, "completed", "Ada Lovelace")
}

// seedEnrollment seeds with the given enrollment status; studentName "" means
// no instructor_mirror row (the name has not been mirrored yet).
func SeedEnrollment(t *testing.T, env *testenv.Env, status, studentName string) Fixture {
	t.Helper()
	f := Fixture{
		StudentID:    uuid.Must(uuid.NewV7()),
		CourseID:     uuid.Must(uuid.NewV7()),
		VersionID:    uuid.Must(uuid.NewV7()),
		EnrollmentID: uuid.Must(uuid.NewV7()),
	}
	instructorID := uuid.Must(uuid.NewV7())
	if studentName != "" {
		MustExec(t, env.DB, `INSERT INTO instructor_mirror (user_id, full_name) VALUES (?, ?)`, f.StudentID, studentName)
	}
	MustExec(t, env.DB, `INSERT INTO courses (id, instructor_id, slug) VALUES (?, ?, ?)`, f.CourseID, instructorID, f.CourseID.String())
	MustExec(t, env.DB, `INSERT INTO course_versions (id, course_id, version_number, state, title, tags) VALUES (?, ?, 1, 'ready', 'Go Concurrency', '{}')`,
		f.VersionID, f.CourseID)
	MustExec(t, env.DB, `UPDATE courses SET published_version_id = ? WHERE id = ?`, f.VersionID, f.CourseID)
	switch status {
	case "completed":
		MustExec(t, env.DB, `INSERT INTO enrollments (id, student_id, course_id, status, completed_at) VALUES (?, ?, ?, 'completed', now())`,
			f.EnrollmentID, f.StudentID, f.CourseID)
	case "withdrawn":
		MustExec(t, env.DB, `INSERT INTO enrollments (id, student_id, course_id, status, withdrawn_at) VALUES (?, ?, ?, 'withdrawn', now())`,
			f.EnrollmentID, f.StudentID, f.CourseID)
	default:
		MustExec(t, env.DB, `INSERT INTO enrollments (id, student_id, course_id, status) VALUES (?, ?, ?, ?)`,
			f.EnrollmentID, f.StudentID, f.CourseID, status)
	}
	return f
}

func MustExec(t *testing.T, db *gorm.DB, sql string, args ...any) {
	t.Helper()
	if err := db.Exec(sql, args...).Error; err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func CompletedEvent(t *testing.T, enrollmentID, studentID uuid.UUID) eventing.DecodedEvent {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"enrollment_id": enrollmentID, "student_id": studentID, "completed_at": time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return eventing.DecodedEvent{
		EventID: uuid.New(), AggregateType: "enrollment", AggregateID: enrollmentID,
		EventType: "progress.course_completed", SchemaVersion: 1, Payload: payload,
	}
}

// runners holds one in-process flow runner per database connection, so the events
// a test's deliveries produce can be read back with issuedEvents.
var runners sync.Map

func RunnerFor(db *gorm.DB) *eventflowtest.Inline {
	r, _ := runners.LoadOrStore(db, flowtest.Runner(db))
	return r.(*eventflowtest.Inline)
}

// deliver runs the registered handler for evt the way the consumer does, with the
// certificate workflow run in process: the handler starts the workflow with an id
// taken from the event id, and the workflow's database step issues the
// certificate. The database guarantee (UNIQUE enrollment_id) is exercised on its
// own: no processed_events marker is involved.
func Deliver(t *testing.T, db *gorm.DB, evt eventing.DecodedEvent) error {
	t.Helper()
	hs := certificateconsumer.Handlers(RunnerFor(db))
	if len(hs) != 1 || !hs[0].EventTypes["progress.course_completed"] {
		t.Fatalf("Handlers() should register exactly one handler for progress.course_completed, got %+v", hs)
	}
	return hs[0].Handle(context.Background(), nil, evt)
}

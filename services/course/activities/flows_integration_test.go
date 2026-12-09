//go:build integration

// What this file checks, against real Postgres and Redis: the database steps of
// the request flows (enroll, withdraw, complete lesson, archive, issue
// certificate), called directly the way Temporal retries them. Each is run twice
// with the same Flow, as after a lost acknowledgement: the data changes once and
// the activity returns the SAME event (id and ordering number) both times, so the
// workflow publishes one event that consumers can deduplicate.
package activities_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/activities"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/course"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/publishflow"
)

// twiceSame runs step twice and requires both runs to return the same single
// event of wantType.
func twiceSame(t *testing.T, name, wantType string, step func() (eventflow.Outcome, error)) eventflow.EventInput {
	t.Helper()
	var evs []eventflow.EventInput
	for attempt := 1; attempt <= 2; attempt++ {
		out, err := step()
		if err != nil {
			t.Fatalf("%s, attempt %d: %v", name, attempt, err)
		}
		if out.Event == nil || out.Event.EventType != wantType {
			t.Fatalf("%s, attempt %d returned %+v, want a %s event", name, attempt, out.Event, wantType)
		}
		evs = append(evs, *out.Event)
	}
	if evs[0].EventID != evs[1].EventID || evs[0].Seq != evs[1].Seq {
		t.Errorf("%s: the repeat returned event %s seq %d, want the first run's %s seq %d", name, evs[1].EventID, evs[1].Seq, evs[0].EventID, evs[0].Seq)
	}
	return evs[0]
}

func TestFlowActivities_LostAck_EveryStepChangesTheDataOnceAndReturnsTheSameEvent(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := course.NewService(course.NewRepository(env.DB), env.RDB, nil, "")
	fixed := func(id string) func(context.Context) eventflow.Flow {
		return func(context.Context) eventflow.Flow { return eventflow.Flow{Key: id, WorkflowID: id} }
	}
	acts := activities.NewActivities(svc).
		WithEnrollment(enrollment.NewService(enrollment.NewRepository(env.DB))).
		WithProgress(progress.NewService(progress.NewRepository(env.DB))).
		WithCertificates(certificate.NewService(certificate.NewRepository(env.DB)))
	ctx := context.Background()

	// A published course with one lesson, through the publish activities.
	courseID, versionID, instructor := draftWithOneLesson(t, env, svc, "flow-acts")
	if err := runPublish(t, acts, publishflow.PublishWorkflowInput{CourseID: courseID, VersionID: versionID, Title: "Go Concurrency"}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	var lessonKey uuid.UUID
	if err := env.DB.Raw(`SELECT l.lesson_key FROM lessons l JOIN modules m ON m.id = l.module_id WHERE m.course_version_id = ?`, versionID).Row().Scan(&lessonKey); err != nil {
		t.Fatal(err)
	}

	student, leaver := uuid.New(), uuid.New()
	if err := env.DB.Exec(`INSERT INTO instructor_mirror (user_id, full_name) VALUES (?, 'Ada Lovelace')`, student).Error; err != nil {
		t.Fatal(err)
	}

	// Enroll: one enrollment, one student_enrolled.
	acts.WithFlow(fixed("enroll-wf"))
	twiceSame(t, "Enroll", "enrollment.student_enrolled", func() (eventflow.Outcome, error) {
		return acts.Enroll(ctx, courseflow.EnrollInput{StudentID: student, CourseID: courseID})
	})
	if n := count(t, env.DB, `SELECT count(*) FROM enrollments WHERE student_id = ? AND course_id = ?`, student, courseID); n != 1 {
		t.Errorf("%d enrollments after a repeated Enroll, want 1", n)
	}
	var enrollmentID uuid.UUID
	if err := env.DB.Raw(`SELECT id FROM enrollments WHERE student_id = ?`, student).Row().Scan(&enrollmentID); err != nil {
		t.Fatal(err)
	}

	// Complete the only lesson: lesson_completed first, then course_completed, both
	// stable across the repeat.
	acts.WithFlow(fixed("complete-wf"))
	var completed []eventflow.Outcome
	for attempt := 1; attempt <= 2; attempt++ {
		out, err := acts.CompleteLesson(ctx, courseflow.CompleteLessonInput{StudentID: student, EnrollmentID: enrollmentID, LessonKey: lessonKey})
		if err != nil {
			t.Fatalf("CompleteLesson attempt %d: %v", attempt, err)
		}
		completed = append(completed, out)
	}
	for i, out := range completed {
		if out.Event == nil || out.Event.EventType != "progress.lesson_completed" || len(out.Events) != 1 || out.Events[0].EventType != "progress.course_completed" {
			t.Fatalf("CompleteLesson attempt %d returned %+v, want lesson_completed then course_completed", i+1, out)
		}
	}
	if completed[0].Event.EventID != completed[1].Event.EventID || completed[0].Events[0].EventID != completed[1].Events[0].EventID {
		t.Error("the repeated CompleteLesson returned different events")
	}

	// Issue the certificate: one certificate, one certificate_issued.
	acts.WithFlow(fixed("certificate-wf"))
	twiceSame(t, "IssueCertificate", certificate.EventCertificateIssued, func() (eventflow.Outcome, error) {
		return acts.IssueCertificate(ctx, courseflow.IssueCertificateInput{EnrollmentID: enrollmentID, StudentID: student})
	})
	if n := count(t, env.DB, `SELECT count(*) FROM certificates WHERE enrollment_id = ?`, enrollmentID); n != 1 {
		t.Errorf("%d certificates after a repeated IssueCertificate, want 1", n)
	}

	// Withdraw a second student: the seat is freed once.
	acts.WithFlow(fixed("enroll-leaver-wf"))
	if _, err := acts.Enroll(ctx, courseflow.EnrollInput{StudentID: leaver, CourseID: courseID}); err != nil {
		t.Fatal(err)
	}
	var leaverEnrollment uuid.UUID
	if err := env.DB.Raw(`SELECT id FROM enrollments WHERE student_id = ?`, leaver).Row().Scan(&leaverEnrollment); err != nil {
		t.Fatal(err)
	}
	acts.WithFlow(fixed("withdraw-wf"))
	twiceSame(t, "Withdraw", "enrollment.student_withdrawn", func() (eventflow.Outcome, error) {
		return acts.Withdraw(ctx, courseflow.WithdrawInput{StudentID: leaver, EnrollmentID: leaverEnrollment})
	})
	if n := count(t, env.DB, `SELECT enrollment_count FROM courses WHERE id = ?`, courseID); n != 1 {
		t.Errorf("enrollment_count = %d after one enrollment completed and one withdrawn, want 1", n)
	}

	// Archive: archived_at set once, one course_archived.
	acts.WithFlow(fixed("archive-wf"))
	twiceSame(t, "ArchiveCourse", "course.course_archived", func() (eventflow.Outcome, error) {
		return acts.ArchiveCourse(ctx, courseflow.ArchiveInput{CourseID: courseID, InstructorID: instructor})
	})
	if n := count(t, env.DB, `SELECT count(*) FROM courses WHERE id = ? AND archived_at IS NOT NULL`, courseID); n != 1 {
		t.Error("the course is not archived")
	}
}

// A rejection is reported once, as a non-retryable failure that carries the
// original status and code (eventflow.Fail), and changes nothing.
func TestFlowActivities_ARejectionIsANonRetryableFailureWithTheOriginalCode(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := course.NewService(course.NewRepository(env.DB), env.RDB, nil, "")
	acts := activities.NewActivities(svc).
		WithEnrollment(enrollment.NewService(enrollment.NewRepository(env.DB))).
		WithFlow(func(context.Context) eventflow.Flow { return eventflow.NewFlow() })

	_, err := acts.Enroll(context.Background(), courseflow.EnrollInput{StudentID: uuid.New(), CourseID: uuid.New()})
	if err == nil {
		t.Fatal("enrolling in a course that does not exist succeeded")
	}
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.NonRetryable() != true || appErr.Type() != eventflow.AppErrorType {
		t.Fatalf("the rejection is %v, want a non-retryable %s failure", err, eventflow.AppErrorType)
	}
	if ae, ok := apperrors.As(eventflow.Decode(err)); !ok || ae.Code != "course_not_found" || ae.HTTPStatus != 404 {
		t.Fatalf("the rejection decodes to %v, want 404 course_not_found", ae)
	}
}

//go:build integration

// What this file checks, against real Postgres and Redis and over HTTP through the
// real token middleware and the real client: the course service's internal steps of
// the request flows (enroll, withdraw, complete lesson, archive, issue certificate).
// Each is called twice under the same flow identity, as Temporal retries an activity
// after a lost acknowledgement: the data changes once and the step returns the SAME
// event (id and ordering number) both times, so the workflow publishes one event that
// consumers can deduplicate. A refusal comes back as its own 4xx status and code,
// which the client turns into a non-retryable rejection. (These cases were the
// integration tests of the activities that ran inside course-worker.)
package internalapi_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	courseia "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/internalapi"
	certificaterepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/certificate"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	progressrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/progress"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// routerFor serves the internal routes behind the real token check.
func routerFor(v *internalapi.Verifier, s courseia.Services) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	courseia.Register(r.Group("/", server.RequireToken(v)), s)
	return r
}

// flowCaller calls the flow steps the way the orchestrator's activities do.
type flowCaller struct {
	c  *internalapi.Client
	wf string
}

func newFlowCaller(t *testing.T, env *testenv.Env, svc *coursesvc.Service) *flowCaller {
	t.Helper()
	v, err := internalapi.NewVerifier("course", internalapi.KeyRing{CurrentID: "k1", Current: signingKey}, "orchestrator")
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewServer(routerFor(v, courseia.Services{
		Course:       svc,
		Enrollment:   enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)),
		Progress:     progresssvc.NewService(progressrepo.NewRepository(env.DB)),
		Certificates: certificatesvc.NewService(certificaterepo.NewRepository(env.DB)),
	}))
	t.Cleanup(r.Close)
	signer, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"course": {CurrentID: "k1", Current: signingKey}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	c, err := internalapi.NewClient(internalapi.ClientConfig{BaseURL: r.URL, Audience: "course", Signer: signer})
	if err != nil {
		t.Fatal(err)
	}
	return &flowCaller{c: c}
}

func (f *flowCaller) as(workflowID string) *flowCaller { f.wf = workflowID; return f }

func (f *flowCaller) call(path string, in any) (eventflow.Outcome, error) {
	ctx := internalapi.WithIdentity(context.Background(), internalapi.Identity{WorkflowID: f.wf, RunID: "run", ActivityID: "1", Step: "Step"})
	var out eventflow.Outcome
	err := f.c.Call(ctx, path, in, &out)
	return out, err
}

// twiceSame runs step twice and requires both runs to return the same single event
// of wantType.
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

func publishViaService(t *testing.T, svc *coursesvc.Service, in publishflow.PublishWorkflowInput) {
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
	_, err = svc.PromoteAndPublish(ctx, step.NewFlow(), in.CourseID, in.VersionID, in.OldVersionID, in.Title)
	must("PromoteAndPublish", err)
}

func TestFlowSteps_LostAck_EveryStepChangesTheDataOnceAndReturnsTheSameEvent(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	steps := newFlowCaller(t, env, svc)

	// A published course with one lesson.
	courseID, versionID, instructor := draftWithOneLesson(t, env, svc, "flow-steps")
	publishViaService(t, svc, publishflow.PublishWorkflowInput{CourseID: courseID, VersionID: versionID, Title: "Go Concurrency"})
	var lessonKey uuid.UUID
	if err := env.DB.Raw(`SELECT l.lesson_key FROM lessons l JOIN modules m ON m.id = l.module_id WHERE m.course_version_id = ?`, versionID).Row().Scan(&lessonKey); err != nil {
		t.Fatal(err)
	}
	student, leaver := uuid.New(), uuid.New()
	// The certificate carries the student's name, read from the mirror of identity events.
	if err := env.DB.Exec(`INSERT INTO instructor_mirror (user_id, full_name) VALUES (?, 'Ada Lovelace')`, student).Error; err != nil {
		t.Fatal(err)
	}

	// Enroll: one enrollment, one student_enrolled.
	enrollmentID := uuid.Must(uuid.NewV7())
	steps.as("enroll-wf")
	twiceSame(t, "Enroll", "enrollment.student_enrolled", func() (eventflow.Outcome, error) {
		return steps.call(courseflow.PathEnroll, courseflow.EnrollInput{EnrollmentID: enrollmentID, StudentID: student, CourseID: courseID})
	})
	if n := count(t, env.DB, `SELECT count(*) FROM enrollments WHERE student_id = ? AND course_id = ?`, student, courseID); n != 1 {
		t.Errorf("%d enrollments after a repeated Enroll, want 1", n)
	}
	if n := count(t, env.DB, `SELECT count(*) FROM enrollments WHERE id = ?`, enrollmentID); n != 1 {
		t.Error("the enrollment does not carry the id the caller chose")
	}

	// Complete the only lesson: lesson_completed first, then course_completed, both
	// stable across the repeat.
	steps.as("complete-wf")
	var completed []eventflow.Outcome
	for attempt := 1; attempt <= 2; attempt++ {
		out, err := steps.call(courseflow.PathCompleteLesson, courseflow.CompleteLessonInput{StudentID: student, EnrollmentID: enrollmentID, LessonKey: lessonKey})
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
	steps.as("certificate-wf")
	twiceSame(t, "IssueCertificate", domain.EventCertificateIssued, func() (eventflow.Outcome, error) {
		return steps.call(courseflow.PathIssueCertificate, courseflow.IssueCertificateInput{EnrollmentID: enrollmentID, StudentID: student})
	})
	if n := count(t, env.DB, `SELECT count(*) FROM certificates WHERE enrollment_id = ?`, enrollmentID); n != 1 {
		t.Errorf("%d certificates after a repeated IssueCertificate, want 1", n)
	}

	// Withdraw a second student: the seat is freed once.
	leaverEnrollment := uuid.Must(uuid.NewV7())
	steps.as("enroll-leaver-wf")
	if _, err := steps.call(courseflow.PathEnroll, courseflow.EnrollInput{EnrollmentID: leaverEnrollment, StudentID: leaver, CourseID: courseID}); err != nil {
		t.Fatal(err)
	}
	steps.as("withdraw-wf")
	twiceSame(t, "Withdraw", "enrollment.student_withdrawn", func() (eventflow.Outcome, error) {
		return steps.call(courseflow.PathWithdraw, courseflow.WithdrawInput{StudentID: leaver, EnrollmentID: leaverEnrollment})
	})
	if n := count(t, env.DB, `SELECT enrollment_count FROM courses WHERE id = ?`, courseID); n != 1 {
		t.Errorf("enrollment_count = %d after one enrollment completed and one withdrawn, want 1", n)
	}

	// Archive: archived_at set once, one course_archived.
	steps.as("archive-wf")
	twiceSame(t, "ArchiveCourse", "course.course_archived", func() (eventflow.Outcome, error) {
		return steps.call(courseflow.PathArchiveCourse, courseflow.ArchiveInput{CourseID: courseID, InstructorID: instructor})
	})
	if n := count(t, env.DB, `SELECT count(*) FROM courses WHERE id = ? AND archived_at IS NOT NULL`, courseID); n != 1 {
		t.Error("the course is not archived")
	}
}

// A refusal is reported as a non-retryable failure that carries the original status
// and code (eventflow.Fail, mapped by the client from the 4xx answer), and changes
// nothing.
func TestFlowSteps_ARejectionIsANonRetryableFailureWithTheOriginalCode(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	steps := newFlowCaller(t, env, svc).as("reject-wf")

	_, err := steps.call(courseflow.PathEnroll, courseflow.EnrollInput{EnrollmentID: uuid.New(), StudentID: uuid.New(), CourseID: uuid.New()})
	if err == nil {
		t.Fatal("enrolling in a course that does not exist succeeded")
	}
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || !appErr.NonRetryable() || appErr.Type() != eventflow.AppErrorType {
		t.Fatalf("the rejection is %v, want a non-retryable %s failure", err, eventflow.AppErrorType)
	}
	if ae, ok := apperrors.As(eventflow.Decode(err)); !ok || ae.Code != "course_not_found" || ae.HTTPStatus != 404 {
		t.Fatalf("the rejection decodes to %v, want 404 course_not_found", ae)
	}
	if n := count(t, env.DB, `SELECT count(*) FROM enrollments`); n != 0 {
		t.Errorf("%d enrollments after a refused Enroll, want 0", n)
	}
}

// Without the service token every flow route is closed, like the publish ones.
func TestFlowSteps_RequireTheServiceToken(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	v, err := internalapi.NewVerifier("course", internalapi.KeyRing{CurrentID: "k1", Current: signingKey}, "orchestrator")
	if err != nil {
		t.Fatal(err)
	}
	h := routerFor(v, courseia.Services{Course: svc, Enrollment: enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)),
		Progress: progresssvc.NewService(progressrepo.NewRepository(env.DB)), Certificates: certificatesvc.NewService(certificaterepo.NewRepository(env.DB))})
	for _, path := range []string{courseflow.PathEnroll, courseflow.PathWithdraw, courseflow.PathCompleteLesson, courseflow.PathArchiveCourse, courseflow.PathIssueCertificate} {
		if got := post(h, path, ""); got != 401 {
			t.Errorf("POST %s without a token = %d, want 401", path, got)
		}
	}
}

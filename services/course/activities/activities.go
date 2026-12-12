package activities

import (
	"context"
	"log/slog"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/course"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/progress"
)

// Activities wraps services/course/course's Service with Temporal-callable
// methods, one per node in RFC §7.4's activity graph (see
// course.Service's "--- publish ---" comment for the full picture). Each
// method here does nothing but forward — the actual business logic lives
// on Service so it's exercised identically whether Temporal calls it (M2)
// or a future test calls it directly, and so services/course/course stays free of
// a Temporal SDK import (RFC §4.4's module-boundary discipline: course must
// not know this package exists, since the dependency can only run one way
// — see publishflow.WorkflowName's doc comment).
type Activities struct {
	svc          *course.Service
	enrollment   *enrollment.Service
	progress     *progress.Service
	certificates *certificate.Service
	flow         func(context.Context) eventflow.Flow
}

func NewActivities(svc *course.Service) *Activities {
	return &Activities{svc: svc, flow: eventflow.FlowOf}
}

// WithFlow replaces how an activity learns its Flow (the identity eventflow.Run
// deduplicates on); the default reads it from the Temporal activity context. A test
// that calls activity methods directly, outside a Temporal worker, supplies one:
// a fixed Flow to replay an activity as Temporal would after a lost acknowledgement,
// or eventflow.NewFlow for independent runs. Returns a for chaining.
func (a *Activities) WithFlow(f func(context.Context) eventflow.Flow) *Activities {
	a.flow = f
	return a
}

// WithEnrollment, WithProgress and WithCertificates add the services the flows
// of courseflow use. Each returns a for chaining.
func (a *Activities) WithEnrollment(s *enrollment.Service) *Activities {
	a.enrollment = s
	return a
}

func (a *Activities) WithProgress(s *progress.Service) *Activities {
	a.progress = s
	return a
}

func (a *Activities) WithCertificates(s *certificate.Service) *Activities {
	a.certificates = s
	return a
}

// Enroll is the database step of courseflow.EnrollWorkflow. A rejection ("course
// full", "already enrolled") ends the workflow without retry (eventflow.Fail).
func (a *Activities) Enroll(ctx context.Context, in courseflow.EnrollInput) (eventflow.Outcome, error) {
	e, ev, err := a.enrollment.DoEnroll(ctx, a.flow(ctx), in.EnrollmentID, in.StudentID, in.CourseID)
	if err != nil {
		return eventflow.Outcome{}, eventflow.Fail(err)
	}
	return eventflow.NewOutcome(e, ev)
}

// Withdraw is the database step of courseflow.WithdrawWorkflow.
func (a *Activities) Withdraw(ctx context.Context, in courseflow.WithdrawInput) (eventflow.Outcome, error) {
	ev, err := a.enrollment.DoWithdraw(ctx, a.flow(ctx), in.StudentID, in.EnrollmentID)
	if err != nil {
		return eventflow.Outcome{}, eventflow.Fail(err)
	}
	return eventflow.NewOutcome(nil, ev)
}

// CompleteLesson is the database step of courseflow.CompleteLessonWorkflow: its
// events are lesson_completed and, for the last lesson, course_completed.
func (a *Activities) CompleteLesson(ctx context.Context, in courseflow.CompleteLessonInput) (eventflow.Outcome, error) {
	evs, err := a.progress.DoMarkComplete(ctx, a.flow(ctx), in.StudentID, in.EnrollmentID, in.LessonKey)
	if err != nil {
		return eventflow.Outcome{}, eventflow.Fail(err)
	}
	out := eventflow.Outcome{}
	if len(evs) > 0 {
		out.Event = &evs[0]
		out.Events = evs[1:]
	}
	return out, nil
}

// ArchiveCourse is the database step of courseflow.ArchiveCourseWorkflow.
func (a *Activities) ArchiveCourse(ctx context.Context, in courseflow.ArchiveInput) (eventflow.Outcome, error) {
	ev, err := a.svc.DoArchiveCourse(ctx, a.flow(ctx), in.CourseID, in.InstructorID)
	if err != nil {
		return eventflow.Outcome{}, eventflow.Fail(err)
	}
	return eventflow.NewOutcome(nil, ev)
}

// IssueCertificate is the database step of courseflow.IssueCertificateWorkflow.
// An event that can never produce a certificate is a skip (no event, no error); an
// error such as a student name not mirrored yet is retried.
func (a *Activities) IssueCertificate(ctx context.Context, in courseflow.IssueCertificateInput) (eventflow.Outcome, error) {
	outcome, ev, err := a.certificates.DoIssue(ctx, a.flow(ctx), in.EnrollmentID, in.StudentID)
	if err != nil {
		return eventflow.Outcome{}, eventflow.Fail(err)
	}
	slog.DebugContext(ctx, "certificate step done", slog.String("outcome", string(outcome)))
	return eventflow.NewOutcome(nil, ev)
}

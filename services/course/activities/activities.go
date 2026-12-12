package activities

import (
	"context"
	"log/slog"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/course"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/publishflow"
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

// failure is how every publish activity reports an error (S-08). The full
// error goes to the server log; what Temporal carries to failPublish, and
// from there to course_versions.publish_error, the course.publish_failed
// reason and the instructor's email, is a course.PublishFailureText: a fixed
// category, never raw error text (a storage SDK message with a host, a driver
// error, a lesson title). The error stays retryable, as before.
func failure(ctx context.Context, activity string, err error) error {
	if err == nil {
		return nil
	}
	slog.ErrorContext(ctx, "publish activity failed", slog.String("activity", activity), slog.Any("error", err))
	return temporal.NewApplicationError(course.PublishFailureText(err), course.PublishFailureType)
}

func (a *Activities) ValidateMetadata(ctx context.Context, versionID uuid.UUID) error {
	return failure(ctx, "ValidateMetadata", a.svc.ValidateMetadata(ctx, versionID))
}

func (a *Activities) VerifyAssets(ctx context.Context, versionID uuid.UUID) error {
	return failure(ctx, "VerifyAssets", a.svc.VerifyAssets(ctx, versionID))
}

func (a *Activities) ComputeMetadata(ctx context.Context, versionID uuid.UUID) error {
	return failure(ctx, "ComputeMetadata", a.svc.ComputeMetadata(ctx, versionID))
}

func (a *Activities) BuildOutline(ctx context.Context, courseID, versionID uuid.UUID) (*publishflow.PublishOutline, error) {
	outline, err := a.svc.BuildOutline(ctx, courseID, versionID)
	return outline, failure(ctx, "BuildOutline", err)
}

// IndexSearch and WarmCache take publishflow.PublishOutline by value, not
// pointer: Temporal's data converter marshals activity arguments to JSON
// for workflow history, and workflow.ExecuteActivity's own call already
// passed BuildOutline's *publishflow.PublishOutline result across that same
// boundary once — a pointer here would just be a second indirection for
// data that's already copied.
func (a *Activities) IndexSearch(ctx context.Context, outline publishflow.PublishOutline) error {
	return failure(ctx, "IndexSearch", a.svc.IndexSearch(ctx, &outline))
}

func (a *Activities) WarmCache(ctx context.Context, outline publishflow.PublishOutline) error {
	return failure(ctx, "WarmCache", a.svc.WarmCache(ctx, &outline))
}

// PromoteAndPublish and MarkPublishFailed return the event to publish (nil when
// the call made no change): the database step and the event's description are
// one transaction (eventflow.Run), and the workflow publishes it next.
func (a *Activities) PromoteAndPublish(ctx context.Context, courseID, versionID uuid.UUID, oldVersionID *uuid.UUID, title string) (*eventflow.EventInput, error) {
	ev, err := a.svc.PromoteAndPublish(ctx, a.flow(ctx), courseID, versionID, oldVersionID, title)
	return ev, failure(ctx, "PromoteAndPublish", err)
}

// MarkPublishFailed takes the failed activity's name as its last argument for
// course.publish_failed. Workflows already running when this was added were
// scheduled with two arguments; see the README's deployment note.
func (a *Activities) MarkPublishFailed(ctx context.Context, versionID uuid.UUID, reason, failedActivity string) (*eventflow.EventInput, error) {
	return a.svc.MarkPublishFailed(ctx, a.flow(ctx), versionID, reason, failedActivity)
}

// CleanupFailedPublish removes the derived-store leftovers of a failed publish
// (see course.Service.CleanupFailedPublish).
func (a *Activities) CleanupFailedPublish(ctx context.Context, versionID uuid.UUID) error {
	return a.svc.CleanupFailedPublish(ctx, versionID)
}

// ReleaseStalePublish is the database step of the release workflow the
// stale-publish reconciler starts.
func (a *Activities) ReleaseStalePublish(ctx context.Context, in publishflow.ReleaseStaleInput) (*eventflow.EventInput, error) {
	return a.svc.ReleaseStalePublish(ctx, a.flow(ctx), course.StalePublish{VersionID: in.VersionID, WorkflowID: in.WorkflowID, StartedAt: in.StartedAt}, in.Reason)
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

// Package internalapi is the course service's internal API: the steps the
// orchestrator calls to run the publish flow and the request-driven flows (enroll,
// withdraw, complete lesson, archive, issue certificate) (ADR-0039). This one file
// holds every internal route and handler of the service and nothing else; the
// request and response types are in libs/contracts/publishflow and
// libs/contracts/courseflow, so the orchestrator never imports the service.
//
// A step is a business step, not table access: one POST runs one existing
// course.Service method, in one transaction of the course schema, under the flow
// identity of the calling activity (so step.Run's stored result and lock stay
// here, and a retried call returns the first answer). The routes are mounted on an
// internal listener that is never published to the host, behind the service token.
package internalapi

import (
	"context"
	"log/slog"

	"github.com/gin-gonic/gin"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
)

// Services are the course service's domain services the internal routes run.
type Services struct {
	Course       *coursesvc.Service
	Enrollment   *enrollmentsvc.Service
	Progress     *progresssvc.Service
	Certificates *certificatesvc.Service
}

// Register mounts every internal route of the course service on r, whatever
// services are set: a route whose service is nil panics if a request reaches it,
// which is what the token tests rely on (a refused request must not run a step).
// The caller passes a router that already has the token check (server.RequireToken).
func Register(r gin.IRoutes, s Services) {
	registerPublish(r, s.Course)
	registerCourse(r, s.Course)
	registerEnrollment(r, s.Enrollment)
	registerProgress(r, s.Progress)
	registerCertificates(r, s.Certificates)
}

// registerEnrollment mounts the enroll and withdraw steps. Each runs the existing
// database step of the flow (the transaction, the course row lock, the stored
// result of a retry) and returns the Outcome the workflow publishes from. A
// refusal is the AppError's own status and code (409 course_full, 404 ...).
func registerEnrollment(r gin.IRoutes, svc *enrollmentsvc.Service) {
	r.POST(courseflow.PathEnroll, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.EnrollInput) (eventflow.Outcome, error) {
		e, ev, err := svc.DoEnroll(ctx, f, in.EnrollmentID, in.StudentID, in.CourseID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(e, ev)
	}))
	r.POST(courseflow.PathWithdraw, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.WithdrawInput) (eventflow.Outcome, error) {
		ev, err := svc.DoWithdraw(ctx, f, in.StudentID, in.EnrollmentID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(nil, ev)
	}))
}

// registerProgress mounts the complete-lesson step. Completing the last lesson of a
// course produces a second event (course_completed) in the same transaction; both
// travel back in the Outcome.
func registerProgress(r gin.IRoutes, svc *progresssvc.Service) {
	r.POST(courseflow.PathCompleteLesson, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.CompleteLessonInput) (eventflow.Outcome, error) {
		evs, err := svc.DoMarkComplete(ctx, f, in.StudentID, in.EnrollmentID, in.LessonKey)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		out := eventflow.Outcome{}
		if len(evs) > 0 {
			out.Event = &evs[0]
			out.Events = evs[1:]
		}
		return out, nil
	}))
}

// registerCourse mounts the archive step (the ownership check, archived_at and the
// description of course.course_archived in one transaction).
func registerCourse(r gin.IRoutes, svc *coursesvc.Service) {
	r.POST(courseflow.PathArchiveCourse, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.ArchiveInput) (eventflow.Outcome, error) {
		ev, err := svc.DoArchiveCourse(ctx, f, in.CourseID, in.InstructorID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(nil, ev)
	}))
}

// registerCertificates mounts the issue-certificate step. Issuing is idempotent per
// enrollment: a repeat changes nothing and describes no event.
func registerCertificates(r gin.IRoutes, svc *certificatesvc.Service) {
	r.POST(courseflow.PathIssueCertificate, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.IssueCertificateInput) (eventflow.Outcome, error) {
		outcome, ev, err := svc.DoIssue(ctx, f, in.EnrollmentID, in.StudentID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		slog.DebugContext(ctx, "certificate step done", slog.String("outcome", string(outcome)))
		return eventflow.NewOutcome(nil, ev)
	}))
}

func registerPublish(r gin.IRoutes, svc *coursesvc.Service) {
	r.POST(publishflow.PathValidateMetadata, server.Handle(func(ctx context.Context, _ step.Flow, in publishflow.VersionRequest) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "ValidateMetadata", svc.ValidateMetadata(ctx, in.VersionID))
	}))
	r.POST(publishflow.PathVerifyAssets, server.Handle(func(ctx context.Context, _ step.Flow, in publishflow.VersionRequest) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "VerifyAssets", svc.VerifyAssets(ctx, in.VersionID))
	}))
	r.POST(publishflow.PathComputeMetadata, server.Handle(func(ctx context.Context, _ step.Flow, in publishflow.VersionRequest) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "ComputeMetadata", svc.ComputeMetadata(ctx, in.VersionID))
	}))
	r.POST(publishflow.PathBuildOutline, server.Handle(func(ctx context.Context, _ step.Flow, in publishflow.BuildOutlineRequest) (*publishflow.PublishOutline, error) {
		outline, err := svc.BuildOutline(ctx, in.CourseID, in.VersionID)
		return outline, publishStep(ctx, "BuildOutline", err)
	}))
	r.POST(publishflow.PathIndexSearch, server.Handle(func(ctx context.Context, _ step.Flow, in publishflow.PublishOutline) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "IndexSearch", svc.IndexSearch(ctx, &in))
	}))
	r.POST(publishflow.PathWarmCache, server.Handle(func(ctx context.Context, _ step.Flow, in publishflow.PublishOutline) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "WarmCache", svc.WarmCache(ctx, &in))
	}))
	r.POST(publishflow.PathPromoteAndPublish, server.Handle(func(ctx context.Context, f step.Flow, in publishflow.PromoteRequest) (publishflow.EventResponse, error) {
		ev, err := svc.PromoteAndPublish(ctx, f, in.CourseID, in.VersionID, in.OldVersionID, in.Title)
		return publishflow.EventResponse{Event: ev}, publishStep(ctx, "PromoteAndPublish", err)
	}))
	r.POST(publishflow.PathMarkPublishFailed, server.Handle(func(ctx context.Context, f step.Flow, in publishflow.MarkFailedRequest) (publishflow.EventResponse, error) {
		ev, err := svc.MarkPublishFailed(ctx, f, in.VersionID, in.Reason, in.FailedActivity)
		return publishflow.EventResponse{Event: ev}, err
	}))
	r.POST(publishflow.PathCleanupFailedPublish, server.Handle(func(ctx context.Context, _ step.Flow, in publishflow.VersionRequest) (publishflow.Empty, error) {
		return publishflow.Empty{}, svc.CleanupFailedPublish(ctx, in.VersionID)
	}))
	r.POST(publishflow.PathReleaseStalePublish, server.Handle(func(ctx context.Context, f step.Flow, in publishflow.ReleaseStaleInput) (publishflow.EventResponse, error) {
		ev, err := svc.ReleaseStalePublish(ctx, f, courserepo.StalePublish{VersionID: in.VersionID, WorkflowID: in.WorkflowID, StartedAt: in.StartedAt}, in.Reason)
		return publishflow.EventResponse{Event: ev}, err
	}))
}

// publishStep is how every publish step reports an error (S-08): the full error
// goes to the server log; what the workflow receives, and from there records in
// course_versions.publish_error, in course.publish_failed and in the instructor's
// email, is a course.PublishFailureText, a fixed category, never raw error text (a
// storage message with a host, a driver error, a lesson title). The call stays
// retryable, as the activities were before they moved behind HTTP.
func publishStep(ctx context.Context, step string, err error) error {
	if err == nil {
		return nil
	}
	slog.ErrorContext(ctx, "publish step failed", slog.String("step", step), slog.Any("error", err))
	return &server.StepFailed{Reason: domain.PublishFailureText(err), FailureType: domain.PublishFailureType}
}

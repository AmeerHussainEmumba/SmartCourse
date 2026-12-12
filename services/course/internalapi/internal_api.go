// Package internalapi is the course service's internal API: the steps the
// orchestrator calls to run the publish flow (ADR-0039). This one file holds
// every internal route and handler of the service and nothing else; the request
// and response types are in libs/contracts/publishflow, so the orchestrator never
// imports the service.
//
// A step is a business step, not table access: one POST runs one existing
// course.Service method, in one transaction of the course schema, under the flow
// identity of the calling activity (so eventflow.Run's stored result and lock stay
// here, and a retried call returns the first answer). The routes are mounted on an
// internal listener that is never published to the host, behind the service token.
package internalapi

import (
	"context"
	"log/slog"

	"github.com/gin-gonic/gin"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/course"
)

// Register mounts the course service's internal routes on r. The caller passes a
// router that already has the token check (server.RequireToken).
func Register(r gin.IRoutes, svc *course.Service) {
	r.POST(publishflow.PathValidateMetadata, server.Handle(func(ctx context.Context, _ eventflow.Flow, in publishflow.VersionRequest) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "ValidateMetadata", svc.ValidateMetadata(ctx, in.VersionID))
	}))
	r.POST(publishflow.PathVerifyAssets, server.Handle(func(ctx context.Context, _ eventflow.Flow, in publishflow.VersionRequest) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "VerifyAssets", svc.VerifyAssets(ctx, in.VersionID))
	}))
	r.POST(publishflow.PathComputeMetadata, server.Handle(func(ctx context.Context, _ eventflow.Flow, in publishflow.VersionRequest) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "ComputeMetadata", svc.ComputeMetadata(ctx, in.VersionID))
	}))
	r.POST(publishflow.PathBuildOutline, server.Handle(func(ctx context.Context, _ eventflow.Flow, in publishflow.BuildOutlineRequest) (*publishflow.PublishOutline, error) {
		outline, err := svc.BuildOutline(ctx, in.CourseID, in.VersionID)
		return outline, publishStep(ctx, "BuildOutline", err)
	}))
	r.POST(publishflow.PathIndexSearch, server.Handle(func(ctx context.Context, _ eventflow.Flow, in publishflow.PublishOutline) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "IndexSearch", svc.IndexSearch(ctx, &in))
	}))
	r.POST(publishflow.PathWarmCache, server.Handle(func(ctx context.Context, _ eventflow.Flow, in publishflow.PublishOutline) (publishflow.Empty, error) {
		return publishflow.Empty{}, publishStep(ctx, "WarmCache", svc.WarmCache(ctx, &in))
	}))
	r.POST(publishflow.PathPromoteAndPublish, server.Handle(func(ctx context.Context, f eventflow.Flow, in publishflow.PromoteRequest) (publishflow.EventResponse, error) {
		ev, err := svc.PromoteAndPublish(ctx, f, in.CourseID, in.VersionID, in.OldVersionID, in.Title)
		return publishflow.EventResponse{Event: ev}, publishStep(ctx, "PromoteAndPublish", err)
	}))
	r.POST(publishflow.PathMarkPublishFailed, server.Handle(func(ctx context.Context, f eventflow.Flow, in publishflow.MarkFailedRequest) (publishflow.EventResponse, error) {
		ev, err := svc.MarkPublishFailed(ctx, f, in.VersionID, in.Reason, in.FailedActivity)
		return publishflow.EventResponse{Event: ev}, err
	}))
	r.POST(publishflow.PathCleanupFailedPublish, server.Handle(func(ctx context.Context, _ eventflow.Flow, in publishflow.VersionRequest) (publishflow.Empty, error) {
		return publishflow.Empty{}, svc.CleanupFailedPublish(ctx, in.VersionID)
	}))
	r.POST(publishflow.PathReleaseStalePublish, server.Handle(func(ctx context.Context, f eventflow.Flow, in publishflow.ReleaseStaleInput) (publishflow.EventResponse, error) {
		ev, err := svc.ReleaseStalePublish(ctx, f, course.StalePublish{VersionID: in.VersionID, WorkflowID: in.WorkflowID, StartedAt: in.StartedAt}, in.Reason)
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
	return &server.StepFailed{Reason: course.PublishFailureText(err), FailureType: course.PublishFailureType}
}

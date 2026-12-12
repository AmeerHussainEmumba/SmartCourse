// Package activities are the orchestrator's workflow activities. Each one is an
// HTTP call to a step a service owns (ADR-0039): none touches a database, and
// none holds a database credential. The names and signatures are those of the
// activities the publish workflow has always called, so the workflow code is
// unchanged; only where the work happens moved.
package activities

import (
	"context"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// Publish is the activities of the publish flow. They run the steps on the course
// service through its internal API; the call carries the identity of the Temporal
// activity, so a retry gets the first answer back.
type Publish struct {
	course *internalapi.Client
}

// NewPublish returns the publish activities calling the course service through c.
func NewPublish(course *internalapi.Client) *Publish { return &Publish{course: course} }

func (a *Publish) ValidateMetadata(ctx context.Context, versionID uuid.UUID) error {
	return a.course.Call(ctx, publishflow.PathValidateMetadata, publishflow.VersionRequest{VersionID: versionID}, nil)
}

func (a *Publish) VerifyAssets(ctx context.Context, versionID uuid.UUID) error {
	return a.course.Call(ctx, publishflow.PathVerifyAssets, publishflow.VersionRequest{VersionID: versionID}, nil)
}

func (a *Publish) ComputeMetadata(ctx context.Context, versionID uuid.UUID) error {
	return a.course.Call(ctx, publishflow.PathComputeMetadata, publishflow.VersionRequest{VersionID: versionID}, nil)
}

func (a *Publish) BuildOutline(ctx context.Context, courseID, versionID uuid.UUID) (*publishflow.PublishOutline, error) {
	var out publishflow.PublishOutline
	if err := a.course.Call(ctx, publishflow.PathBuildOutline, publishflow.BuildOutlineRequest{CourseID: courseID, VersionID: versionID}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// IndexSearch and WarmCache take the outline by value, as before: it is a
// workflow history argument.
func (a *Publish) IndexSearch(ctx context.Context, outline publishflow.PublishOutline) error {
	return a.course.Call(ctx, publishflow.PathIndexSearch, outline, nil)
}

func (a *Publish) WarmCache(ctx context.Context, outline publishflow.PublishOutline) error {
	return a.course.Call(ctx, publishflow.PathWarmCache, outline, nil)
}

// PromoteAndPublish, MarkPublishFailed and ReleaseStalePublish return the event the
// step described (nil when it changed nothing); the workflow hands it to the
// publish step.
func (a *Publish) PromoteAndPublish(ctx context.Context, courseID, versionID uuid.UUID, oldVersionID *uuid.UUID, title string) (*eventflow.EventInput, error) {
	var out publishflow.EventResponse
	err := a.course.Call(ctx, publishflow.PathPromoteAndPublish, publishflow.PromoteRequest{CourseID: courseID, VersionID: versionID, OldVersionID: oldVersionID, Title: title}, &out)
	return out.Event, err
}

func (a *Publish) MarkPublishFailed(ctx context.Context, versionID uuid.UUID, reason, failedActivity string) (*eventflow.EventInput, error) {
	var out publishflow.EventResponse
	err := a.course.Call(ctx, publishflow.PathMarkPublishFailed, publishflow.MarkFailedRequest{VersionID: versionID, Reason: reason, FailedActivity: failedActivity}, &out)
	return out.Event, err
}

func (a *Publish) CleanupFailedPublish(ctx context.Context, versionID uuid.UUID) error {
	return a.course.Call(ctx, publishflow.PathCleanupFailedPublish, publishflow.VersionRequest{VersionID: versionID}, nil)
}

func (a *Publish) ReleaseStalePublish(ctx context.Context, in publishflow.ReleaseStaleInput) (*eventflow.EventInput, error) {
	var out publishflow.EventResponse
	err := a.course.Call(ctx, publishflow.PathReleaseStalePublish, in, &out)
	return out.Event, err
}

package activities

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// Publish holds the publish flow's activities: each is one HTTP call to a
// step on course's internal API, under the activity's identity, returning the
// step's outcome (result and events).
type Publish struct {
	course *internalapi.Client
}

// NewPublish returns the activities over course's internal API client.
func NewPublish(course *internalapi.Client) *Publish { return &Publish{course: course} }

func (a *Publish) call(ctx context.Context, path string, in any) (eventflow.Outcome, error) {
	var out eventflow.Outcome
	if err := a.course.Call(ctx, path, in, &out); err != nil {
		return eventflow.Outcome{}, err
	}
	return out, nil
}

// Start confirms the run owns the draft.
func (a *Publish) Start(ctx context.Context, in publishflow.Input) (eventflow.Outcome, error) {
	return a.call(ctx, publishflow.PathStart, in)
}

// Validate checks the draft can go live.
func (a *Publish) Validate(ctx context.Context, in publishflow.Input) (eventflow.Outcome, error) {
	return a.call(ctx, publishflow.PathValidate, in)
}

// VerifyAssets checks the draft's assets exist.
func (a *Publish) VerifyAssets(ctx context.Context, in publishflow.Input) (eventflow.Outcome, error) {
	return a.call(ctx, publishflow.PathVerifyAssets, in)
}

// BuildOutline checks the draft's outline builds (it writes nothing).
func (a *Publish) BuildOutline(ctx context.Context, in publishflow.Input) (eventflow.Outcome, error) {
	return a.call(ctx, publishflow.PathBuildOutline, in)
}

// Promote makes the draft live (the deciding step).
func (a *Publish) Promote(ctx context.Context, in publishflow.Input) (eventflow.Outcome, error) {
	return a.call(ctx, publishflow.PathPromote, in)
}

// RefreshCache writes the new live version's outline key and drops the
// replaced version's key (after Promote).
func (a *Publish) RefreshCache(ctx context.Context, in publishflow.CacheInput) (eventflow.Outcome, error) {
	return a.call(ctx, publishflow.PathRefreshCache, in)
}

// Release unlocks the draft and records the failure.
func (a *Publish) Release(ctx context.Context, in publishflow.ReleaseInput) (eventflow.Outcome, error) {
	return a.call(ctx, publishflow.PathRelease, in)
}

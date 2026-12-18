package activities

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// Course holds the course flows' activities: each is one HTTP call to a step
// on course's internal API.
type Course struct {
	course *internalapi.Client
}

// NewCourse returns the activities over course's internal API client.
func NewCourse(c *internalapi.Client) *Course { return &Course{course: c} }

func (a *Course) call(ctx context.Context, path string, in any) (eventflow.Outcome, error) {
	var out eventflow.Outcome
	if err := a.course.Call(ctx, path, in, &out); err != nil {
		return eventflow.Outcome{}, err
	}
	return out, nil
}

// Enroll is the enroll step.
func (a *Course) Enroll(ctx context.Context, in courseflow.EnrollInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathEnroll, in)
}

// Withdraw is the withdraw step.
func (a *Course) Withdraw(ctx context.Context, in courseflow.WithdrawInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathWithdraw, in)
}

// CompleteCourse is the completion step.
func (a *Course) CompleteCourse(ctx context.Context, in courseflow.CompleteInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathCompleteCourse, in)
}

// Recheck is one batch of the recheck.
func (a *Course) Recheck(ctx context.Context, in courseflow.RecheckInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathRecheck, in)
}

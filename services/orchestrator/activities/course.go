package activities

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// Course is the activities of the course service's request-driven flows (enroll,
// withdraw, complete lesson, archive, issue certificate). Like Publish, each is an
// HTTP call to a step the course service owns (ADR-0039): none touches a database.
// The names, inputs and results are those of the activities these flows have always
// had, so the workflows are unchanged. A refusal comes back as the step's 4xx and is
// a non-retryable rejection with the original status and code (libs/internalapi
// maps it); a 5xx or a network error is retried by the workflow's retry policy.
type Course struct {
	course *internalapi.Client
}

// NewCourse returns the course flow activities calling the course service through c.
func NewCourse(c *internalapi.Client) *Course { return &Course{course: c} }

func (a *Course) call(ctx context.Context, path string, in any) (eventflow.Outcome, error) {
	var out eventflow.Outcome
	if err := a.course.Call(ctx, path, in, &out); err != nil {
		return eventflow.Outcome{}, err
	}
	return out, nil
}

func (a *Course) Enroll(ctx context.Context, in courseflow.EnrollInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathEnroll, in)
}

func (a *Course) Withdraw(ctx context.Context, in courseflow.WithdrawInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathWithdraw, in)
}

func (a *Course) CompleteLesson(ctx context.Context, in courseflow.CompleteLessonInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathCompleteLesson, in)
}

func (a *Course) ArchiveCourse(ctx context.Context, in courseflow.ArchiveInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathArchiveCourse, in)
}

func (a *Course) IssueCertificate(ctx context.Context, in courseflow.IssueCertificateInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathIssueCertificate, in)
}

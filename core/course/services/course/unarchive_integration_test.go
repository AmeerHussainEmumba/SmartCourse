//go:build integration

package course_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/services/flowstate"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Unarchive answers at once with the workflow id that names the course and
// its archived_at; a second click joins it; the owner's view shows the run as
// LastRequest while the course is archived (pending, then the refusal), and
// nothing once it has unarchived the course.
func TestUnarchive_StartsAndTheOwnersViewShowsTheRun(t *testing.T) {
	e := setupFaults(t)
	ctx := context.Background()
	owner := e.owner(t)
	svc := e.healthy
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "Archived")
	coursetest.GoLive(t, e.DB, c.ID)
	require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, c.ID).Error)
	var archivedAt time.Time
	require.NoError(t, e.DB.Raw(`SELECT archived_at FROM courses WHERE id = ?`, c.ID).Row().Scan(&archivedAt))
	want := courseflow.UnarchiveWorkflowID(c.ID, archivedAt)

	v, err := svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Nil(t, v.LastRequest, "no unarchive asked yet")

	got, err := svc.Unarchive(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, coursesvc.LifecycleStarted{WorkflowID: want}, got)
	call := e.runner.last()
	require.Equal(t, courseflow.UnarchiveWorkflowName, call.Name)
	require.Equal(t, courseflow.CourseInput{CourseID: c.ID}, call.In)
	require.True(t, call.Settings.RetryFailed, "a refused unarchive can be asked again")
	again, err := svc.Unarchive(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, got, again, "a second click names the same run (Temporal joins it)")
	require.Equal(t, want, e.runner.last().ID)

	// Pending while it runs.
	e.runner.looks = map[string]eventflow.FlowStatus{want: {State: eventflow.FlowRunning}}
	v, err = svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.True(t, v.Course.Archived())
	require.Equal(t, &domain.Request{Action: coursesvc.ActionUnarchive, State: domain.RequestPending}, v.LastRequest)

	// Refused: the refusal's code and message.
	refusal := apperrors.New(409, "not_authorized", "You may not do this.")
	e.runner.looks[want] = eventflow.FlowStatus{State: eventflow.FlowRejected, Rejection: refusal}
	v, err = svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, &domain.Request{Action: coursesvc.ActionUnarchive, State: domain.RequestRejected, Reason: "not_authorized", Message: "You may not do this."}, v.LastRequest)

	// Failed: workflow_failed.
	e.runner.looks[want] = eventflow.FlowStatus{State: eventflow.FlowFailed}
	v, err = svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, domain.RequestFailed, v.LastRequest.State)
	require.Equal(t, flowstate.CodeWorkflowFailed, v.LastRequest.Reason)

	// Temporal down: the view still answers, without the request.
	e.runner.lookErr = errors.New("temporal down")
	v, err = svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Nil(t, v.LastRequest)
	e.runner.lookErr = nil

	// The run completes: the course is live again and there is no request.
	_, err = svc.StepUnarchive(ctx, step.Flow{Key: want + "/1", WorkflowID: want, Step: courseflow.ActivityUnarchiveCourse}, courseflow.CourseInput{CourseID: c.ID})
	require.NoError(t, err)
	e.runner.looks[want] = eventflow.FlowStatus{State: eventflow.FlowCompleted}
	v, err = svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.False(t, v.Course.Archived())
	require.Nil(t, v.LastRequest)
	requireCode(t, errOf(svc.Unarchive(ctx, owner, c.ID)), 409, "not_archived")

	// Archived again later: a new archived_at, a new unarchive id.
	require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now() + interval '1 second' WHERE id = ?`, c.ID).Error)
	next, err := svc.Unarchive(ctx, owner, c.ID)
	require.NoError(t, err)
	require.NotEqual(t, want, next.WorkflowID)
}

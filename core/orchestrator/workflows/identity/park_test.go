package identity_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	identity "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

type fakeParkStore struct {
	parks    []mongostore.ParkInput
	audits   []mongostore.AuditEntry
	auditErr error
}

func (f *fakeParkStore) ParkFailedEvent(_ context.Context, in mongostore.ParkInput) (*mongostore.FailedEvent, error) {
	f.parks = append(f.parks, in)
	return &mongostore.FailedEvent{EventID: in.EventID}, nil
}

func (f *fakeParkStore) AppendAuditOnce(_ context.Context, a mongostore.AuditEntry) (bool, error) {
	if f.auditErr != nil {
		return false, f.auditErr
	}
	f.audits = append(f.audits, a)
	return true, nil
}

func runPark(t *testing.T, p *identity.Parker, in identity.ParkCourseStepsInput) error {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(p.Park, activityName())
	_, err := env.ExecuteActivity(identity.ActivityParkCourseSteps, in)
	return err
}

func TestPark_WritesTheAuditEntryThenTheWorkflowRecord(t *testing.T) {
	store := &fakeParkStore{}
	user := uuid.New()
	steps := identity.CourseStepsInput{UserID: user, Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc-5", Seq: 5}
	require.NoError(t, runPark(t, &identity.Parker{Store: store}, identity.ParkCourseStepsInput{
		Steps: steps, TaskQueue: "identity-flows", Attempts: 60, Held: 2, Reason: "2 live course(s) still live",
	}))
	require.Len(t, store.parks, 1)
	rec := store.parks[0]
	require.Equal(t, "workflow:"+identity.CourseStepsWorkflowName, rec.Consumer)
	require.Equal(t, mongostore.WorkflowEventType, rec.EventType)
	require.Equal(t, "identity-flows", rec.Topic)
	require.Equal(t, "user", rec.AggregateType)
	require.Equal(t, user.String(), rec.AggregateID)
	require.Equal(t, mongostore.WorkflowEventID(identity.CourseStepsWorkflowName, identity.ParkKey(steps)), rec.EventID)
	require.Equal(t, 60, rec.Attempts)
	var stored identity.CourseStepsInput
	require.NoError(t, json.Unmarshal(rec.Payload, &stored))
	require.Equal(t, steps, stored)

	require.Len(t, store.audits, 1)
	a := store.audits[0]
	require.Equal(t, identity.ActionCourseStepsParked, a.Action)
	require.Equal(t, "system", a.ActorID)
	require.Equal(t, "user", a.ResourceType)
	require.Equal(t, user.String(), a.ResourceID)
	require.NotEmpty(t, a.EventID)
	require.Equal(t, rec.EventID, a.After.(map[string]any)["failed_event_id"])
}

func TestPark_AnAuditFailureParksNothingAndIsRetried(t *testing.T) {
	store := &fakeParkStore{auditErr: errors.New("mongodb is not connected")}
	err := runPark(t, &identity.Parker{Store: store}, identity.ParkCourseStepsInput{Steps: identity.CourseStepsInput{UserID: uuid.New()}})
	require.Error(t, err)
	var app *temporal.ApplicationError
	require.False(t, errors.As(err, &app) && app.NonRetryable())
	require.Empty(t, store.parks)
}

func TestPark_WithoutAStoreFailsWithoutRetry(t *testing.T) {
	err := runPark(t, &identity.Parker{}, identity.ParkCourseStepsInput{Steps: identity.CourseStepsInput{UserID: uuid.New()}})
	var app *temporal.ApplicationError
	require.True(t, errors.As(err, &app))
	require.True(t, app.NonRetryable())
	require.Equal(t, "CourseStepsIncomplete", app.Type())
}

func activityName() activity.RegisterOptions {
	return activity.RegisterOptions{Name: identity.ActivityParkCourseSteps}
}

// Two changes parked by one run (a newer change signalled after the first
// park, parked in turn) get an audit entry each.
func TestPark_EachChangeOfARunGetsItsOwnAuditEntry(t *testing.T) {
	store := &fakeParkStore{}
	user := uuid.New()
	p := &identity.Parker{Store: store}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(p.Park, activityName())
	for _, rc := range []string{"rc-5", "rc-6"} {
		_, err := env.ExecuteActivity(identity.ActivityParkCourseSteps, identity.ParkCourseStepsInput{Steps: identity.CourseStepsInput{UserID: user, Kind: "demoted", RoleChangeWorkflow: rc}})
		require.NoError(t, err)
	}
	require.Len(t, store.audits, 2)
	require.NotEqual(t, store.audits[0].EventID, store.audits[1].EventID)
	require.NotEqual(t, store.parks[0].EventID, store.parks[1].EventID)
}

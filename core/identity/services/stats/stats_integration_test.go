//go:build integration

package stats_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	userrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/user"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/eventstest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func TestUserCountsAndResend(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	ctx := context.Background()
	repo := userrepo.New(db)
	mk := func(status domain.Status) uuid.UUID {
		id := uuid.Must(uuid.NewV7())
		require.NoError(t, repo.InsertVerified(ctx, id, uuid.NewString()+"@example.com", "hash", "Name"))
		require.NoError(t, repo.SetStatus(ctx, id, status))
		return id
	}
	mk(domain.StatusActive)
	mk(domain.StatusActive)
	gone := mk(domain.StatusDeleted)
	mk(domain.StatusPending)

	svc := statssvc.NewService(db)
	counts, err := svc.UserCounts(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, counts.Total, "pending users are not counted")
	require.EqualValues(t, 2, counts.Counts["student/active"])

	res, evs, err := svc.Resend(ctx, step.Flow{Key: "u/1", WorkflowID: "stats-check", Step: "resend"}, statsflow.ResendInput{Limit: 2})
	require.NoError(t, err)
	require.Equal(t, 2, res.Resent)
	require.NotNil(t, res.Next)
	res2, evs2, err := svc.Resend(ctx, step.Flow{Key: "u/2", WorkflowID: "stats-check", Step: "resend"}, statsflow.ResendInput{After: res.Next, Limit: 2})
	require.NoError(t, err)
	require.Equal(t, 1, res2.Resent)
	require.Nil(t, res2.Next)
	for _, ev := range append(evs, evs2...) {
		require.NoError(t, eventstest.Check(ev.EventType, ev.Payload))
		if ev.AggregateID == gone {
			require.Contains(t, string(ev.Payload), `"status":"deleted"`, "a deleted user is sent with its state, as its own events are")
		}
	}
}

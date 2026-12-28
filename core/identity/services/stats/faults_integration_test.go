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
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/dbfault"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// What this file checks: a page past the last user resends nothing and has
// no next page; a failed statement of the counts or of a resend page is an
// error the orchestrator retries, and a failed resend stores no result, so
// the retry describes the events again.
func TestResendAndCounts_EmptyPageAndFailures(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	faults := dbfault.Install(t, db)
	ctx := context.Background()
	repo := userrepo.New(db)
	var last uuid.UUID
	for range 2 {
		last = uuid.Must(uuid.NewV7())
		require.NoError(t, repo.InsertVerified(ctx, last, uuid.NewString()+"@example.com", "hash", "Name"))
		require.NoError(t, repo.SetStatus(ctx, last, domain.StatusActive))
	}
	svc := statssvc.NewService(db)

	res, evs, err := svc.Resend(ctx, step.Flow{Key: "empty", WorkflowID: "stats", Step: "resend"}, statsflow.ResendInput{After: &last, Limit: 10})
	require.NoError(t, err)
	require.Zero(t, res.Resent)
	require.Nil(t, res.Next)
	require.Empty(t, evs)

	faults.Fail("group by 1")
	_, err = svc.UserCounts(ctx)
	faults.Clear()
	require.Error(t, err)

	for i, stmt := range []string{"select id from users where status <> 'pending'", "where u.id in", "select nextval('event_seq')"} {
		t.Run(stmt, func(t *testing.T) {
			key := "k" + string(rune('a'+i))
			faults.Fail(stmt)
			_, evs, err := svc.Resend(ctx, step.Flow{Key: key, WorkflowID: "stats", Step: "resend"}, statsflow.ResendInput{Limit: 10})
			hits := faults.Hits()
			faults.Clear()
			require.Positive(t, hits)
			require.Error(t, err)
			require.Empty(t, evs)
			var n int
			require.NoError(t, db.Raw(`SELECT count(*) FROM flow_results WHERE key = ?`, key).Row().Scan(&n))
			require.Zero(t, n)

			res, evs, err := svc.Resend(ctx, step.Flow{Key: key, WorkflowID: "stats", Step: "resend"}, statsflow.ResendInput{Limit: 10})
			require.NoError(t, err)
			require.Equal(t, 2, res.Resent)
			require.Len(t, evs, 2)
		})
	}
}

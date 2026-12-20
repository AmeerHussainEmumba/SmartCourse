//go:build integration

package stats_test

import (
	"context"
	"encoding/json"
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
	pending := mk(domain.StatusPending)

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
	sawGone := false
	for _, ev := range append(evs, evs2...) {
		require.NoError(t, eventstest.Check(ev.EventType, ev.Payload))
		var p domain.UserState
		require.NoError(t, json.Unmarshal(ev.Payload, &p))
		if ev.AggregateID == gone {
			sawGone = true
			require.Equal(t, "deleted", p.Status)
			require.Empty(t, p.Email, "a deleted user's email is not sent again")
			require.Empty(t, p.FullName, "a deleted user's name is not sent again")
		} else {
			require.NotEmpty(t, p.Email)
			require.Equal(t, "Name", p.FullName)
		}
	}
	require.True(t, sawGone)

	// By ids: only those users (a pending or unknown id sends nothing).
	res3, evs3, err := svc.Resend(ctx, step.Flow{Key: "u/3", WorkflowID: "stats-check", Step: "resend"},
		statsflow.ResendInput{IDs: []uuid.UUID{gone, pending, uuid.New()}})
	require.NoError(t, err)
	require.Equal(t, 1, res3.Resent)
	require.Nil(t, res3.Next)
	require.Len(t, evs3, 1)
	require.Equal(t, gone, evs3[0].AggregateID)
	require.NotContains(t, string(evs3[0].Payload), "@example.com")
}

// The 07:00 run's digests: what each copy should hold of each user who is
// not pending, salted, by page or by ids.
func TestDigests(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	ctx := context.Background()
	repo := userrepo.New(db)
	mk := func(status domain.Status) (uuid.UUID, string) {
		id := uuid.Must(uuid.NewV7())
		email := uuid.NewString() + "@example.com"
		require.NoError(t, repo.InsertVerified(ctx, id, email, "hash", "Name"))
		require.NoError(t, repo.SetStatus(ctx, id, status))
		return id, email
	}
	a, aMail := mk(domain.StatusActive)
	s, sMail := mk(domain.StatusSuspended)
	d, _ := mk(domain.StatusDeleted)
	p, _ := mk(domain.StatusPending)

	svc := statssvc.NewService(db)
	page, err := svc.Digests(ctx, statsflow.DigestInput{Salt: "run", Limit: 2})
	require.NoError(t, err)
	require.Len(t, page.Users, 2)
	require.Equal(t, s, *page.Next)
	require.Equal(t, statsflow.UserDigest{UserID: a,
		Directory: statsflow.DirectoryDigest("run", a, "Name"),
		Recipient: statsflow.RecipientDigest("run", a, aMail, "Name", "active")}, page.Users[0])
	require.Equal(t, statsflow.RecipientDigest("run", s, sMail, "Name", "suspended"), page.Users[1].Recipient)
	page, err = svc.Digests(ctx, statsflow.DigestInput{Salt: "run", After: page.Next, Limit: 2})
	require.NoError(t, err)
	require.Len(t, page.Users, 1, "the pending user is not a copy's")
	require.Nil(t, page.Next)
	require.Equal(t, statsflow.UserDigest{UserID: d, Recipient: statsflow.RecipientDigest("run", d, "", "", "deleted")}, page.Users[0],
		"a deleted user: the directory by presence, the recipient without email or name")
	page, err = svc.Digests(ctx, statsflow.DigestInput{Salt: "run", IDs: []uuid.UUID{p, a}})
	require.NoError(t, err)
	require.Len(t, page.Users, 1)
	require.Equal(t, a, page.Users[0].UserID)
}

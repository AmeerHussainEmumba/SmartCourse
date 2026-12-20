//go:build integration

package internalapi_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/handlers/internalapi"
	recipientrepo "github.com/AmeerHussainEmumba/SmartCourse/core/notification/repository/recipient"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// The 07:00 run reads recipients as salted digests of email, name and status
// (a deleted user's without email or name, as the copy keeps it), by id range
// or ids.
func TestRecipientDigests(t *testing.T) {
	e := testenv.Setup(t)
	db := e.ServiceDB(t, "notification")
	ctx := context.Background()
	repo := recipientrepo.New(db)
	a := uuid.MustParse("01937000-0000-7000-8000-000000000001")
	b := uuid.MustParse("01937000-0000-7000-8000-000000000002")
	c := uuid.MustParse("01937000-0000-7000-8000-000000000003")
	require.NoError(t, repo.Apply(ctx, domain.Recipient{UserID: a, Email: "a@example.com", FullName: "A", Status: "active"}, 1))
	require.NoError(t, repo.Apply(ctx, domain.Recipient{UserID: b, Email: "b@example.com", FullName: "B", Status: "suspended"}, 1))
	require.NoError(t, repo.Apply(ctx, domain.Recipient{UserID: c, Email: "c@example.com", FullName: "C", Status: "deleted"}, 1))

	page, err := internalapi.Digests(ctx, repo, statsflow.DigestInput{Salt: "s", Limit: 2})
	require.NoError(t, err)
	require.Equal(t, []statsflow.Digest{
		{UserID: a, Hash: statsflow.RecipientDigest("s", a, "a@example.com", "A", "active")},
		{UserID: b, Hash: statsflow.RecipientDigest("s", b, "b@example.com", "B", "suspended")},
	}, page.Rows)
	require.Equal(t, b, *page.Next)
	page, err = internalapi.Digests(ctx, repo, statsflow.DigestInput{Salt: "s", After: page.Next, Limit: 2})
	require.NoError(t, err)
	require.Equal(t, []statsflow.Digest{{UserID: c, Hash: statsflow.RecipientDigest("s", c, "", "", "deleted")}}, page.Rows)
	require.Nil(t, page.Next)
	page, err = internalapi.Digests(ctx, repo, statsflow.DigestInput{Salt: "s", After: &a, Upto: &b, Limit: 10})
	require.NoError(t, err)
	require.Len(t, page.Rows, 1)
	require.Equal(t, b, page.Rows[0].UserID)
	page, err = internalapi.Digests(ctx, repo, statsflow.DigestInput{Salt: "s", IDs: []uuid.UUID{c, uuid.New()}})
	require.NoError(t, err)
	require.Len(t, page.Rows, 1)
	require.Equal(t, c, page.Rows[0].UserID)
}

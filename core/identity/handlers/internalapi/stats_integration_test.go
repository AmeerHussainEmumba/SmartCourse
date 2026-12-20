//go:build integration

package internalapi_test

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	identityia "github.com/AmeerHussainEmumba/SmartCourse/core/identity/handlers/internalapi"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
)

// What this file checks: identity's two steps of the stats check over the
// real internal client and token middleware: the user counts (pending users
// not counted), the resend of a page as one resync event per user, and that
// a database failure is an error the orchestrator retries, not an answer.
func TestStatsSteps_OverTheInternalAPI(t *testing.T) {
	f := newFixture(t)
	v, err := internalapi.NewVerifier("identity", internalapi.KeyRing{CurrentID: "k1", Current: signingKey}, "orchestrator")
	require.NoError(t, err)
	r := gin.New()
	identityia.RegisterStats(r.Group("/", server.RequireToken(v)), statssvc.NewService(f.env.DB))
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	signer, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"identity": {CurrentID: "k1", Current: signingKey}}, 0)
	require.NoError(t, err)
	c, err := internalapi.NewClient(internalapi.ClientConfig{BaseURL: srv.URL, Audience: "identity", Signer: signer})
	require.NoError(t, err)
	f.c = c

	f.seed(t, "s1@example.com", "active")
	f.seed(t, "s2@example.com", "suspended")
	f.seed(t, "s3@example.com", "pending")

	out, err := f.call(f.freshCtx(), statsflow.PathIdentityUsers, struct{}{})
	require.NoError(t, err)
	var counts statsflow.UserCounts
	require.NoError(t, json.Unmarshal(out.Result, &counts))
	require.EqualValues(t, 2, counts.Total)
	require.EqualValues(t, 1, counts.Counts["student/active"])
	require.EqualValues(t, 1, counts.Counts["student/suspended"])
	require.Nil(t, out.Event)

	out, err = f.call(f.freshCtx(), statsflow.PathIdentityResend, statsflow.ResendInput{Limit: 0})
	require.NoError(t, err)
	var resent statsflow.Resent
	require.NoError(t, json.Unmarshal(out.Result, &resent))
	require.Equal(t, 2, resent.Resent, "a limit of 0 is the default page; pending users are not resent")
	require.Nil(t, resent.Next)
	require.Len(t, out.Events, 2)
	for _, ev := range out.Events {
		require.Equal(t, statssvc.EventUserState, ev.EventType)
	}

	// The database goes away: both steps fail (retryably), they do not answer.
	sqlDB, err := f.env.DB.DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB.Close())
	_, err = f.call(f.freshCtx(), statsflow.PathIdentityUsers, struct{}{})
	require.Error(t, err)
	_, err = f.call(f.freshCtx(), statsflow.PathIdentityResend, statsflow.ResendInput{Limit: 5})
	require.Error(t, err)
}

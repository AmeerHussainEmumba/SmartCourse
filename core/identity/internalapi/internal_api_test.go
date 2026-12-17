package internalapi_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	identityia "github.com/AmeerHussainEmumba/SmartCourse/core/identity/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
)

// What this file checks, with no database: the internal routes are behind the
// service token. Every route refuses a request without a token, with a bad one and
// with one made for another service, before any step runs, and a valid token gets
// as far as the handler (which then wants the flow identity headers). The steps
// themselves are tested against Postgres and Redis in the integration tests.

var key = []byte("0123456789abcdef0123456789abcdef")

var allPaths = []string{
	identityflow.PathActivateUser, identityflow.PathChangeRole,
	identityflow.PathUpdateProfile, identityflow.PathSetSessionVersion,
}

func router(t *testing.T) (*gin.Engine, *internalapi.Signer) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	ring := internalapi.KeyRing{CurrentID: "k1", Current: key}
	v, err := internalapi.NewVerifier("identity", ring, "orchestrator")
	require.NoError(t, err)
	s, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"identity": ring}, 0)
	require.NoError(t, err)
	r := gin.New()
	// A nil service: a request that reached a step would panic, so a passing test
	// also proves nothing ran.
	identityia.Register(r.Group("/", server.RequireToken(v)), nil)
	return r, s
}

func post(r *gin.Engine, path, token string) int {
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(`{}`)))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w.Code
}

func TestEveryInternalRouteRequiresAValidServiceToken(t *testing.T) {
	r, s := router(t)
	for _, path := range allPaths {
		require.Equal(t, 401, post(r, path, ""), path+": no token")
		require.Equal(t, 401, post(r, path, "not-a-token"), path+": a bad token")
		require.Equal(t, 401, post(r, path, s.Token("course", internalapi.Binding{Method: http.MethodPost, Path: path, Body: []byte(`{}`)})), path+": a token made for another service")
	}
}

// A valid token passes the gate; the step then refuses a call that does not carry
// the flow identity (a step must run under an activity's identity so a retry gets
// its stored result), before it touches the service.
func TestAValidTokenWithoutTheFlowIdentityIsRefusedBeforeTheStep(t *testing.T) {
	r, s := router(t)
	for _, path := range allPaths {
		require.Equal(t, 400, post(r, path, s.Token("identity", internalapi.Binding{Method: http.MethodPost, Path: path, Body: []byte(`{}`)})), path)
	}
}

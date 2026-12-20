//go:build integration

// What this file checks: identity's public routes through the real route
// table (registerRoutes) against real Postgres and Redis, with the identity
// workflows run in process: request binding, each handler's success answer,
// the error-to-status mapping, and that a database outage is a 503 on every
// route that needs it, never a 500 or a hang.
package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/identitytest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

type routesFixture struct {
	r     *gin.Engine
	env   *testenv.Env
	queue *identitytest.Queue
}

// newRoutes mounts the identity routes on a bare engine over deps. The token
// configuration is authtest's, so an admin can be signed in without identity.
func newRoutes(t *testing.T, env *testenv.Env, deps *infra.Dependencies) routesFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	cfg := &config.Config{JWT: authtest.JWT(), Session: identitytest.Session(), Argon: identitytest.Argon()}
	flows := eventflowtest.NewInline()
	identitytest.Steps(flows, usersvc.NewService(deps.DB, auth.NewEntries(deps.Auth, cfg.AuthRedis), flows))
	queue := &identitytest.Queue{}
	r := gin.New()
	registerRoutes(r, deps, cfg, flows, queue)
	return routesFixture{r: r, env: env, queue: queue}
}

func (f routesFixture) do(method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	f.r.ServeHTTP(w, req)
	return w
}

// lastLink is the link of the newest queued mail.
func (f routesFixture) lastLink(t *testing.T) mail.Link {
	t.Helper()
	require.NotEmpty(t, f.queue.Jobs)
	var l mail.Link
	require.NoError(t, json.Unmarshal(f.queue.Jobs[len(f.queue.Jobs)-1].Payload, &l))
	return l
}

func body(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &m), w.Body.String())
	return m
}

func TestRoutes_SignupLoginSessionAndReset(t *testing.T) {
	env := testenv.Setup(t)
	f := newRoutes(t, env, &infra.Dependencies{DB: env.ServiceDB(t, "identity"), Auth: env.RDB, Queues: env.RDB, Cache: env.RDB})
	const email = "route.user@example.com"

	// Signup and resend: 202 with the same message whatever the address; a bad
	// body is 400 and queues nothing.
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/register", "", `{"email":"nope"}`).Code)
	require.Empty(t, f.queue.Jobs)
	w := f.do("POST", "/api/v1/auth/register", "", `{"email":"`+email+`"}`)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Contains(t, body(t, w)["message"], "If this address can be registered")
	first := f.lastLink(t)
	require.Equal(t, mail.KindVerify, first.Kind)

	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/verify-email/resend", "", `{}`).Code)
	w = f.do("POST", "/api/v1/auth/verify-email/resend", "", `{"email":"`+email+`"}`)
	require.Equal(t, http.StatusAccepted, w.Code)
	require.Contains(t, body(t, w)["message"], "waiting for activation")
	link := f.lastLink(t)
	require.NotEqual(t, first.Token, link.Token, "a resend replaces the link")

	// Verify: the replaced link is invalid (400), a short password is a
	// binding error, the current link activates (200).
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/verify-email/confirm", "", `{"token":"`+first.Token+`","password":"long enough pw","full_name":"Route User"}`).Code)
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/verify-email/confirm", "", `{"token":"`+link.Token+`","password":"short","full_name":"Route User"}`).Code)
	w = f.do("POST", "/api/v1/auth/verify-email/confirm", "", `{"token":"`+link.Token+`","password":"long enough pw","full_name":"Route User"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, body(t, w)["message"], "Your account is active")

	// Login: a wrong password and an unknown address look the same (401).
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/login", "", `{"email":"`+email+`"}`).Code)
	wrong := f.do("POST", "/api/v1/auth/login", "", `{"email":"`+email+`","password":"wrong password"}`)
	unknown := f.do("POST", "/api/v1/auth/login", "", `{"email":"nobody@example.com","password":"wrong password"}`)
	require.Equal(t, http.StatusUnauthorized, wrong.Code)
	require.Equal(t, wrong.Body.String(), unknown.Body.String())
	w = f.do("POST", "/api/v1/auth/login", "", `{"email":"`+email+`","password":"long enough pw"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	tokens := body(t, w)
	require.Equal(t, "Bearer", tokens["token_type"])
	access, refresh := tokens["access_token"].(string), tokens["refresh_token"].(string)

	// /me is the signed-in user.
	require.Equal(t, http.StatusUnauthorized, f.do("GET", "/api/v1/me", "", "").Code)
	w = f.do("GET", "/api/v1/me", access, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	me := body(t, w)
	require.Equal(t, email, me["email"])
	require.Equal(t, "Route User", me["full_name"])
	require.Equal(t, "student", me["role"])
	require.Equal(t, "active", me["status"])

	// Refresh rotates; the old refresh token is then refused, as is garbage.
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/refresh", "", `{}`).Code)
	require.Equal(t, http.StatusUnauthorized, f.do("POST", "/api/v1/auth/refresh", "", `{"refresh_token":"garbage"}`).Code)
	w = f.do("POST", "/api/v1/auth/refresh", "", `{"refresh_token":"`+refresh+`"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	rotated := body(t, w)
	require.NotEqual(t, refresh, rotated["refresh_token"])
	reuse := f.do("POST", "/api/v1/auth/refresh", "", `{"refresh_token":"`+refresh+`"}`)
	require.Equal(t, http.StatusUnauthorized, reuse.Code)
	require.Empty(t, reuse.Header().Get("Retry-After"), "only a 503 asks to retry")

	// Logout needs a token and ends the session.
	require.Equal(t, http.StatusUnauthorized, f.do("POST", "/api/v1/auth/logout", "", "").Code)
	w = f.do("POST", "/api/v1/auth/login", "", `{"email":"`+email+`","password":"long enough pw"}`)
	require.Equal(t, http.StatusOK, w.Code)
	session := body(t, w)
	require.Equal(t, http.StatusNoContent, f.do("POST", "/api/v1/auth/logout", session["access_token"].(string), "").Code)
	require.Equal(t, http.StatusUnauthorized, f.do("POST", "/api/v1/auth/refresh", "", `{"refresh_token":"`+session["refresh_token"].(string)+`"}`).Code,
		"the logged-out session cannot be refreshed")

	// Password reset: 202 for any address, the active one gets a link; the
	// confirm sets the password (204) and the old one stops working.
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/password-reset/request", "", `{"email":""}`).Code)
	jobs := len(f.queue.Jobs)
	w = f.do("POST", "/api/v1/auth/password-reset/request", "", `{"email":"nobody@example.com"}`)
	require.Equal(t, http.StatusAccepted, w.Code)
	require.Len(t, f.queue.Jobs, jobs, "no mail for an unknown address")
	w = f.do("POST", "/api/v1/auth/password-reset/request", "", `{"email":"`+email+`"}`)
	require.Equal(t, http.StatusAccepted, w.Code)
	require.Contains(t, body(t, w)["message"], "reset the password")
	reset := f.lastLink(t)
	require.Equal(t, mail.KindReset, reset.Kind)
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/password-reset/confirm", "", `{"token":"`+reset.Token+`"}`).Code)
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/password-reset/confirm", "", `{"token":"not-a-link","new_password":"a new password"}`).Code)
	require.Equal(t, http.StatusNoContent, f.do("POST", "/api/v1/auth/password-reset/confirm", "", `{"token":"`+reset.Token+`","new_password":"a new password"}`).Code)
	require.Equal(t, http.StatusUnauthorized, f.do("POST", "/api/v1/auth/login", "", `{"email":"`+email+`","password":"long enough pw"}`).Code)
	require.Equal(t, http.StatusOK, f.do("POST", "/api/v1/auth/login", "", `{"email":"`+email+`","password":"a new password"}`).Code)
	require.Equal(t, http.StatusUnauthorized, f.do("GET", "/api/v1/me", access, "").Code, "the reset ended every session")
}

func TestRoutes_AdminUsers(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	f := newRoutes(t, env, &infra.Dependencies{DB: db, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB})

	var ids []uuid.UUID
	for _, e := range []string{"u1@example.com", "u2@example.com", "u3@example.com"} {
		id := uuid.Must(uuid.NewV7())
		require.NoError(t, db.Exec(`INSERT INTO users (id, email, status, full_name, password_hash) VALUES (?, ?, 'active', 'N', 'x')`, id, e).Error)
		require.NoError(t, db.Exec(`INSERT INTO user_roles (user_id, role_id) VALUES (?, 1)`, id).Error)
		ids = append(ids, id)
	}
	adminID := uuid.Must(uuid.NewV7())
	admin := authtest.Token(t, env.RDB, adminID, "admin")
	student := authtest.Token(t, env.RDB, ids[0], "student")

	require.Equal(t, http.StatusUnauthorized, f.do("GET", "/api/v1/admin/users", "", "").Code)
	require.Equal(t, http.StatusForbidden, f.do("GET", "/api/v1/admin/users", student, "").Code)

	// A keyset page: limit 2 gives a cursor, the cursor gives the rest.
	w := f.do("GET", "/api/v1/admin/users?limit=2", admin, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	page := body(t, w)
	require.Len(t, page["items"], 2)
	cursor, _ := page["next_cursor"].(string)
	require.NotEmpty(t, cursor)
	w = f.do("GET", "/api/v1/admin/users?limit=2&cursor="+cursor, admin, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	rest := body(t, w)
	require.Len(t, rest["items"], 1)
	require.Nil(t, rest["next_cursor"], "a short page is the last")

	// The filter, and what the filter and cursor refuse.
	w = f.do("GET", "/api/v1/admin/users?q=u2@", admin, "")
	require.Equal(t, http.StatusOK, w.Code)
	items := body(t, w)["items"].([]any)
	require.Len(t, items, 1)
	require.Equal(t, "u2@example.com", items[0].(map[string]any)["email"])
	require.Equal(t, http.StatusBadRequest, f.do("GET", "/api/v1/admin/users?q="+strings.Repeat("a", 201), admin, "").Code)
	require.Equal(t, http.StatusBadRequest, f.do("GET", "/api/v1/admin/users?cursor=%21%21", admin, "").Code)

	// Role changes: the deciding step re-reads the acting admin's row (PR #61
	// review fix), so the admin is a real active admin row from here on.
	require.NoError(t, db.Exec(`INSERT INTO users (id, email, status, full_name, password_hash) VALUES (?, 'admin@example.com', 'active', 'A', 'x')`, adminID).Error)
	require.NoError(t, db.Exec(`INSERT INTO user_roles (user_id, role_id) VALUES (?, 3)`, adminID).Error)
	// The path id and the body are checked before the workflow.
	require.Equal(t, http.StatusForbidden, f.do("PATCH", "/api/v1/admin/users/"+ids[1].String()+"/role", student, `{"role":"admin","status":"active"}`).Code)
	require.Equal(t, http.StatusBadRequest, f.do("PATCH", "/api/v1/admin/users/not-a-uuid/role", admin, `{"role":"instructor","status":"active"}`).Code)
	require.Equal(t, http.StatusBadRequest, f.do("PATCH", "/api/v1/admin/users/"+ids[1].String()+"/role", admin, `{"role":"owner","status":"active"}`).Code)
	require.Equal(t, http.StatusNotFound, f.do("PATCH", "/api/v1/admin/users/"+uuid.NewString()+"/role", admin, `{"role":"instructor","status":"active"}`).Code)
	w = f.do("PATCH", "/api/v1/admin/users/"+ids[1].String()+"/role", admin, `{"role":"instructor","status":"active"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	changed := body(t, w)
	require.Equal(t, ids[1].String(), changed["id"])
	require.Equal(t, "instructor", changed["role"])
	var role int
	require.NoError(t, db.Raw(`SELECT role_id FROM user_roles WHERE user_id = ?`, ids[1]).Row().Scan(&role))
	require.Equal(t, 2, role)
}

// With Postgres gone every route that needs it answers 503 (the error the
// services map a database failure to), never 500.
func TestRoutes_ADatabaseOutageIs503(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	sqlDB, err := db.DB()
	require.NoError(t, err)
	f := newRoutes(t, env, &infra.Dependencies{DB: db, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB})
	user := uuid.Must(uuid.NewV7())
	studentTok := authtest.Token(t, env.RDB, user, "student")
	admin := authtest.Token(t, env.RDB, uuid.Must(uuid.NewV7()), "admin")
	require.NoError(t, sqlDB.Close())

	for _, c := range []struct{ method, path, token, body string }{
		{"POST", "/api/v1/auth/register", "", `{"email":"x@example.com"}`},
		{"POST", "/api/v1/auth/verify-email/resend", "", `{"email":"x@example.com"}`},
		{"POST", "/api/v1/auth/verify-email/confirm", "", `{"token":"t","password":"long enough pw","full_name":"X"}`},
		{"POST", "/api/v1/auth/password-reset/request", "", `{"email":"x@example.com"}`},
		{"POST", "/api/v1/auth/password-reset/confirm", "", `{"token":"t","new_password":"long enough pw"}`},
		{"GET", "/api/v1/me", studentTok, ""},
		{"GET", "/api/v1/admin/users", admin, ""},
		{"POST", "/api/v1/auth/logout", studentTok, ""},
	} {
		w := f.do(c.method, c.path, c.token, c.body)
		require.Equal(t, http.StatusServiceUnavailable, w.Code, "%s %s: %s", c.method, c.path, w.Body.String())
	}
	// Login too: its first read of the user maps a database failure to 503
	// (fixed in the PR #61 follow-up; before it answered 500).
	w := f.do("POST", "/api/v1/auth/login", "", `{"email":"x@example.com","password":"long enough pw"}`)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())

	// A refresh that cannot reach the database asks the client to retry soon.
	w = f.do("POST", "/api/v1/auth/refresh", "", `{"refresh_token":"`+refreshShaped(t)+`"}`)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	require.Equal(t, "2", w.Header().Get("Retry-After"))
}

// refreshShaped is a well-formed refresh token (signed with the tests'
// refresh key) for a session that does not exist.
func refreshShaped(t *testing.T) string {
	t.Helper()
	tok, _, err := auth.NewRefreshToken(identitytest.Session().RefreshKey, uuid.New())
	require.NoError(t, err)
	return tok
}

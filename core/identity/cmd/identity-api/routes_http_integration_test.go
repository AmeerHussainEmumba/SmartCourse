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
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

type routesFixture struct {
	r     *gin.Engine
	env   *testenv.Env
	queue *identitytest.Queue
	flows *eventflowtest.Inline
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
	return routesFixture{r: r, env: env, queue: queue, flows: flows}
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
	// binding error, the current link starts the activation (202 activating,
	// no Location: login is the status read).
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/verify-email/confirm", "", `{"token":"`+first.Token+`","password":"long enough pw","full_name":"Route User"}`).Code)
	require.Equal(t, http.StatusBadRequest, f.do("POST", "/api/v1/auth/verify-email/confirm", "", `{"token":"`+link.Token+`","password":"short","full_name":"Route User"}`).Code)
	w = f.do("POST", "/api/v1/auth/verify-email/confirm", "", `{"token":"`+link.Token+`","password":"long enough pw","full_name":"Route User"}`)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Empty(t, w.Header().Get("Location"))
	activating := body(t, w)
	require.Equal(t, "activating", activating["status"])
	require.Contains(t, activating["message"], "being activated")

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
	// A change starts the workflow and answers 202 with its request id and the
	// status read in Location; the read answers completed with the role now.
	w = f.do("PATCH", "/api/v1/admin/users/"+ids[1].String()+"/role", admin, `{"role":"instructor","status":"active"}`)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	accepted := body(t, w)
	require.Equal(t, ids[1].String(), accepted["user_id"])
	require.Equal(t, "pending", accepted["status"])
	reqID, err := uuid.Parse(accepted["request_id"].(string))
	require.NoError(t, err)
	loc := w.Header().Get("Location")
	require.Equal(t, "/api/v1/admin/users/"+ids[1].String()+"/role-changes/"+reqID.String(), loc)
	w = f.do("GET", loc, admin, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, map[string]any{"user_id": ids[1].String(), "request_id": reqID.String(), "status": "completed", "role": "instructor", "user_status": "active"}, body(t, w))
	var role int
	require.NoError(t, db.Raw(`SELECT role_id FROM user_roles WHERE user_id = ?`, ids[1]).Row().Scan(&role))
	require.Equal(t, 2, role)

	// A change that changes nothing answers 200 with the user and starts nothing.
	events := len(f.flows.Events())
	w = f.do("PATCH", "/api/v1/admin/users/"+ids[1].String()+"/role", admin, `{"role":"instructor","status":"active"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Empty(t, w.Header().Get("Location"))
	same := body(t, w)
	require.Equal(t, ids[1].String(), same["id"])
	require.Equal(t, "instructor", same["role"])
	require.Len(t, f.flows.Events(), events, "no workflow ran")
}

// The role-change status read: pending while the run is held, completed after
// it, rejected with the deciding step's reason, and 404/400/403 for what the
// read refuses at once.
func TestRoutes_RoleChangeStatus(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	f := newRoutes(t, env, &infra.Dependencies{DB: db, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB})
	f.flows.Hold(identityflow.RoleChangeWorkflowName)

	row := func(email string, roleID int) uuid.UUID {
		id := uuid.Must(uuid.NewV7())
		require.NoError(t, db.Exec(`INSERT INTO users (id, email, status, full_name, password_hash) VALUES (?, ?, 'active', 'N', 'x')`, id, email).Error)
		require.NoError(t, db.Exec(`INSERT INTO user_roles (user_id, role_id) VALUES (?, ?)`, id, roleID).Error)
		return id
	}
	target := row("target@example.com", 1)
	other := row("other@example.com", 1)
	adminID := row("admin@example.com", 3)
	admin := authtest.Token(t, env.RDB, adminID, "admin")
	student := authtest.Token(t, env.RDB, target, "student")

	patch := func(token, role string) (string, uuid.UUID) {
		t.Helper()
		w := f.do("PATCH", "/api/v1/admin/users/"+target.String()+"/role", token, `{"role":"`+role+`","status":"active"}`)
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		id, err := uuid.Parse(body(t, w)["request_id"].(string))
		require.NoError(t, err)
		return w.Header().Get("Location"), id
	}
	read := func(token, path string) (int, map[string]any) {
		t.Helper()
		w := f.do("GET", path, token, "")
		if w.Code != http.StatusOK {
			return w.Code, nil
		}
		return w.Code, body(t, w)
	}

	loc, reqID := patch(admin, "instructor")
	code, st := read(admin, loc)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, map[string]any{"user_id": target.String(), "request_id": reqID.String(), "status": "pending"}, st)

	// What the read refuses at once.
	code, _ = read(student, loc)
	require.Equal(t, http.StatusForbidden, code, "admins only")
	code, _ = read("", loc)
	require.Equal(t, http.StatusUnauthorized, code)
	code, _ = read(admin, "/api/v1/admin/users/"+other.String()+"/role-changes/"+reqID.String())
	require.Equal(t, http.StatusNotFound, code, "another user's request")
	code, _ = read(admin, "/api/v1/admin/users/"+target.String()+"/role-changes/"+uuid.NewString())
	require.Equal(t, http.StatusNotFound, code, "an unknown request")
	code, _ = read(admin, "/api/v1/admin/users/not-a-uuid/role-changes/"+reqID.String())
	require.Equal(t, http.StatusBadRequest, code, "a non-uuid user id")
	code, _ = read(admin, "/api/v1/admin/users/"+target.String()+"/role-changes/not-a-uuid")
	require.Equal(t, http.StatusBadRequest, code, "a non-uuid request id")

	require.NoError(t, f.flows.Release(identityflow.RoleChangeWorkflowID(reqID.String())))
	code, st = read(admin, loc)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "completed", st["status"])
	require.Equal(t, "instructor", st["role"])
	require.Equal(t, "active", st["user_status"])

	// An admin demoted since their token was issued: the entry still says
	// admin, so the PATCH is accepted, but the deciding step re-reads the row
	// and refuses.
	demotedID := row("demoted@example.com", 3)
	demoted := authtest.Token(t, env.RDB, demotedID, "admin")
	require.NoError(t, db.Exec(`UPDATE user_roles SET role_id = 1 WHERE user_id = ?`, demotedID).Error)
	loc, reqID = patch(demoted, "student")
	require.NoError(t, f.flows.Release(identityflow.RoleChangeWorkflowID(reqID.String())))
	code, st = read(admin, loc)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "rejected", st["status"])
	require.Equal(t, "not_authorized", st["reason"])
	require.NotEmpty(t, st["message"])
	require.NotContains(t, st, "role", "role and user_status only when completed")
	var role int
	require.NoError(t, db.Raw(`SELECT role_id FROM user_roles WHERE user_id = ?`, target).Row().Scan(&role))
	require.Equal(t, 2, role, "still instructor")

	// A run that ended any other way reads failed, with the user as they are now
	// (it may have failed after its change committed, so it claims nothing).
	loc, reqID = patch(admin, "student")
	f.flows.Fail(identityflow.RoleChangeWorkflowID(reqID.String()))
	code, st = read(admin, loc)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "failed", st["status"])
	require.Equal(t, "workflow_failed", st["reason"])
	require.Equal(t, "instructor", st["role"], "the user's current role")
	require.Equal(t, "active", st["user_status"])
	require.NotContains(t, st["message"], "Nothing was changed")
}

// The verification link starts the activation and answers 202 at once: while
// the run is held login answers 401, a second click joins (202 again), and
// once it runs login succeeds.
func TestRoutes_VerifyAnswers202WithoutWaiting(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	f := newRoutes(t, env, &infra.Dependencies{DB: db, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB})
	f.flows.Hold(identityflow.ActivateWorkflowName)
	const email = "held.user@example.com"
	require.Equal(t, http.StatusAccepted, f.do("POST", "/api/v1/auth/register", "", `{"email":"`+email+`"}`).Code)
	link := f.lastLink(t)
	confirm := `{"token":"` + link.Token + `","password":"long enough pw","full_name":"Held User"}`
	login := `{"email":"` + email + `","password":"long enough pw"}`

	for range 2 {
		w := f.do("POST", "/api/v1/auth/verify-email/confirm", "", confirm)
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		require.Equal(t, "activating", body(t, w)["status"])
		require.Empty(t, w.Header().Get("Location"))
		require.Equal(t, http.StatusUnauthorized, f.do("POST", "/api/v1/auth/login", "", login).Code, "401 until the activation commits")
	}

	var uid uuid.UUID
	require.NoError(t, db.Raw(`SELECT id FROM users WHERE email = ?`, email).Row().Scan(&uid))
	require.NoError(t, f.flows.Release(identityflow.ActivateWorkflowID(uid)))
	require.Equal(t, http.StatusOK, f.do("POST", "/api/v1/auth/login", "", login).Code)
	require.Len(t, f.flows.Events(), 1, "the second click joined: one activation")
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

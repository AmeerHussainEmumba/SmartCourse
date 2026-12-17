//go:build e2e

package e2e_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// TestE2E_RedisFlush_EntriesComeBackThroughIdentityOnly runs the redesign's
// authorization model across the real binaries (sequence doc, flow 2): every
// API reads the caller's role and status from the auth Redis on every request,
// and only identity writes those entries (at login and refresh).
//
// Steps and assertions:
//  1. A promotion deletes the user's entry: the token issued before it is
//     refused (401 auth_entry_missing); after a refresh, identity writes the
//     entry with the new role and the course write succeeds (201).
//  2. Redis is flushed (a restart that lost its data). The same token is refused
//     on a course write with 401 auth_entry_missing and a Retry-After header,
//     never a 5xx and never let through.
//  3. A refresh (no new login) writes the entries again; the new access token
//     writes (201).
//  4. Revocation holds across a flush: the instructor is demoted, Redis is
//     flushed, the user refreshes: the new token is refused on the instructor
//     route (403), because identity wrote the entry from Postgres.
func TestE2E_RedisFlush_EntriesComeBackThroughIdentityOnly(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	ctx := context.Background()

	createCourse := func(token string) (int, string, string) {
		t.Helper()
		slug := "flush-" + uuid.NewString()[:12]
		code, raw, err := harness.Do("POST", s.CourseURL+"/api/v1/courses", token, map[string]any{"title": "Flush " + slug, "slug": slug})
		if err != nil {
			t.Fatalf("create course: %v", err)
		}
		return code, string(raw), ""
	}
	setRole := func(userID, role string) {
		t.Helper()
		code, raw, err := harness.Do("PATCH", s.IdentityURL+"/api/v1/admin/users/"+userID+"/role", s.AdminToken(t), map[string]any{"role": role, "status": "active"})
		if err != nil || code != http.StatusOK {
			t.Fatalf("set role %s: HTTP %d %s (err %v)", role, code, raw, err)
		}
	}
	refresh := func(refreshToken string) (access, next string) {
		t.Helper()
		code, raw, err := harness.Do("POST", s.IdentityURL+"/api/v1/auth/refresh", "", map[string]string{"refresh_token": refreshToken})
		if err != nil || code != http.StatusOK {
			t.Fatalf("refresh: HTTP %d %s (err %v)", code, raw, err)
		}
		var r struct {
			AccessToken  string `json:"access_token"`
			RefreshToken string `json:"refresh_token"`
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			t.Fatalf("decode refresh: %v", err)
		}
		return r.AccessToken, r.RefreshToken
	}

	// 1. The role counts on the next request, with the pre-promotion token.
	u := s.NewStudent(t)
	if code, body, _ := createCourse(u.Token); code != http.StatusForbidden {
		t.Fatalf("a student creates a course: want 403, got %d %s", code, body)
	}
	setRole(u.ID.String(), "instructor")
	if code, body, _ := createCourse(u.Token); code != http.StatusUnauthorized || !strings.Contains(body, "auth_entry_missing") {
		t.Fatalf("after the promotion, the old token: want 401 auth_entry_missing, got %d %s", code, body)
	}
	promoted, nextRefresh := refresh(u.RefreshToken)
	u.Token, u.RefreshToken = promoted, nextRefresh
	if code, body, _ := createCourse(u.Token); code != http.StatusCreated {
		t.Fatalf("after the promotion and a refresh: want 201, got %d %s", code, body)
	}

	// 2. A flush: refused cleanly, with a Retry-After.
	if err := s.Env.RDB.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	r, err := harness.DoFull("POST", s.CourseURL+"/api/v1/courses", u.Token, map[string]any{"title": "x", "slug": "flush-x-" + uuid.NewString()[:8]}, nil)
	if err != nil || r.Status != http.StatusUnauthorized || r.ErrorCode() != "auth_entry_missing" || r.Header.Get("Retry-After") == "" {
		t.Fatalf("after a flush: want 401 auth_entry_missing with Retry-After, got %+v (err %v)", r, err)
	}

	// 3. A refresh writes the entries again.
	access, next := refresh(u.RefreshToken)
	if code, body, _ := createCourse(access); code != http.StatusCreated {
		t.Fatalf("after the refresh: want 201, got %d %s", code, body)
	}

	// 4. Demoted, flushed, refreshed: the entry identity writes says student.
	setRole(u.ID.String(), "student")
	if err := s.Env.RDB.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	access, _ = refresh(next)
	if code, body, _ := createCourse(access); code != http.StatusForbidden {
		t.Fatalf("a demoted user's refreshed token: want 403, got %d %s", code, body)
	}
}

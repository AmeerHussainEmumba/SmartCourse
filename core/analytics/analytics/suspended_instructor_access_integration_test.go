//go:build integration

package analytics_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
)

// Security finding S-07 (formerly an accepted limitation): a suspended
// instructor's already-issued access token kept reading analytics of their own
// courses until it expired. Every route now reads the user entry on each
// request, so the suspension (identity rewrites the entry's status) refuses
// the same token at once (401).
func TestSuspendedInstructor_LosesOwnCourseAnalyticsAtOnce(t *testing.T) {
	s := newSecEnv(t)
	course, owner := uuid.New(), uuid.New()
	feed(t, s.env, ev(1, "course.course_published", map[string]any{"course_id": course, "instructor_id": owner}))
	tok := tokenFor(t, s.env.RDB, owner, "instructor")
	p := courseRoutes(course)[0]
	if rec := s.get(p, tok); rec.Code != 200 {
		t.Fatalf("precondition: owner should read 200, got %d", rec.Code)
	}

	setUserEntry(t, s.env.RDB, tok, "instructor", "suspended")
	if rec := s.get(p, tok); rec.Code != 401 {
		t.Fatalf("suspended instructor's token: want 401, got %d %s", rec.Code, rec.Body.String())
	}

	// Reinstated: the same token reads again.
	setUserEntry(t, s.env.RDB, tok, "instructor", auth.StatusActive)
	if rec := s.get(p, tok); rec.Code != 200 {
		t.Fatalf("reinstated instructor: want 200, got %d", rec.Code)
	}

	// An expired token of the same instructor is refused regardless.
	cfg := authtest.JWT()
	cfg.AccessTokenTTL = -time.Minute
	expired, _, err := auth.IssueAccessToken(cfg, owner, uuid.New(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if rec := s.get(p, expired); rec.Code != 401 {
		t.Fatalf("an expired token must be refused, got %d", rec.Code)
	}
}

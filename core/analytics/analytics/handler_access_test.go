//go:build integration

// Adversarial security tests for the analytics routes (security tester, Week 3).
// TestBugrepro_* fail today and reproduce a finding in
// docs/plans/week-3-findings-security.md; TestAdversarial_* passed when
// written (attack HELD). Run:
//
//	cd core/analytics && go test -tags='integration bugrepro' -run 'Bugrepro|Adversarial' ./analytics/
package analytics_test

import (
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/analytics"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
)

// HELD (was S-06): GET /analytics/issues returns dead-letter summaries (event
// types, consumers, ages). A demoted admin's already-issued token must not keep
// reading them: every request reads the user entry identity rewrote on the
// demotion, so the role check refuses at once (403).
func TestAdversarial_AnalyticsIssues_DemotedAdminTokenRefused(t *testing.T) {
	fe := &fakeFailedEvents{sum: &analytics.FailedEventsSummary{Total: 1, Unresolved: 1, ByEventType: map[string]int64{"x": 1}}}
	s := issuesEnv(t, fe, nil)
	tok := s.token("admin")
	setUserEntry(t, s.env.RDB, tok, "student", auth.StatusActive)
	if rec := s.get(issuesPath, tok); rec.Code != 403 {
		t.Fatalf("demoted admin token on /analytics/issues: want 403, got %d %s", rec.Code, rec.Body.String())
	}
}

// HELD: popular-courses and path parameters survive hostile input without a 5xx
// and the limit is bounded.
func TestAdversarial_Analytics_ParameterAbuse(t *testing.T) {
	s := newSecEnv(t)
	tok := s.token("student")
	for _, q := range []string{"limit=0", "limit=-1", "limit=abc", "limit=99999999999999999999", "limit=1000000", "limit=5&limit=500", "limit[]=1", "limit=%00", "limit=1e2", "limit=%20"} {
		rec := s.get("/api/v1/analytics/popular-courses?"+q, tok)
		if rec.Code >= 500 {
			t.Errorf("popular-courses?%s: %d %s", q, rec.Code, rec.Body.String())
		}
	}
	for _, id := range []string{"%00", "..%2f..", "nope", "00000000-0000-0000-0000-000000000000", url.PathEscape(strings.Repeat("9", 3000))} {
		for _, suffix := range []string{"", "/daily-enrollments"} {
			rec := s.get("/api/v1/analytics/courses/"+id+suffix, tok)
			if rec.Code >= 500 {
				t.Errorf("course %q%s: %d", id, suffix, rec.Code)
			}
		}
	}
	// A student with no enrolment learns nothing about whether a course exists.
	a := s.get("/api/v1/analytics/courses/"+uuid.NewString(), tok)
	b := s.get("/api/v1/analytics/courses/"+uuid.NewString(), tok)
	if a.Code != 404 || a.Body.String() != b.Body.String() {
		t.Errorf("student probe: %d vs %d", a.Code, b.Code)
	}
}

// HELD: a withdrawn student loses per-course analytics; an active one has it.
func TestAdversarial_Analytics_WithdrawnStudentLosesAccess(t *testing.T) {
	s := newSecEnv(t)
	course, student, enr := uuid.New(), uuid.New(), uuid.New()
	feed(t, s.env, ev(1, "course.course_published", map[string]any{"course_id": course, "instructor_id": uuid.New()}))
	feed(t, s.env, ev(2, "enrollment.student_enrolled", map[string]any{"course_id": course, "student_id": student, "enrollment_id": enr}))
	tok := tokenFor(t, s.env.RDB, student, "student")
	p := courseRoutes(course)[0]
	if rec := s.get(p, tok); rec.Code != 200 {
		t.Fatalf("enrolled student: %d (precondition)", rec.Code)
	}
	feed(t, s.env, ev(3, "enrollment.student_withdrawn", map[string]any{"course_id": course, "student_id": student, "enrollment_id": enr}))
	if rec := s.get(p, tok); rec.Code != 404 {
		t.Errorf("withdrawn student: %d, want 404", rec.Code)
	}
}

package main

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type harness struct {
	f      *fake
	cfg    config
	logs   *bytes.Buffer
	out    *bytes.Buffer
	sleeps []time.Duration
}

func newHarness(t *testing.T) *harness {
	f := newFake(t)
	return &harness{f: f, logs: &bytes.Buffer{}, out: &bytes.Buffer{}, cfg: config{
		IdentityURL: f.identity.URL, CourseURL: f.course.URL, AnalyticsURL: f.analytics.URL, MailpitURL: f.mailpit.URL,
		AdminEmail: testAdminEmail, AdminPassword: testAdminPW,
		ReadyWait: 100 * time.Millisecond, PublishTimeout: time.Minute, PublishPoll: time.Millisecond,
		PublishStartTries: 3, PublishRetryStep: time.Millisecond,
	}}
}

// run does one seed run with sleeping replaced by a recorder.
func (h *harness) run(t *testing.T) int {
	t.Helper()
	h.logs.Reset()
	h.out.Reset()
	s := newSeeder(h.cfg, slog.New(slog.NewTextHandler(h.logs, nil)), h.out)
	for _, c := range []*client{s.identity, s.course, s.analytic} {
		c.sleep = func(ctx context.Context, d time.Duration) error { h.sleeps = append(h.sleeps, d); return ctx.Err() }
	}
	return s.run(context.Background())
}

func (h *harness) roles() map[string]string {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	m := map[string]string{}
	for e, u := range h.f.users {
		m[e] = u.role
	}
	return m
}

func (h *harness) state(slug string) string {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if c := h.f.courses[slug]; c != nil {
		return c.state()
	}
	return "(absent)"
}

func (h *harness) totals() (users, courses, enrollments, done int) {
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	for _, e := range h.f.enrollments {
		done += len(e.done)
	}
	return len(h.f.users), len(h.f.courses), len(h.f.enrollments), done
}

func TestRun_BuildsTheWholeDatasetOverHTTP(t *testing.T) {
	h := newHarness(t)
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\nlogs: %s", code, h.logs)
	}
	roles := h.roles()
	for _, n := range instructorNames {
		if roles[instructorEmail(n)] != "instructor" {
			t.Errorf("%s role = %q, want instructor (promoted through the admin endpoint)", n, roles[instructorEmail(n)])
		}
	}
	if roles["student12@smartcourse.dev"] != "student" || roles[testAdminEmail] != "admin" {
		t.Errorf("roles: %v", roles)
	}
	want := map[string]string{
		"introduction-to-go": "live", "advanced-postgresql": "live", "distributed-systems-essentials": "live",
		"security-fundamentals": "live", "kubernetes-in-production": "draft", "legacy-shell-scripting": "archived",
	}
	for slug, st := range want {
		if got := h.state(slug); got != st {
			t.Errorf("course %s state = %s, want %s", slug, got, st)
		}
	}
	users, courses, enrollments, done := h.totals()
	// admin + 3 instructors + 12 students; 6 enrollments (3+2+1); completions:
	// Go 5 (finished) + 2 (40%), PostgreSQL 1 (50%), Security 1 (finished).
	if users != 16 || courses != 6 || enrollments != 6 || done != 9 {
		t.Errorf("users=%d courses=%d enrollments=%d completions=%d, want 16/6/6/9", users, courses, enrollments, done)
	}
	for _, want := range []string{seedPassword, "student1@smartcourse.dev", "irfan-instructor@smartcourse.dev"} {
		if !strings.Contains(h.out.String(), want) {
			t.Errorf("summary lacks %q:\n%s", want, h.out)
		}
	}
}

func TestRun_NeverLogsOrPrintsSecrets(t *testing.T) {
	h := newHarness(t)
	h.run(t)
	all := h.logs.String() + h.out.String()
	for _, secret := range []string{testAdminPW, "tok-"} {
		if strings.Contains(all, secret) {
			t.Errorf("output contains %q", secret)
		}
	}
}

func TestRun_SecondRunCreatesNothing(t *testing.T) {
	h := newHarness(t)
	if code := h.run(t); code != 0 {
		t.Fatalf("first run exit %d\n%s", code, h.logs)
	}
	u1, c1, e1, d1 := h.totals()
	h.f.mu.Lock()
	h.f.counts = map[string]int{}
	h.f.mu.Unlock()

	if code := h.run(t); code != 0 {
		t.Fatalf("second run exit %d\n%s", code, h.logs)
	}
	u2, c2, e2, d2 := h.totals()
	if u1 != u2 || c1 != c2 || e1 != e2 || d1 != d2 {
		t.Errorf("second run changed the data: %d/%d/%d/%d -> %d/%d/%d/%d", u1, c1, e1, d1, u2, c2, e2, d2)
	}
	if n := h.f.counts["POST /api/v1/auth/register"]; n != 0 {
		t.Errorf("second run registered %d users, want 0", n)
	}
	// The published courses are found in the catalogue; the draft and the
	// archived one are created again with the same Idempotency-Key, which
	// replays the first run's course.
	if n := h.f.counts["POST /api/v1/courses"]; n != 2 {
		t.Errorf("second run sent %d course creates, want 2 (the draft and the archived course, replayed by their key)", n)
	}
	completes := 0
	for k, n := range h.f.counts {
		if strings.HasSuffix(k, "/complete") {
			completes += n
		}
	}
	if completes != 0 {
		t.Errorf("second run sent %d lesson completions, want 0 (the progress already lists them)", completes)
	}
	if !strings.Contains(h.out.String(), "0 created, 15 already existed") {
		t.Errorf("summary does not report the no-op:\n%s", h.out)
	}
}

func TestRun_TopsUpAPartialDataset(t *testing.T) {
	h := newHarness(t)
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d", code)
	}
	// A completion lost between runs is sent again; nothing else is duplicated.
	h.f.mu.Lock()
	var lost string
	for k := range h.f.enrollments[0].done {
		lost = k
		break
	}
	delete(h.f.enrollments[0].done, lost)
	h.f.mu.Unlock()
	if code := h.run(t); code != 0 {
		t.Fatalf("second run exit %d\n%s", code, h.logs)
	}
	if _, c, e, d := h.totals(); c != 6 || e != 6 || d != 9 {
		t.Errorf("courses=%d enrollments=%d completions=%d, want 6/6/9", c, e, d)
	}
}

// A run that created a course but could not publish it leaves a draft; the next
// run gets the same course back (same Idempotency-Key), does not add its content
// twice, and publishes it.
func TestRun_NextRunPublishesWhatAnEarlierRunLeftAsADraft(t *testing.T) {
	h := newHarness(t)
	h.f.publish503 = true
	if code := h.run(t); code != 2 {
		t.Fatalf("first run exit %d, want 2\n%s", code, h.logs)
	}
	h.f.publish503 = false
	if code := h.run(t); code != 0 {
		t.Fatalf("second run exit %d\n%s", code, h.logs)
	}
	if got := h.state("introduction-to-go"); got != "live" {
		t.Errorf("state = %s, want live", got)
	}
	h.f.mu.Lock()
	lessons := 0
	for _, m := range h.f.courses["introduction-to-go"].modules {
		lessons += len(m)
	}
	h.f.mu.Unlock()
	if lessons != 5 {
		t.Errorf("introduction-to-go has %d lessons, want 5 (content added once)", lessons)
	}
	if _, c, e, d := h.totals(); c != 6 || e != 6 || d != 9 {
		t.Errorf("courses=%d enrollments=%d completions=%d, want 6/6/9", c, e, d)
	}
}

func TestRun_WaitsForThePublishWorkflowToBeReady(t *testing.T) {
	h := newHarness(t)
	h.f.pendingPolls = 3
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\n%s", code, h.logs)
	}
	if got := h.state("introduction-to-go"); got != "live" {
		t.Errorf("state = %s", got)
	}
	if _, _, e, _ := h.totals(); e != 6 {
		t.Errorf("enrollments = %d: students were enrolled before the course was ready", e)
	}
}

// A publish start that finds a publish already running (409 publish_running,
// the code course-api answers) waits for that run instead of failing.
func TestRun_PublishAlreadyRunningWaitsForIt(t *testing.T) {
	h := newHarness(t)
	h.f.publishRunning = true
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\n%s", code, h.logs)
	}
	if got := h.state("introduction-to-go"); got != "live" {
		t.Errorf("state = %s", got)
	}
}

func TestRun_DependencyDownFailsClearly(t *testing.T) {
	h := newHarness(t)
	h.f.course.Close()
	if code := h.run(t); code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	if !strings.Contains(h.logs.String(), "course-api") || !strings.Contains(h.logs.String(), "did not become ready") {
		t.Errorf("message does not name the dependency:\n%s", h.logs)
	}
	if n := h.f.counts["POST /api/v1/auth/login"]; n != 0 {
		t.Errorf("seeded while a dependency was down (%d logins)", n)
	}
}

func TestRun_AnalyticsDownAlsoFails(t *testing.T) {
	h := newHarness(t)
	h.f.analytics.Close()
	if code := h.run(t); code != 1 || !strings.Contains(h.logs.String(), "analytics-api") {
		t.Fatalf("exit %d, logs %s", code, h.logs)
	}
}

func TestRun_WrongAdminCredentialsPointToIdentityAdmin(t *testing.T) {
	h := newHarness(t)
	h.cfg.AdminPassword = "nope-nope-nope"
	if code := h.run(t); code != 1 || !strings.Contains(h.logs.String(), "identity-admin") {
		t.Fatalf("exit %d, logs %s", code, h.logs)
	}
	if strings.Contains(h.logs.String(), "nope-nope-nope") {
		t.Error("the admin password was logged")
	}
}

func TestRun_PublishingUnavailableStillCreatesTheRest(t *testing.T) {
	h := newHarness(t)
	h.f.publish503 = true
	if code := h.run(t); code != 2 {
		t.Fatalf("exit %d, want 2 (partial)\n%s", code, h.logs)
	}
	if got := h.state("kubernetes-in-production"); got != "draft" {
		t.Errorf("the draft course was not created (state %s)", got)
	}
	if got := h.state("distributed-systems-essentials"); got != "(absent)" {
		t.Errorf("a course that needs publishing was created anyway (state %s)", got)
	}
	if _, _, e, _ := h.totals(); e != 0 {
		t.Errorf("enrollments = %d, want 0", e)
	}
	for _, want := range []string{"WARNING", "make dev-workflow", "Introduction to Go"} {
		if !strings.Contains(h.out.String(), want) {
			t.Errorf("summary lacks %q:\n%s", want, h.out)
		}
	}
}

func TestRun_SkipPublishIsExplicitAndExitsZero(t *testing.T) {
	h := newHarness(t)
	h.cfg.SkipPublish = true
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\n%s", code, h.logs)
	}
	if h.state("kubernetes-in-production") != "draft" || h.state("introduction-to-go") != "(absent)" {
		t.Error("only the draft course should exist")
	}
	if !strings.Contains(h.out.String(), "SEED_SKIP_PUBLISH=1") {
		t.Errorf("summary does not say publishing was skipped:\n%s", h.out)
	}
}

func TestRun_PublishTimeoutIsReportedAsUnavailable(t *testing.T) {
	h := newHarness(t)
	h.f.pendingPolls = 1 << 30
	h.cfg.PublishTimeout = 20 * time.Millisecond
	if code := h.run(t); code != 2 {
		t.Fatalf("exit %d, want 2\n%s", code, h.logs)
	}
}

func TestRun_RateLimitedRegistrationWaitsAndRetries(t *testing.T) {
	h := newHarness(t)
	h.f.registerLimits = 2
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\n%s", code, h.logs)
	}
	long := 0
	for _, d := range h.sleeps {
		if d == 20*time.Second {
			long++
		}
	}
	if long != 2 {
		t.Errorf("waited %d times for the rate limit, want 2 (sleeps %v)", long, h.sleeps)
	}
	if users, _, _, _ := h.totals(); users != 16 {
		t.Errorf("users = %d after the retries, want 16", users)
	}
}

func TestRun_EveryRequestClaimsItsOwnClientAddress(t *testing.T) {
	h := newHarness(t)
	h.run(t) // fake.note fails the test when an X-Forwarded-For repeats
	if h.f.seenXFF == 0 {
		t.Error("no X-Forwarded-For header was sent")
	}
}

func TestClient_GivesUpAfterTheRetryBudget(t *testing.T) {
	h := newHarness(t)
	h.f.registerLimits = 1000
	s := newSeeder(h.cfg, slog.New(slog.NewTextHandler(h.logs, nil)), h.out)
	s.identity.sleep = func(context.Context, time.Duration) error { return nil }
	err := s.identity.do(context.Background(), "POST", "/api/v1/auth/register", "", map[string]string{"email": "a@b.c"}, nil)
	if statusOf(err) != 429 {
		t.Fatalf("err = %v, want a 429", err)
	}
}

func TestCheckTargets(t *testing.T) {
	cases := []struct {
		name  string
		urls  [3]string
		allow bool
		ok    bool
	}{
		{"dev defaults", [3]string{"http://localhost:8090", "http://localhost:8091", "http://localhost:8092"}, false, true},
		{"127.0.0.1 and ::1", [3]string{"http://127.0.0.1:1", "http://[::1]:2", "http://127.9.9.9:3"}, false, true},
		{"a real host", [3]string{"https://smartcourse.example.com", "http://localhost:8091", "http://localhost:8092"}, false, false},
		{"a private LAN address is not loopback", [3]string{"http://localhost:1", "http://10.0.0.5:8091", "http://localhost:3"}, false, false},
		{"a host that only starts with localhost", [3]string{"http://localhost.evil.test", "http://localhost:2", "http://localhost:3"}, false, false},
		{"allowed explicitly", [3]string{"https://staging.example.com", "https://staging.example.com", "https://staging.example.com"}, true, true},
		{"not a URL", [3]string{"localhost:8090", "http://localhost:2", "http://localhost:3"}, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkTargets(config{IdentityURL: tc.urls[0], CourseURL: tc.urls[1], AnalyticsURL: tc.urls[2], Allow: tc.allow})
			if (err == nil) != tc.ok {
				t.Errorf("checkTargets = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

func TestLoadConfig_Defaults(t *testing.T) {
	cfg := loadConfig(func(string) string { return "" })
	if cfg.IdentityURL != "http://localhost:8090" || cfg.CourseURL != "http://localhost:8091" || cfg.AnalyticsURL != "http://localhost:8092" {
		t.Errorf("urls: %+v", cfg)
	}
	if cfg.AdminEmail != "admin@smartcourse.local" || cfg.Allow || cfg.SkipPublish {
		t.Errorf("config: %+v", cfg)
	}
	env := map[string]string{"SEED_ALLOW": "1", "IDENTITY_URL": "http://h:1/", "SEED_ADMIN_EMAIL": "x@y.z"}
	cfg = loadConfig(func(k string) string { return env[k] })
	if !cfg.Allow || cfg.IdentityURL != "http://h:1" || cfg.AdminEmail != "x@y.z" {
		t.Errorf("config: %+v", cfg)
	}
}

// POST /enrollments answers 202 at once: the seed sends it once per key and
// polls the status read (Location) through pending until it is decided, and
// never sends a second key. A rerun sends the same key, gets the same id and
// reads the enrollment at once.
func TestRun_PollsTheEnrollmentStatusRead(t *testing.T) {
	h := newHarness(t)
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\nlogs: %s", code, h.logs)
	}
	h.f.mu.Lock()
	if len(h.f.enrollKeys) != 6 {
		t.Errorf("%d enrollment keys used, want 6 (one per planned enrollment)", len(h.f.enrollKeys))
	}
	for k, ks := range h.f.enrollKeys {
		if !ks.decided || ks.posts != 1 || ks.reads != enrollPendingPolls+1 || ks.reason != "" {
			t.Errorf("key %s: %d posts, %d reads, decided %v %q; want 1 post and %d reads (polled through pending)",
				k, ks.posts, ks.reads, ks.decided, ks.reason, enrollPendingPolls+1)
		}
	}
	h.f.mu.Unlock()

	if code := h.run(t); code != 0 {
		t.Fatalf("second run exit %d\n%s", code, h.logs)
	}
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if len(h.f.enrollKeys) != 6 {
		t.Errorf("second run used %d keys, want the same 6", len(h.f.enrollKeys))
	}
	for k, ks := range h.f.enrollKeys {
		if ks.posts != 2 || ks.reads != enrollPendingPolls+1 {
			t.Errorf("key %s: %d posts, %d request reads; want 2 posts and no new request read (the row answers)", k, ks.posts, ks.reads)
		}
	}
}

// An enrollment made under another key (an older seed, by hand) comes back
// rejected already_enrolled through the status read: the seed finds it in the
// student's list and carries on.
func TestRun_AlreadyEnrolledUnderAnotherKeyIsFoundInTheList(t *testing.T) {
	h := newHarness(t)
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\nlogs: %s", code, h.logs)
	}
	h.f.mu.Lock()
	h.f.enrollKeys = map[string]*enrollKeyState{} // the keys are gone: new ids
	h.f.mu.Unlock()
	if code := h.run(t); code != 0 {
		t.Fatalf("second run exit %d\n%s", code, h.logs)
	}
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	if len(h.f.enrollKeys) != 6 {
		t.Errorf("second run used %d keys, want 6", len(h.f.enrollKeys))
	}
	for k, ks := range h.f.enrollKeys {
		if ks.reason != "already_enrolled" {
			t.Errorf("key %s: reason %q, want already_enrolled", k, ks.reason)
		}
	}
	if len(h.f.enrollments) != 6 {
		t.Errorf("enrollments = %d, want 6 (nothing duplicated)", len(h.f.enrollments))
	}
}

// The last lesson answers 202 completing and its completion workflow commits
// later: the seed polls the progress until course_completed.
func TestRun_PollsTheProgressUntilTheCourseIsCompleted(t *testing.T) {
	h := newHarness(t)
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\nlogs: %s", code, h.logs)
	}
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	completed := 0
	for _, e := range h.f.enrollments {
		if e.completing != "" {
			t.Errorf("enrollment %s: the seed moved on while %s was completing", e.id, e.completing)
		}
		if e.completed {
			completed++
		}
	}
	if completed == 0 {
		t.Error("no enrollment completed its course; the dataset plans one")
	}
}

// The verification confirm answers 202 activating; login answers 401 until the
// activation commits, and the seed retries it.
func TestRun_LogsInOnceTheActivationCommits(t *testing.T) {
	h := newHarness(t)
	h.f.activationLogins = 2
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\nlogs: %s", code, h.logs)
	}
	if users, _, _, _ := h.totals(); users != 16 {
		t.Errorf("users = %d, want 16", users)
	}
}

// A role change answers 202 with Location, the role change's status read: the
// seed polls it until completed. A rerun finds the role in place (no PATCH).
func TestRun_PollsTheRoleChange(t *testing.T) {
	h := newHarness(t)
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\nlogs: %s", code, h.logs)
	}
	h.f.mu.Lock()
	if len(h.f.roleChanges) != len(instructorNames) {
		t.Errorf("%d role changes, want %d (one per instructor)", len(h.f.roleChanges), len(instructorNames))
	}
	for id, rc := range h.f.roleChanges {
		if rc.state != "completed" || rc.reads != roleChangePendingPolls+1 {
			t.Errorf("role change %s: %s after %d reads, want completed after %d", id, rc.state, rc.reads, roleChangePendingPolls+1)
		}
	}
	h.f.counts = map[string]int{}
	h.f.mu.Unlock()
	if code := h.run(t); code != 0 {
		t.Fatalf("second run exit %d\n%s", code, h.logs)
	}
	h.f.mu.Lock()
	defer h.f.mu.Unlock()
	for k, n := range h.f.counts {
		if strings.HasSuffix(k, "/role") {
			t.Errorf("second run sent %d %s", n, k)
		}
	}
}

// A role change the deciding step refuses fails the run with its reason.
func TestRun_ARejectedRoleChangeFails(t *testing.T) {
	h := newHarness(t)
	h.f.rejectRoleChanges = true
	if code := h.run(t); code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	if !strings.Contains(h.logs.String(), "not_authorized") {
		t.Errorf("logs lack the reason:\n%s", h.logs)
	}
}

// The last lesson waits for the completion workflow and can answer 503: the
// seed retries it.
func TestRun_RetriesALessonCompletionThatAnswers503(t *testing.T) {
	h := newHarness(t)
	h.f.complete503 = 2
	if code := h.run(t); code != 0 {
		t.Fatalf("exit %d\nlogs: %s", code, h.logs)
	}
	if _, _, _, d := h.totals(); d != 9 {
		t.Errorf("completions = %d, want 9", d)
	}
}

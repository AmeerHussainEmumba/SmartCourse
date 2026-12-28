package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"time"
)

// errPublishUnavailable means the publish workflow cannot run (Temporal or the
// publishing worker is down): the start call kept answering 503, or the
// version never left `publishing`. The seed carries on with the data that does
// not need it and exits non-zero at the end.
var errPublishUnavailable = errors.New("publishing is unavailable (needs Temporal and orchestrator-worker: `make dev-workflow`)")

type account struct {
	name, email, role string
	id, token         string
}

type authResponse struct {
	AccessToken string `json:"access_token"`
}

type meResponse struct {
	ID   string `json:"id"`
	Role string `json:"role"`
}

// seeder drives the public HTTP APIs; it imports no service code.
type seeder struct {
	cfg      config
	logger   *slog.Logger
	out      io.Writer
	identity *client
	course   *client
	analytic *client

	admin       account
	instructors []account
	students    []account

	// publishDown is set when publishing proved unavailable (or was skipped on
	// request): published courses are then not created at all, and the run says so.
	publishDown bool
	pubSkipped  []string
	// categories maps a category name to its id (GET /categories).
	categories map[string]string

	usersCreated, usersExisting     int
	coursesCreated, coursesExisting int
	modulesCreated, lessonsCreated  int
	enrollmentsDone, lessonsMarked  int
	publishedCount, archivedCount   int
	draftCount                      int
}

func newSeeder(cfg config, logger *slog.Logger, out io.Writer) *seeder {
	return &seeder{
		cfg: cfg, logger: logger, out: out,
		identity: newClient(cfg.IdentityURL, logger),
		course:   newClient(cfg.CourseURL, logger),
		analytic: newClient(cfg.AnalyticsURL, logger),
	}
}

// run executes the whole flow and returns the process exit code: 0 done, 1
// failure (a dependency is down, a call was refused), 2 done but the publish
// workflow was unavailable so the published courses are missing.
func (s *seeder) run(ctx context.Context) int {
	if err := s.waitReady(ctx); err != nil {
		s.logger.Error("a dependency is not ready", slog.Any("error", err))
		return 1
	}
	if err := s.seed(ctx); err != nil {
		s.logger.Error("seed failed", slog.Any("error", err))
		return 1
	}
	s.summary()
	if len(s.pubSkipped) > 0 && !s.cfg.SkipPublish {
		return 2
	}
	return 0
}

func (s *seeder) waitReady(ctx context.Context) error {
	for _, d := range []struct {
		name string
		c    *client
	}{{"identity-api", s.identity}, {"course-api", s.course}, {"analytics-api", s.analytic}} {
		if err := d.c.ready(ctx, s.cfg.ReadyWait); err != nil {
			return fmt.Errorf("%s at %s did not become ready within %s (is the stack up? `make dev-core`): %w",
				d.name, d.c.base, s.cfg.ReadyWait, err)
		}
		s.logger.Info("service ready", slog.String("service", d.name))
	}
	return nil
}

func (s *seeder) seed(ctx context.Context) error {
	admin, err := s.login(ctx, s.cfg.AdminEmail, s.cfg.AdminPassword)
	if err != nil {
		if statusOf(err) == http.StatusUnauthorized {
			return fmt.Errorf("cannot log in as the admin %s: create it first with identity-admin (`make seed` does), "+
				"or set SEED_ADMIN_EMAIL and SEED_ADMIN_PASSWORD to an existing admin", s.cfg.AdminEmail)
		}
		return fmt.Errorf("admin login: %w", err)
	}
	if admin.role != "admin" {
		return fmt.Errorf("%s logged in but is a %s, not an admin: promotion would fail", s.cfg.AdminEmail, admin.role)
	}
	s.admin = admin
	s.logger.Info("logged in as the admin", slog.String("email", admin.email))

	for _, n := range instructorNames {
		a, err := s.ensureUser(ctx, n, instructorEmail(n), roleInstructor)
		if err != nil {
			return fmt.Errorf("instructor %s: %w", n, err)
		}
		s.instructors = append(s.instructors, a)
	}
	for i := 0; i < studentCount; i++ {
		a, err := s.ensureUser(ctx, studentName(i), studentEmail(i), roleStudent)
		if err != nil {
			return fmt.Errorf("student %d: %w", i+1, err)
		}
		s.students = append(s.students, a)
	}
	s.logger.Info("accounts ready", slog.Int("instructors", len(s.instructors)), slog.Int("students", len(s.students)))

	if s.cfg.SkipPublish {
		s.publishDown = true
		s.logger.Warn("SEED_SKIP_PUBLISH=1: published and archived courses, and enrollments, are skipped")
	}
	for _, spec := range dataset {
		if err := s.ensureCourse(ctx, spec); err != nil {
			return fmt.Errorf("course %q: %w", spec.title, err)
		}
	}
	return nil
}

func (s *seeder) login(ctx context.Context, email, password string) (account, error) {
	var resp authResponse
	err := s.identity.do(ctx, http.MethodPost, "/api/v1/auth/login", "",
		map[string]string{"email": email, "password": password}, &resp)
	if err != nil {
		return account{}, err
	}
	// The token carries only the user and the session: the id and role come
	// from /me.
	var me meResponse
	if err := s.identity.do(ctx, http.MethodGet, "/api/v1/me", resp.AccessToken, nil, &me); err != nil {
		return account{}, fmt.Errorf("me: %w", err)
	}
	return account{email: email, id: me.ID, token: resp.AccessToken, role: me.Role}, nil
}

// activationWait bounds how long a registered account may stay pending: the
// verification confirm answers 202 activating at once and a workflow activates
// the account a moment later (ADR-0038); login is its status read, so the
// first logins can still be refused.
const activationWait = 60 * time.Second

// loginWhenActive logs in, waiting for a just-registered account to become active.
// A pending account is refused like a wrong password (401) and every refusal
// counts against the login budget, so the retries back off instead of hammering;
// a 429 waits out the budget.
func (s *seeder) loginWhenActive(ctx context.Context, email, password string) (account, error) {
	deadline := time.Now().Add(activationWait)
	pause := statusPoll
	for {
		a, err := s.login(ctx, email, password)
		if err == nil {
			return a, nil
		}
		st := statusOf(err)
		if (st != http.StatusUnauthorized && st != http.StatusTooManyRequests) || time.Now().After(deadline) {
			return account{}, err
		}
		wait := pause
		if st == http.StatusTooManyRequests {
			wait = 5 * time.Second
		}
		select {
		case <-ctx.Done():
			return account{}, ctx.Err()
		case <-time.After(wait):
		}
		if pause < 2*time.Second {
			pause *= 2
		}
	}
}

// ensureUser logs in as the account and registers it first when the login is
// refused (an existing account is thereby detected, not duplicated), then
// promotes it to the wanted role through the admin endpoint and logs in again,
// so the account's role reads back right.
func (s *seeder) ensureUser(ctx context.Context, name, email, role string) (account, error) {
	a, err := s.login(ctx, email, seedPassword)
	switch {
	case err == nil:
		s.usersExisting++
	case statusOf(err) == http.StatusUnauthorized:
		if err := s.identity.do(ctx, http.MethodPost, "/api/v1/auth/register", "",
			map[string]string{"email": email}, nil); err != nil {
			return account{}, fmt.Errorf("register: %w", err)
		}
		token, err := s.verificationToken(ctx, email)
		if err != nil {
			return account{}, fmt.Errorf("verification link: %w", err)
		}
		if err := s.identity.do(ctx, http.MethodPost, "/api/v1/auth/verify-email/confirm", "",
			map[string]string{"token": token, "password": seedPassword, "full_name": name}, nil); err != nil {
			return account{}, fmt.Errorf("verify: %w", err)
		}
		if a, err = s.loginWhenActive(ctx, email, seedPassword); err != nil {
			return account{}, fmt.Errorf("login after register: %w", err)
		}
		s.usersCreated++
	default:
		return account{}, fmt.Errorf("login: %w", err)
	}
	a.name = name
	if a.role != role {
		if err := s.changeRole(ctx, a.id, role); err != nil {
			return account{}, fmt.Errorf("promote to %s: %w", role, err)
		}
		if a, err = s.login(ctx, email, seedPassword); err != nil {
			return account{}, fmt.Errorf("login after promotion: %w", err)
		}
		a.name = name
		if a.role != role {
			return account{}, fmt.Errorf("promotion to %s did not take: role is %s", role, a.role)
		}
	}
	return a, nil
}

// changeRole is PATCH /admin/users/{id}/role as the admin. A change that
// changes nothing answers 200; otherwise it answers 202 with Location, the
// role change's status read (GET /admin/users/{id}/role-changes/{request_id}),
// which the seed polls until it is completed. rejected or failed is an error
// with its reason.
func (s *seeder) changeRole(ctx context.Context, userID, role string) error {
	loc, err := s.identity.doLoc(ctx, http.MethodPatch, "/api/v1/admin/users/"+url.PathEscape(userID)+"/role", s.admin.token, "",
		map[string]string{"role": role, "status": "active"}, nil)
	if err != nil || loc == "" {
		return err
	}
	return s.waitFor(ctx, "the role change of "+userID, func() (bool, error) {
		var st struct {
			Status  string `json:"status"`
			Reason  string `json:"reason"`
			Message string `json:"message"`
		}
		if err := s.identity.do(ctx, http.MethodGet, loc, s.admin.token, nil, &st); err != nil {
			return false, retryable(err)
		}
		switch st.Status {
		case "completed":
			return true, nil
		case "rejected", "failed":
			return false, fmt.Errorf("the role change was %s: %s %s", st.Status, st.Reason, st.Message)
		}
		return false, nil
	})
}

type idResponse struct {
	ID string `json:"id"`
}

type lessonResponse struct {
	LessonKey string `json:"lesson_key"`
}

type moduleOutline struct {
	Lessons []lessonResponse `json:"lessons"`
}

func lessonKeys(mods []moduleOutline) []string {
	var keys []string
	for _, m := range mods {
		for _, l := range m.Lessons {
			keys = append(keys, l.LessonKey)
		}
	}
	return keys
}

// catalogueDetail is the public outline, GET /courses/{slug} (published only).
type catalogueDetail struct {
	ID      string          `json:"id"`
	Modules []moduleOutline `json:"modules"`
}

// ownerView is the owner's view, GET /courses/{id}: the course, its live and
// draft versions.
type ownerView struct {
	Course struct {
		ID       string `json:"id"`
		Slug     string `json:"slug"`
		Archived bool   `json:"archived"`
	} `json:"course"`
	Live *struct {
		Modules []moduleOutline `json:"modules"`
	} `json:"live"`
	Draft *struct {
		Modules []moduleOutline `json:"modules"`
	} `json:"draft"`
}

// loadCategories reads GET /categories once: the dataset names its category,
// course creation needs its id.
func (s *seeder) loadCategories(ctx context.Context) error {
	if s.categories != nil {
		return nil
	}
	var list struct {
		Items []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"items"`
	}
	if err := s.course.do(ctx, http.MethodGet, "/api/v1/categories", "", nil, &list); err != nil {
		return fmt.Errorf("list categories: %w", err)
	}
	s.categories = map[string]string{}
	for _, c := range list.Items {
		s.categories[c.Name] = c.ID
	}
	return nil
}

// courseKey is the Idempotency-Key of a course's creation: fixed per course, so
// a rerun within the key's lifetime (24 h, RFC §15.2) replays the first answer
// (the same course) instead of creating a second one.
func courseKey(spec courseSpec) string { return "seed-course-" + spec.slug }

// enrollKey is the Idempotency-Key of a student's enrollment in a course.
func enrollKey(courseID string) string { return "seed-enroll-" + courseID }

func (s *seeder) ensureCourse(ctx context.Context, spec courseSpec) error {
	owner := s.instructors[spec.instructor]
	needsPublish := spec.state != stateDraft
	if needsPublish && s.publishDown {
		s.pubSkipped = append(s.pubSkipped, spec.title)
		s.logger.Warn("skipping a course that needs publishing", slog.String("course", spec.title))
		return nil
	}

	// A published course is found in the catalogue by its slug (any earlier run).
	if spec.state == statePublished {
		var detail catalogueDetail
		err := s.course.do(ctx, http.MethodGet, "/api/v1/courses/"+url.PathEscape(spec.slug), "", nil, &detail)
		if err == nil {
			s.coursesExisting++
			s.publishedCount++
			return s.enrollWithKeys(ctx, spec, detail.ID, lessonKeys(detail.Modules))
		}
		if statusOf(err) != http.StatusNotFound {
			return fmt.Errorf("read the catalogue: %w", err)
		}
	}

	if err := s.loadCategories(ctx); err != nil {
		return err
	}
	categoryID, ok := s.categories[spec.category]
	if !ok {
		return fmt.Errorf("category %q does not exist (GET /categories); the course migration seeds it", spec.category)
	}
	body := map[string]any{
		"title": spec.title, "description": spec.title + " - seeded course data.",
		"category_id": categoryID, "level": spec.level,
	}
	if spec.limit > 0 {
		body["enrollment_limit"] = spec.limit
	}
	var created struct {
		Course idResponse `json:"course"`
	}
	if err := s.course.doWith(ctx, http.MethodPost, "/api/v1/courses", owner.token, courseKey(spec), body, &created); err != nil {
		return fmt.Errorf("create course: %w", err)
	}
	courseID := created.Course.ID

	// The create may have replayed an earlier run's answer: the owner's view says
	// how far that run got.
	var view ownerView
	if err := s.course.do(ctx, http.MethodGet, "/api/v1/courses/"+url.PathEscape(courseID), owner.token, nil, &view); err != nil {
		return fmt.Errorf("read the course: %w", err)
	}
	built := view.Live != nil || (view.Draft != nil && len(view.Draft.Modules) > 0)
	if built || view.Course.Archived {
		s.coursesExisting++
	} else {
		s.coursesCreated++
		if err := s.addContent(ctx, spec, courseID, owner.token); err != nil {
			return err
		}
	}

	switch {
	case spec.state == stateDraft:
		s.draftCount++
		return nil
	case view.Course.Archived:
		s.archivedCount++
		return nil
	}
	if view.Live == nil {
		if err := s.publish(ctx, courseID, owner.token); err != nil {
			if errors.Is(err, errPublishUnavailable) {
				s.publishDown = true
				s.pubSkipped = append(s.pubSkipped, spec.title+" (created as a draft; the next run publishes it)")
				s.logger.Error("publishing is unavailable; creating only the data that does not need it", slog.String("course", spec.title))
				return nil
			}
			return err
		}
	}
	s.publishedCount++
	if spec.state == stateArchived {
		return s.archive(ctx, courseID, owner.token)
	}
	return s.enroll(ctx, spec, courseID)
}

// addContent adds the spec's modules and lessons to the course's draft.
func (s *seeder) addContent(ctx context.Context, spec courseSpec, courseID, token string) error {
	for i, m := range spec.modules {
		var mod idResponse
		if err := s.course.do(ctx, http.MethodPost, "/api/v1/courses/"+courseID+"/modules", token,
			map[string]any{"title": m.title, "position": i}, &mod); err != nil {
			return fmt.Errorf("add module %q: %w", m.title, err)
		}
		s.modulesCreated++
		for j, l := range m.lessons {
			if err := s.course.do(ctx, http.MethodPost, "/api/v1/modules/"+mod.ID+"/lessons", token, map[string]any{
				"title": l, "position": j, "content_type": "text",
				"content": map[string]any{"body": l + " - seeded lesson content."},
			}, nil); err != nil {
				return fmt.Errorf("add lesson %q: %w", l, err)
			}
			s.lessonsCreated++
		}
	}
	return nil
}

// archive asks to archive the course (202, a workflow) and waits until the
// owner's view reports it archived.
func (s *seeder) archive(ctx context.Context, courseID, token string) error {
	if err := s.course.do(ctx, http.MethodPost, "/api/v1/courses/"+courseID+"/archive", token, nil, nil); err != nil {
		return fmt.Errorf("archive: %w", err)
	}
	deadline := time.Now().Add(s.cfg.PublishTimeout)
	for {
		var view ownerView
		if err := s.course.do(ctx, http.MethodGet, "/api/v1/courses/"+courseID, token, nil, &view); err != nil {
			return fmt.Errorf("read the course: %w", err)
		}
		if view.Course.Archived {
			s.archivedCount++
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the archive did not finish within %s (is orchestrator-worker running?)", s.cfg.PublishTimeout)
		}
		if err := s.course.sleep(ctx, s.cfg.PublishPoll); err != nil {
			return err
		}
	}
}

// publish starts the real publish workflow and waits for publish-status `live`.
func (s *seeder) publish(ctx context.Context, courseID, token string) error {
	// The start call answers 503 when the workflow could not be started (the
	// claim is dropped, so a retry is safe); a cold Temporal does that for a
	// moment. A second click while a run is going answers 409 publish_running;
	// the seed then waits for that run like for its own.
	var err error
	for attempt := 1; attempt <= s.cfg.PublishStartTries; attempt++ {
		err = s.course.do(ctx, http.MethodPost, "/api/v1/courses/"+courseID+"/publish?confirm_removals=true", token, nil, nil)
		if statusOf(err) != http.StatusServiceUnavailable {
			break
		}
		if serr := s.course.sleep(ctx, time.Duration(attempt)*s.cfg.PublishRetryStep); serr != nil {
			return serr
		}
	}
	if statusOf(err) == http.StatusServiceUnavailable {
		return errPublishUnavailable
	}
	if err != nil && codeOf(err) != "publish_running" {
		return fmt.Errorf("publish: %w", err)
	}

	deadline := time.Now().Add(s.cfg.PublishTimeout)
	for {
		var st struct {
			Status     string `json:"status"`
			FailedStep string `json:"failed_step"`
			Reason     string `json:"reason"`
		}
		if err := s.course.do(ctx, http.MethodGet, "/api/v1/courses/"+courseID+"/publish-status", token, nil, &st); err != nil {
			return fmt.Errorf("publish status: %w", err)
		}
		switch st.Status {
		case "live":
			return nil
		case "failed":
			return fmt.Errorf("publish failed at step %q: %s", st.FailedStep, st.Reason)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("publish did not finish within %s: %w", s.cfg.PublishTimeout, errPublishUnavailable)
		}
		if err := s.course.sleep(ctx, s.cfg.PublishPoll); err != nil {
			return err
		}
	}
}

func (s *seeder) enroll(ctx context.Context, spec courseSpec, courseID string) error {
	if len(spec.plans) == 0 {
		return nil
	}
	var detail catalogueDetail
	if err := s.course.do(ctx, http.MethodGet, "/api/v1/courses/"+url.PathEscape(spec.slug), "", nil, &detail); err != nil {
		return fmt.Errorf("read published course: %w", err)
	}
	return s.enrollWithKeys(ctx, spec, courseID, lessonKeys(detail.Modules))
}

// enrollWithKeys enrolls each planned student through the real enroll endpoint
// (an existing enrollment is found, not repeated) and completes the planned
// share of lessons that the progress does not already list.
func (s *seeder) enrollWithKeys(ctx context.Context, spec courseSpec, courseID string, keys []string) error {
	for _, p := range spec.plans {
		st := s.students[p.student]
		enrollmentID, err := s.enrollOne(ctx, st, courseID)
		if err != nil {
			return fmt.Errorf("enroll %s: %w", st.email, err)
		}
		n := int(float64(len(keys)) * p.completeFraction)
		if n == 0 {
			continue
		}
		var prog struct {
			Done []string `json:"completed_lesson_keys"`
		}
		if err := s.course.do(ctx, http.MethodGet, "/api/v1/enrollments/"+enrollmentID+"/progress", st.token, nil, &prog); err != nil {
			return fmt.Errorf("read progress of %s: %w", st.email, err)
		}
		done := map[string]bool{}
		for _, k := range prog.Done {
			done[k] = true
		}
		for _, k := range keys[:n] {
			if done[k] {
				continue
			}
			if err := s.completeLesson(ctx, st, enrollmentID, k); err != nil {
				return fmt.Errorf("complete a lesson for %s: %w", st.email, err)
			}
			s.lessonsMarked++
		}
	}
	return nil
}

// requestStatus is the last_request of a status read: an asynchronous request
// that has not changed the resource (pending, rejected or failed).
type requestStatus struct {
	Action  string `json:"action"`
	Status  string `json:"status"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// progressResponse is GET /enrollments/{id}/progress, the status read of a
// lesson completion.
type progressResponse struct {
	Status          string         `json:"status"`
	CourseCompleted bool           `json:"course_completed"`
	Done            []string       `json:"completed_lesson_keys"`
	LastRequest     *requestStatus `json:"last_request"`
}

// completeLesson is POST /enrollments/{id}/lessons/{key}/complete: 202 at once
// (recorded, or completing for the last lesson, whose completion workflow then
// runs), with Location the progress. The seed polls the progress until it lists
// the lesson or says course_completed. A 503 (the completion workflow could
// not be started) is retried until statusWait passes.
func (s *seeder) completeLesson(ctx context.Context, st account, enrollmentID, key string) error {
	var loc string
	err := s.waitFor(ctx, "the completion of lesson "+key, func() (bool, error) {
		var err error
		loc, err = s.course.doLoc(ctx, http.MethodPost,
			"/api/v1/enrollments/"+enrollmentID+"/lessons/"+url.PathEscape(key)+"/complete", st.token, "", nil, nil)
		if statusOf(err) == http.StatusServiceUnavailable {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil {
		return err
	}
	if loc == "" {
		loc = "/api/v1/enrollments/" + enrollmentID + "/progress"
	}
	return s.waitFor(ctx, "the completion of lesson "+key, func() (bool, error) {
		var p progressResponse
		if err := s.course.do(ctx, http.MethodGet, loc, st.token, nil, &p); err != nil {
			return false, retryable(err)
		}
		if p.CourseCompleted {
			return true, nil
		}
		for _, k := range p.Done {
			if k == key {
				return true, nil
			}
		}
		if r := p.LastRequest; r != nil && r.Action == "complete_course" && (r.Status == "rejected" || r.Status == "failed") {
			return false, fmt.Errorf("the course completion was %s: %s %s", r.Status, r.Reason, r.Message)
		}
		return false, nil
	})
}

// statusWait bounds how long the seed waits for one asynchronous request (an
// enrollment, a completion, a role change) to be decided.
const statusWait = 60 * time.Second

// statusPoll is the pause between two reads of a status read; a variable so the
// tests can shorten it.
var statusPoll = 250 * time.Millisecond

// retryable is nil for a 503 (read again) and err otherwise.
func retryable(err error) error {
	if statusOf(err) == http.StatusServiceUnavailable {
		return nil
	}
	return err
}

// waitFor calls check until it reports done or an error, pausing statusPoll
// between calls, for at most statusWait.
func (s *seeder) waitFor(ctx context.Context, what string, check func() (bool, error)) error {
	deadline := time.Now().Add(statusWait)
	for {
		done, err := check()
		if err != nil || done {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s still not decided after %s (is orchestrator-worker running?)", what, statusWait)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(statusPoll):
		}
	}
}

// enrollmentStatus is GET /enrollments/{id}, the status read of an enroll.
type enrollmentStatus struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// enrollOne enrolls st in the course and returns the enrollment id. POST
// /enrollments answers 202 at once with the enrollment id (fixed by the student,
// the course and the Idempotency-Key) and Location GET /enrollments/{id}; the
// seed polls that until the status leaves pending: active (or completed) is
// done, rejected carries the reason. The same key gives the same id, so a rerun
// reads the existing enrollment. A rejection already_enrolled (an earlier run
// used another key) or course_full is not an error when the student's own list
// has the enrollment: the seed is rerunnable.
func (s *seeder) enrollOne(ctx context.Context, st account, courseID string) (string, error) {
	var acc struct {
		ID string `json:"id"`
	}
	var loc string
	err := s.waitFor(ctx, "the enrollment request in "+courseID, func() (bool, error) {
		var err error
		loc, err = s.course.doLoc(ctx, http.MethodPost, "/api/v1/enrollments", st.token, enrollKey(courseID),
			map[string]string{"course_id": courseID}, &acc)
		if statusOf(err) == http.StatusServiceUnavailable {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil {
		return "", err
	}
	if loc == "" {
		loc = "/api/v1/enrollments/" + url.PathEscape(acc.ID)
	}
	var e enrollmentStatus
	err = s.waitFor(ctx, "the enrollment in "+courseID, func() (bool, error) {
		e = enrollmentStatus{}
		if err := s.course.do(ctx, http.MethodGet, loc, st.token, nil, &e); err != nil {
			return false, retryable(err)
		}
		return e.Status != "pending", nil
	})
	if err != nil {
		return "", err
	}
	switch {
	case e.Status == "active" || e.Status == "completed":
		s.enrollmentsDone++
		if e.ID == "" {
			e.ID = acc.ID
		}
		return e.ID, nil
	case e.Status != "rejected" || (e.Reason != "already_enrolled" && e.Reason != "course_full"):
		return "", fmt.Errorf("enrollment in %s is %s: %s %s", courseID, e.Status, e.Reason, e.Message)
	}
	err = fmt.Errorf("enrollment in %s was rejected: %s", courseID, e.Reason)
	var list struct {
		Items []struct {
			ID       string `json:"id"`
			CourseID string `json:"course_id"`
		} `json:"items"`
	}
	if lerr := s.course.do(ctx, http.MethodGet, "/api/v1/enrollments?limit=100", st.token, nil, &list); lerr != nil {
		return "", lerr
	}
	for _, it := range list.Items {
		if it.CourseID == courseID {
			return it.ID, nil
		}
	}
	return "", err // full, and not by this student
}

func (s *seeder) summary() {
	w := s.out
	_, _ = fmt.Fprintf(w, "\nSeed summary\n")
	_, _ = fmt.Fprintf(w, "  admin:       %s (credentials: SEED_ADMIN_EMAIL / SEED_ADMIN_PASSWORD; created by identity-admin)\n", s.cfg.AdminEmail)
	_, _ = fmt.Fprintf(w, "  instructors: %d, e.g. %s\n", len(s.instructors), instructorEmail(instructorNames[0]))
	_, _ = fmt.Fprintf(w, "  students:    %d, e.g. %s\n", len(s.students), studentEmail(0))
	_, _ = fmt.Fprintf(w, "  password for every instructor and student account: %s\n", seedPassword)
	_, _ = fmt.Fprintf(w, "  accounts:    %d created, %d already existed\n", s.usersCreated, s.usersExisting)
	_, _ = fmt.Fprintf(w, "  courses:     %d created, %d already existed (published %d, archived %d, draft %d this run)\n",
		s.coursesCreated, s.coursesExisting, s.publishedCount, s.archivedCount, s.draftCount)
	_, _ = fmt.Fprintf(w, "  modules/lessons created: %d / %d\n", s.modulesCreated, s.lessonsCreated)
	_, _ = fmt.Fprintf(w, "  enrollments in place: %d (new, or found again by their key); lesson completions sent: %d\n", s.enrollmentsDone, s.lessonsMarked)
	if len(s.pubSkipped) > 0 {
		why := errPublishUnavailable.Error()
		if s.cfg.SkipPublish {
			why = "SEED_SKIP_PUBLISH=1"
		}
		_, _ = fmt.Fprintf(w, "\nWARNING: not seeded because %s:\n", why)
		for _, t := range s.pubSkipped {
			_, _ = fmt.Fprintf(w, "  - %s\n", t)
		}
		_, _ = fmt.Fprintf(w, "  Everything else was created. Run the seed again once publishing works to add them.\n")
	}
}

var linkTokenPattern = regexp.MustCompile(`token=([A-Za-z0-9_%-]+)`)

// verificationToken waits for the verification mail to email in Mailpit and
// returns its link's token.
func (s *seeder) verificationToken(ctx context.Context, email string) (string, error) {
	hc := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(activationWait)
	for {
		var list struct {
			Messages []struct {
				ID string `json:"ID"`
			} `json:"messages"`
		}
		q := url.QueryEscape("to:" + email + " subject:Confirm")
		if err := getJSON(ctx, hc, s.cfg.MailpitURL+"/api/v1/search?query="+q, &list); err == nil && len(list.Messages) > 0 {
			var msg struct {
				Text string `json:"Text"`
			}
			if err := getJSON(ctx, hc, s.cfg.MailpitURL+"/api/v1/message/"+list.Messages[0].ID, &msg); err != nil {
				return "", err
			}
			m := linkTokenPattern.FindStringSubmatch(msg.Text)
			if m == nil {
				return "", fmt.Errorf("no link in the verification mail")
			}
			return url.QueryUnescape(m[1])
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("no verification mail to %s in Mailpit (%s) within %s", email, s.cfg.MailpitURL, activationWait)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func getJSON(ctx context.Context, hc *http.Client, u string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: HTTP %d", u, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(into)
}

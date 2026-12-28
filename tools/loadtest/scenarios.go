package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

type account struct {
	email, id string

	mu     sync.RWMutex
	token  string
	issued time.Time
}

// tok is the account's current access token.
func (a *account) tok() string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.token
}

func (a *account) setToken(t string) {
	a.mu.Lock()
	a.token, a.issued = t, time.Now()
	a.mu.Unlock()
}

func (a *account) age() time.Duration {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return time.Since(a.issued)
}

type course struct {
	id, title string
	owner     *account
	lessons   []string // lesson keys of the live version, in order
}

type enrollment struct {
	id      string
	student *account
	course  *course
	done    atomic.Int32 // non-last lessons completed so far
}

// world is the shared state of a run: the clients, the accounts and courses the
// setup prepares, and the enrollments the flows create.
type world struct {
	cfg      config
	identity *client
	course   *client
	mail     *mailpit
	probes   *probes
	log      io.Writer
	secret   string // the password of every load-test account, random per run
	runID    string

	admin       *account
	categoryID  string
	instructors []*account
	students    []*account
	loginUsers  []*account
	courses     []*course

	mu          sync.Mutex
	enrollments []*enrollment

	userSeq, courseSeq, pairSeq, rr atomic.Int64
}

// ---------------------------------------------------------------- identity

func (w *world) login(ctx context.Context, email string) (string, time.Duration, error) {
	var t struct {
		AccessToken string `json:"access_token"`
	}
	d, _, err := w.identity.do(ctx, req{method: http.MethodPost, path: "/api/v1/auth/login",
		body: map[string]string{"email": email, "password": w.secret}, out: &t})
	return t.AccessToken, d, err
}

func (w *world) me(ctx context.Context, token string) (string, string, error) {
	var me struct {
		ID   string `json:"id"`
		Role string `json:"role"`
	}
	_, _, err := w.identity.do(ctx, req{method: http.MethodGet, path: "/api/v1/me", token: token, out: &me})
	return me.ID, me.Role, err
}

// signup is the whole signup: register (202), read the link from Mailpit,
// confirm (always 202 {status: activating}, no Location: ADR-0048), then log
// in until it succeeds (the login is the status read of the activation). It
// returns the account once a login succeeds. With an op it records:
//
//	signup.register_api   POST /auth/register
//	signup.link_mail      register sent -> verification mail readable in Mailpit
//	signup.confirm_api    POST /auth/verify-email/confirm (time to its 202)
//	signup.e2e            register sent -> first successful login
//	signup.welcome_mail   (sampled) register sent -> welcome mail (activation event delivered)
func (w *world) signup(ctx context.Context, o *op) (*account, error) {
	n := w.userSeq.Add(1)
	email := fmt.Sprintf("lt-%s-%06d@loadtest.local", w.runID, n)
	start := time.Now()
	d, _, err := w.setupRetry(ctx, o, func() (time.Duration, int, error) {
		return w.identity.do(ctx, req{method: http.MethodPost, path: "/api/v1/auth/register", body: map[string]string{"email": email}})
	})
	if o != nil {
		o.observe("signup.register_api", d)
	}
	if err != nil {
		return nil, err
	}
	tok, err := w.mail.signupToken(ctx, email, w.cfg.AsyncWait)
	if err != nil {
		return nil, err
	}
	if o != nil {
		o.observe("signup.link_mail", time.Since(start))
	}
	d, status, err := w.setupRetry(ctx, o, func() (time.Duration, int, error) {
		return w.identity.do(ctx, req{method: http.MethodPost, path: "/api/v1/auth/verify-email/confirm",
			body: map[string]string{"token": tok, "password": w.secret, "full_name": "Load Test " + fmt.Sprint(n)}})
	})
	if o != nil {
		o.observe("signup.confirm_api", d)
		if err == nil && status != http.StatusAccepted {
			o.retry(fmt.Sprintf("confirm_%d_not_202", status))
		}
	}
	if err != nil {
		return nil, err
	}
	// Log in; the activation runs after the 202, and a pending account is
	// refused like a wrong password, so retry the 401 for a while.
	deadline := time.Now().Add(w.cfg.AsyncWait)
	var token string
	for {
		token, _, err = w.login(ctx, email)
		if err == nil {
			break
		}
		retryable := statusOf(err) == http.StatusUnauthorized || (o == nil && statusOf(err) == http.StatusServiceUnavailable)
		if !retryable || time.Now().After(deadline) {
			return nil, err
		}
		if o != nil {
			o.retry("login_401_pending")
		}
		if err := sleepCtx(ctx, w.cfg.Poll*2); err != nil {
			return nil, err
		}
	}
	if o != nil {
		o.observe("signup.e2e", time.Since(start))
		w.probes.maybe(func() {
			pctx, cancel := context.WithTimeout(context.Background(), w.cfg.AsyncWait)
			defer cancel()
			if _, err := w.mail.waitFor(pctx, email, "Welcome to SmartCourse", w.cfg.AsyncWait); err == nil {
				o.observe("signup.welcome_mail", time.Since(start))
			} else {
				o.retry("welcome_mail_missing")
			}
		})
	}
	id, _, err := w.me(ctx, token)
	if err != nil {
		return nil, err
	}
	a := &account{email: email, id: id}
	a.setToken(token)
	return a, nil
}

// setupRetry runs call once for a measured operation (o != nil). For the
// untimed setup it repeats a 503 (argon2 slots busy, a workflow still running)
// with a growing pause, so the setup only prepares data and never fails on the
// same saturation the flows measure.
func (w *world) setupRetry(ctx context.Context, o *op, call func() (time.Duration, int, error)) (time.Duration, int, error) {
	pause := 250 * time.Millisecond
	for attempt := 0; ; attempt++ {
		d, st, err := call()
		if o != nil || statusOf(err) != http.StatusServiceUnavailable || attempt >= 10 {
			return d, st, err
		}
		if serr := sleepCtx(ctx, pause); serr != nil {
			return d, st, serr
		}
		if pause < 4*time.Second {
			pause *= 2
		}
	}
}

func (w *world) promote(ctx context.Context, a *account) error {
	_, _, err := w.identity.do(ctx, req{method: http.MethodPatch, path: "/api/v1/admin/users/" + url.PathEscape(a.id) + "/role",
		token: w.admin.tok(), body: map[string]string{"role": "instructor", "status": "active"}})
	if err != nil {
		return fmt.Errorf("promote: %w", err)
	}
	// The role is read on every request from the auth Redis (ADR-0042); a fresh
	// login keeps the token and /me in step, like the seed does.
	deadline := time.Now().Add(w.cfg.AsyncWait)
	for {
		tok, _, err := w.login(ctx, a.email)
		if err != nil {
			return err
		}
		_, role, err := w.me(ctx, tok)
		if err != nil {
			return err
		}
		if role == "instructor" {
			a.setToken(tok)
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("promotion of %s did not take (role %s)", a.email, role)
		}
		if err := sleepCtx(ctx, 250*time.Millisecond); err != nil {
			return err
		}
	}
}

// ---------------------------------------------------------------- courses

// author creates a course with one module of cfg.Lessons text lessons. With an
// op it records publish.authoring (all the calls together).
func (w *world) author(ctx context.Context, owner *account, o *op) (*course, error) {
	n := w.courseSeq.Add(1)
	c := &course{title: fmt.Sprintf("LT %s C%05d", w.runID, n), owner: owner}
	start := time.Now()
	var created struct {
		Course struct {
			ID string `json:"id"`
		} `json:"course"`
	}
	if _, _, err := w.course.do(ctx, req{method: http.MethodPost, path: "/api/v1/courses", token: owner.tok(),
		key:  fmt.Sprintf("lt-%s-course-%d", w.runID, n),
		body: map[string]any{"title": c.title, "description": c.title + " - load test course.", "category_id": w.categoryID, "level": "beginner"},
		out:  &created}); err != nil {
		return nil, fmt.Errorf("create course: %w", err)
	}
	c.id = created.Course.ID
	var mod struct {
		ID string `json:"id"`
	}
	if _, _, err := w.course.do(ctx, req{method: http.MethodPost, path: "/api/v1/courses/" + c.id + "/modules", token: owner.tok(),
		body: map[string]any{"title": "Module 1", "position": 0}, out: &mod}); err != nil {
		return nil, fmt.Errorf("add module: %w", err)
	}
	for j := 0; j < w.cfg.Lessons; j++ {
		if _, _, err := w.course.do(ctx, req{method: http.MethodPost, path: "/api/v1/modules/" + mod.ID + "/lessons", token: owner.tok(),
			body: map[string]any{"title": fmt.Sprintf("Lesson %d", j+1), "position": j, "content_type": "text",
				"content": map[string]any{"body": fmt.Sprintf("Lesson %d of %s.", j+1, c.title)}}}); err != nil {
			return nil, fmt.Errorf("add lesson: %w", err)
		}
	}
	if o != nil {
		o.observe("publish.authoring", time.Since(start))
	}
	return c, nil
}

// publish starts the publish workflow (202) and polls its Location
// (publish-status) until the version is live, then reads the lesson keys. With
// an op it records:
//
//	publish.api           POST /courses/{id}/publish (the first attempt)
//	publish.e2e           publish sent -> publish-status says live
//	publish.mail          (sampled) publish sent -> "is now published" mail
func (w *world) publish(ctx context.Context, c *course, o *op) error {
	start := time.Now()
	statusPath := "/api/v1/courses/" + c.id + "/publish-status"
	for attempt := 0; ; attempt++ {
		var loc string
		d, _, err := w.course.do(ctx, req{method: http.MethodPost, path: "/api/v1/courses/" + c.id + "/publish?confirm_removals=true", token: c.owner.tok(), loc: &loc})
		if loc != "" {
			statusPath = loc
		}
		if o != nil && attempt == 0 {
			o.observe("publish.api", d)
		}
		if err == nil || codeOf(err) == "publish_in_progress" {
			break
		}
		if statusOf(err) != http.StatusServiceUnavailable || attempt >= 5 {
			return err
		}
		if o != nil {
			o.retry("publish_503")
		}
		if err := sleepCtx(ctx, w.cfg.Poll*5); err != nil {
			return err
		}
	}
	deadline := time.Now().Add(w.cfg.AsyncWait)
	for {
		var st struct {
			Status     string `json:"status"`
			FailedStep string `json:"failed_step"`
			Reason     string `json:"reason"`
		}
		if _, _, err := w.course.do(ctx, req{method: http.MethodGet, path: statusPath, token: c.owner.tok(), out: &st}); err != nil {
			if statusOf(err) != http.StatusServiceUnavailable {
				return err
			}
		}
		if st.Status == "live" {
			break
		}
		if st.Status == "failed" {
			return fail("publish_failed", "at %s: %s", st.FailedStep, st.Reason)
		}
		if time.Now().After(deadline) {
			return fail("publish_timeout", "not live within %s", w.cfg.AsyncWait)
		}
		if err := sleepCtx(ctx, w.cfg.Poll); err != nil {
			return err
		}
	}
	if o != nil {
		o.observe("publish.e2e", time.Since(start))
		w.probes.maybe(func() {
			pctx, cancel := context.WithTimeout(context.Background(), w.cfg.AsyncWait)
			defer cancel()
			if _, err := w.mail.waitFor(pctx, c.owner.email, c.title+" is now published", w.cfg.AsyncWait); err == nil {
				o.observe("publish.mail", time.Since(start))
			} else {
				o.retry("publish_mail_missing")
			}
		})
	}
	var view struct {
		Live *struct {
			Modules []struct {
				Lessons []struct {
					LessonKey string `json:"lesson_key"`
				} `json:"lessons"`
			} `json:"modules"`
		} `json:"live"`
	}
	if _, _, err := w.course.do(ctx, req{method: http.MethodGet, path: "/api/v1/courses/" + c.id, token: c.owner.tok(), out: &view}); err != nil {
		return fmt.Errorf("read the published course: %w", err)
	}
	if view.Live == nil {
		return fail("publish_no_live", "course %s has no live version after publish", c.id)
	}
	c.lessons = c.lessons[:0]
	for _, m := range view.Live.Modules {
		for _, l := range m.Lessons {
			c.lessons = append(c.lessons, l.LessonKey)
		}
	}
	if len(c.lessons) < 2 {
		return fail("publish_no_lessons", "course %s has %d live lessons, need at least 2", c.id, len(c.lessons))
	}
	return nil
}

// ---------------------------------------------------------------- enrollment and progress

// enroll is POST /enrollments (ADR-0048: 202 {id, status: pending} with a
// Location at once), then polls the Location (GET /enrollments/{id}) until it
// is no longer pending. A 503 on the POST (Temporal could not take the start)
// is sent again with the same Idempotency-Key, which names the same
// enrollment and run. With an op it records enroll.api (the first POST, time
// to the 202), enroll.e2e (POST sent -> the status read shows active) and,
// sampled, enroll.mail (until the confirmation mail). A rejected or failed
// enrollment is an error classed by its reason.
func (w *world) enroll(ctx context.Context, s *account, c *course, o *op) (*enrollment, error) {
	key := fmt.Sprintf("lt-%s-enroll-%s-%s", w.runID, s.id, c.id)
	start := time.Now()
	deadline := start.Add(w.cfg.AsyncWait)
	var acc struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	var loc string
	for attempt := 0; ; attempt++ {
		d, status, err := w.course.do(ctx, req{method: http.MethodPost, path: "/api/v1/enrollments", token: s.tok(), key: key,
			body: map[string]string{"course_id": c.id}, out: &acc, loc: &loc})
		if o != nil && attempt == 0 {
			o.observe("enroll.api", d)
		}
		if err == nil && status != http.StatusAccepted {
			return nil, fail("enroll_not_202", "POST /enrollments answered %d", status)
		}
		if err == nil {
			break
		}
		if statusOf(err) != http.StatusServiceUnavailable || time.Now().After(deadline) {
			return nil, err
		}
		if o != nil {
			o.retry("enroll_post_503")
		}
		if err := sleepCtx(ctx, w.cfg.Poll); err != nil {
			return nil, err
		}
	}
	if acc.ID == "" {
		return nil, fail("enroll_no_id", "202 without an enrollment id")
	}
	if loc == "" {
		return nil, fail("enroll_no_location", "202 without a Location")
	}
	for {
		var st struct {
			Status string `json:"status"`
			Reason string `json:"reason"`
		}
		_, _, err := w.course.do(ctx, req{method: http.MethodGet, path: loc, token: s.tok(), out: &st})
		switch {
		case err != nil && statusOf(err) != http.StatusServiceUnavailable:
			return nil, err
		case err != nil:
			if o != nil {
				o.retry("enroll_status_503")
			}
		case st.Status == "active":
			en := &enrollment{id: acc.ID, student: s, course: c}
			if o != nil {
				o.observe("enroll.e2e", time.Since(start))
				w.probes.maybe(func() {
					pctx, cancel := context.WithTimeout(context.Background(), w.cfg.AsyncWait)
					defer cancel()
					if _, err := w.mail.waitFor(pctx, s.email, "You are enrolled in "+c.title, w.cfg.AsyncWait); err == nil {
						o.observe("enroll.mail", time.Since(start))
					} else {
						o.retry("enroll_mail_missing")
					}
				})
			}
			return en, nil
		case st.Status == "pending":
			if o != nil {
				o.retry("enroll_status_pending")
			}
		default:
			// rejected (with a reason such as course_full) or failed.
			return nil, fail("enroll_"+st.Status+":"+st.Reason, "enrollment %s ended %s %s", acc.ID, st.Status, st.Reason)
		}
		if time.Now().After(deadline) {
			return nil, fail("enroll_timeout", "still pending after %s", w.cfg.AsyncWait)
		}
		if err := sleepCtx(ctx, w.cfg.Poll); err != nil {
			return nil, err
		}
	}
}

// completeLesson is POST /enrollments/{id}/lessons/{key}/complete. Under
// ADR-0048 it answers 202 at once: `recorded` for an ordinary lesson (saved in
// the request's transaction, no workflow), `completing` for the last lesson
// (the completion workflow starts) or `completed` (the course was completed
// already). The Location is GET /enrollments/{id}/progress. A 503 on the POST
// is sent again (it joins the same workflow id). For the last lesson the
// progress read is polled until course_completed; a completion that was
// refused or failed (last_request) is an error. With an op it records
// lesson.api (an ordinary lesson: time to the 202) or, for the last lesson,
// complete.api (the first POST, time to the 202), complete.e2e (POST sent ->
// progress shows course_completed) and, sampled, complete.mail (until the
// certificate mail).
func (w *world) completeLesson(ctx context.Context, e *enrollment, key string, last bool, o *op) error {
	start := time.Now()
	deadline := start.Add(w.cfg.AsyncWait)
	var acc struct {
		Status string `json:"status"`
	}
	var loc string
	for attempt := 0; ; attempt++ {
		d, status, err := w.course.do(ctx, req{method: http.MethodPost,
			path: "/api/v1/enrollments/" + e.id + "/lessons/" + url.PathEscape(key) + "/complete", token: e.student.tok(), out: &acc, loc: &loc})
		if o != nil && attempt == 0 {
			if last {
				o.observe("complete.api", d)
			} else {
				o.observe("lesson.api", d)
			}
		}
		if err == nil && status != http.StatusAccepted {
			return fail("lesson_not_202", "lesson complete answered %d", status)
		}
		if err == nil {
			break
		}
		if statusOf(err) != http.StatusServiceUnavailable || time.Now().After(deadline) {
			return err
		}
		if o != nil {
			o.retry("complete_post_503")
		}
		if err := sleepCtx(ctx, w.cfg.Poll); err != nil {
			return err
		}
	}
	if !last {
		// An ordinary lesson is recorded when the 202 is sent; there is
		// nothing to wait for.
		if acc.Status != "recorded" && acc.Status != "completed" {
			return fail("lesson_status_"+acc.Status, "an ordinary lesson answered %q, want recorded", acc.Status)
		}
		return nil
	}
	if acc.Status != "completing" && acc.Status != "completed" {
		return fail("complete_status_"+acc.Status, "the last lesson answered %q, want completing", acc.Status)
	}
	if loc == "" {
		return fail("complete_no_location", "202 without a Location")
	}
	for {
		var p struct {
			Status          string `json:"status"`
			CourseCompleted bool   `json:"course_completed"`
			LastRequest     *struct {
				Status string `json:"status"`
				Reason string `json:"reason"`
			} `json:"last_request"`
		}
		_, _, err := w.course.do(ctx, req{method: http.MethodGet, path: loc, token: e.student.tok(), out: &p})
		switch {
		case err != nil && statusOf(err) != http.StatusServiceUnavailable:
			return err
		case err != nil:
			if o != nil {
				o.retry("progress_503")
			}
		case p.CourseCompleted:
			if o != nil {
				o.observe("complete.e2e", time.Since(start))
				w.probes.maybe(func() {
					pctx, cancel := context.WithTimeout(context.Background(), w.cfg.AsyncWait)
					defer cancel()
					if _, err := w.mail.waitFor(pctx, e.student.email, "Your certificate for "+e.course.title, w.cfg.AsyncWait); err == nil {
						o.observe("complete.mail", time.Since(start))
					} else {
						o.retry("certificate_mail_missing")
					}
				})
			}
			return nil
		case p.Status != "completing" && p.LastRequest != nil && (p.LastRequest.Status == "rejected" || p.LastRequest.Status == "failed"):
			return fail("complete_"+p.LastRequest.Status+":"+p.LastRequest.Reason, "completion ended %s %s", p.LastRequest.Status, p.LastRequest.Reason)
		default:
			if o != nil {
				o.retry("progress_pending")
			}
		}
		if time.Now().After(deadline) {
			return fail("complete_timeout", "course not completed after %s", w.cfg.AsyncWait)
		}
		if err := sleepCtx(ctx, w.cfg.Poll); err != nil {
			return err
		}
	}
}

// nextPair returns the k-th (student, course) pair: every pair once, spread
// over the courses so no single course takes all the load.
func (w *world) nextPair() (*account, *course, bool) {
	k := int(w.pairSeq.Add(1) - 1)
	S, C := len(w.students), len(w.courses)
	if k >= S*C {
		return nil, nil, false
	}
	s := k % S
	c := (k/S + s) % C
	return w.students[s], w.courses[c], true
}

func (w *world) addEnrollment(e *enrollment) {
	w.mu.Lock()
	w.enrollments = append(w.enrollments, e)
	w.mu.Unlock()
}

// ensureEnrollments tops the enrollments up to n with untimed enrollments.
func (w *world) ensureEnrollments(ctx context.Context, n int) error {
	w.mu.Lock()
	have := len(w.enrollments)
	w.mu.Unlock()
	if have >= n {
		return nil
	}
	_, _ = fmt.Fprintf(w.log, "  preparing %d more enrollments\n", n-have)
	return parallel(ctx, n-have, w.cfg.SetupConcurrency, func(ctx context.Context, _ int) error {
		s, c, ok := w.nextPair()
		if !ok {
			return fmt.Errorf("not enough (student, course) pairs: raise -students or -courses")
		}
		e, err := w.enroll(ctx, s, c, nil)
		if err != nil {
			return fmt.Errorf("prepare enrollment: %w", err)
		}
		w.addEnrollment(e)
		return nil
	})
}

func (w *world) snapshotEnrollments(n int) []*enrollment {
	w.mu.Lock()
	defer w.mu.Unlock()
	if n > len(w.enrollments) {
		n = len(w.enrollments)
	}
	out := make([]*enrollment, n)
	copy(out, w.enrollments[:n])
	return out
}

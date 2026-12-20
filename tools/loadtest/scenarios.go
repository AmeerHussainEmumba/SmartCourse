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
// confirm (200 active, or 202 still activating), then log in. It returns the
// account once a login succeeds. With an op it records:
//
//	signup.register_api   POST /auth/register
//	signup.link_mail      register sent -> verification mail readable in Mailpit
//	signup.confirm_api    POST /auth/verify-email/confirm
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
		if status == http.StatusAccepted {
			o.retry("confirm_202_activating")
		}
	}
	if err != nil {
		return nil, err
	}
	// Log in; a 202 confirm means activation is still running, and a pending
	// account is refused like a wrong password, so retry the 401 for a while.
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

// publish starts the publish workflow (202) and polls publish-status until the
// version is live, then reads the lesson keys. With an op it records:
//
//	publish.api           POST /courses/{id}/publish (the first attempt)
//	publish.e2e           publish sent -> publish-status says live
//	publish.mail          (sampled) publish sent -> "is now published" mail
func (w *world) publish(ctx context.Context, c *course, o *op) error {
	start := time.Now()
	for attempt := 0; ; attempt++ {
		d, _, err := w.course.do(ctx, req{method: http.MethodPost, path: "/api/v1/courses/" + c.id + "/publish?confirm_removals=true", token: c.owner.tok()})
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
		if _, _, err := w.course.do(ctx, req{method: http.MethodGet, path: "/api/v1/courses/" + c.id + "/publish-status", token: c.owner.tok(), out: &st}); err != nil {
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

// enroll is POST /enrollments, repeated with the same Idempotency-Key while it
// answers 202 pending (or 503 while the workflow cannot be waited on), until
// 201. With an op it records enroll.api (the first call), enroll.e2e (until
// 201) and, sampled, enroll.mail (until the confirmation mail).
func (w *world) enroll(ctx context.Context, s *account, c *course, o *op) (*enrollment, error) {
	key := fmt.Sprintf("lt-%s-enroll-%s-%s", w.runID, s.id, c.id)
	start := time.Now()
	deadline := start.Add(w.cfg.AsyncWait)
	for attempt := 0; ; attempt++ {
		var e struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		}
		d, status, err := w.course.do(ctx, req{method: http.MethodPost, path: "/api/v1/enrollments", token: s.tok(), key: key,
			body: map[string]string{"course_id": c.id}, out: &e})
		if o != nil && attempt == 0 {
			o.observe("enroll.api", d)
		}
		pending := (err == nil && status == http.StatusAccepted) || statusOf(err) == http.StatusServiceUnavailable
		if err == nil && !pending {
			en := &enrollment{id: e.ID, student: s, course: c}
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
		}
		if !pending {
			return nil, err
		}
		if o != nil {
			o.retry(fmt.Sprintf("enroll_%d", maxInt(status, statusOf(err))))
		}
		if time.Now().After(deadline) {
			return nil, fail("enroll_timeout", "still pending after %s", w.cfg.AsyncWait)
		}
		if err := sleepCtx(ctx, w.cfg.Poll); err != nil {
			return nil, err
		}
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// completeLesson is POST /enrollments/{id}/lessons/{key}/complete. The last
// lesson runs the completion workflow; while course-api cannot wait for it, it
// answers 503 and the same call is repeated (it joins the same workflow). It
// returns whether the course completed. With an op and last=true it records
// complete.api (the first call), complete.e2e (until course_completed) and,
// sampled, complete.mail (until the certificate mail); with last=false,
// lesson.api.
func (w *world) completeLesson(ctx context.Context, e *enrollment, key string, last bool, o *op) error {
	start := time.Now()
	deadline := start.Add(w.cfg.AsyncWait)
	for attempt := 0; ; attempt++ {
		var out struct {
			CourseCompleted bool `json:"course_completed"`
		}
		d, _, err := w.course.do(ctx, req{method: http.MethodPost,
			path: "/api/v1/enrollments/" + e.id + "/lessons/" + url.PathEscape(key) + "/complete", token: e.student.tok(), out: &out})
		if o != nil && attempt == 0 {
			if last {
				o.observe("complete.api", d)
			} else {
				o.observe("lesson.api", d)
			}
		}
		if err == nil {
			if last && !out.CourseCompleted {
				return fail("not_completed", "last lesson answered course_completed=false")
			}
			if o != nil && last {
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
		}
		if statusOf(err) != http.StatusServiceUnavailable || time.Now().After(deadline) {
			return err
		}
		if o != nil {
			o.retry("complete_503")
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

package main

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

// setupPools prepares what the flows share: the admin, instructors, students,
// login-only users, and published courses. Everything goes through the public
// API (the setup is itself a signup and publish workload, untimed).
func (w *world) setupPools(ctx context.Context) error {
	tok, _, err := w.loginAs(ctx, w.cfg.AdminEmail, w.cfg.AdminPassword)
	if err != nil {
		return fmt.Errorf("admin login (create it with identity-admin, see tools/loadtest/README.md): %w", err)
	}
	w.admin = &account{email: w.cfg.AdminEmail}
	w.admin.setToken(tok)

	var cats struct {
		Items []struct {
			ID string `json:"id"`
		} `json:"items"`
	}
	if _, _, err := w.course.do(ctx, req{method: http.MethodGet, path: "/api/v1/categories", out: &cats}); err != nil || len(cats.Items) == 0 {
		return fmt.Errorf("categories (did the course migrations run?): %v", err)
	}
	w.categoryID = cats.Items[0].ID

	mk := func(n int, what string) ([]*account, error) {
		out := make([]*account, n)
		start := time.Now()
		err := parallel(ctx, n, w.cfg.SetupConcurrency, func(ctx context.Context, i int) error {
			a, err := w.signup(ctx, nil)
			if err != nil {
				return fmt.Errorf("%s signup: %w", what, err)
			}
			out[i] = a
			return nil
		})
		_, _ = fmt.Fprintf(w.log, "  setup: %d %s signed up in %s\n", n, what, time.Since(start).Round(time.Millisecond))
		return out, err
	}
	if w.instructors, err = mk(w.cfg.Instructors, "instructors"); err != nil {
		return err
	}
	// role-change is limited to 30 a minute per admin: promote one at a time.
	for _, a := range w.instructors {
		if err := w.promote(ctx, a); err != nil {
			return err
		}
	}
	if w.students, err = mk(w.cfg.Students, "students"); err != nil {
		return err
	}
	if w.loginUsers, err = mk(w.cfg.LoginUsers, "login users"); err != nil {
		return err
	}
	w.courses = make([]*course, w.cfg.Courses)
	start := time.Now()
	if err := parallel(ctx, w.cfg.Courses, w.cfg.SetupConcurrency, func(ctx context.Context, i int) error {
		c, err := w.author(ctx, w.instructors[i%len(w.instructors)], nil)
		if err != nil {
			return err
		}
		if err := w.publish(ctx, c, nil); err != nil {
			return fmt.Errorf("publish setup course: %w", err)
		}
		w.courses[i] = c
		return nil
	}); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(w.log, "  setup: %d courses of %d lessons published in %s\n", w.cfg.Courses, w.cfg.Lessons, time.Since(start).Round(time.Millisecond))
	return nil
}

// keepTokensFresh logs every prepared account in again before its access token
// (15 minutes) runs out, so a long run never measures a 401. It runs in the
// background, one login at a time (a few a minute against identity-api), and
// only touches accounts the flows read through tok().
func (w *world) keepTokensFresh(ctx context.Context, maxAge time.Duration) {
	all := append(append(append([]*account{}, w.instructors...), w.students...), w.admin)
	for {
		for _, a := range all {
			if a.age() < maxAge {
				continue
			}
			email, password := a.email, w.secret
			if a == w.admin {
				password = w.cfg.AdminPassword
			}
			for attempt := 0; attempt < 10; attempt++ {
				tok, _, err := w.loginAs(ctx, email, password)
				if err == nil {
					a.setToken(tok)
					break
				}
				if sleepCtx(ctx, time.Second) != nil {
					return
				}
			}
		}
		if sleepCtx(ctx, 15*time.Second) != nil {
			return
		}
	}
}

func (w *world) loginAs(ctx context.Context, email, password string) (string, time.Duration, error) {
	var t struct {
		AccessToken string `json:"access_token"`
	}
	d, _, err := w.identity.do(ctx, req{method: http.MethodPost, path: "/api/v1/auth/login",
		body: map[string]string{"email": email, "password": password}, out: &t})
	return t.AccessToken, d, err
}

// flows returns every flow, in the order they run.
func (w *world) flows() []*flow {
	var lessonTasks []*enrollment
	var lessonNext atomic.Int64
	var completeSet []*enrollment
	var completeNext atomic.Int64
	return []*flow{
		{
			name: "signup", primary: "signup.e2e", api: "signup.register_api", e2e: "signup.e2e",
			stages: w.cfg.Stages["signup"],
			iter: func(ctx context.Context, o *op) error {
				_, err := w.signup(ctx, o)
				return err
			},
		},
		{
			name: "login", primary: "login.api", api: "login.api", e2e: "login.api",
			stages: w.cfg.Stages["login"],
			iter: func(ctx context.Context, o *op) error {
				a := w.loginUsers[int(w.rr.Add(1))%len(w.loginUsers)]
				_, d, err := w.login(ctx, a.email)
				o.observe("login.api", d)
				return err
			},
		},
		{
			name: "publish", primary: "publish.e2e", api: "publish.api", e2e: "publish.e2e",
			stages: w.cfg.Stages["publish"],
			iter: func(ctx context.Context, o *op) error {
				owner := w.instructors[int(w.rr.Add(1))%len(w.instructors)]
				c, err := w.author(ctx, owner, o)
				if err != nil {
					return err
				}
				return w.publish(ctx, c, o)
			},
		},
		{
			name: "enroll", primary: "enroll.e2e", api: "enroll.api", e2e: "enroll.e2e",
			stages: w.cfg.Stages["enroll"],
			iter: func(ctx context.Context, o *op) error {
				s, c, ok := w.nextPair()
				if !ok {
					return errExhausted
				}
				e, err := w.enroll(ctx, s, c, o)
				if err != nil {
					return err
				}
				w.addEnrollment(e)
				return nil
			},
		},
		{
			// An ordinary (non-last) lesson: one transaction, no workflow, no event.
			name: "lesson", primary: "lesson.api", api: "lesson.api", e2e: "lesson.api",
			stages: w.cfg.Stages["lesson"],
			setup: func(ctx context.Context, total int) error {
				per := w.cfg.Lessons - 1
				need := (total + per - 1) / per
				if err := w.ensureEnrollments(ctx, need); err != nil {
					return err
				}
				lessonTasks = w.snapshotEnrollments(need)
				return nil
			},
			iter: func(ctx context.Context, o *op) error {
				t := int(lessonNext.Add(1) - 1)
				E := len(lessonTasks)
				e, idx := lessonTasks[t%E], t/E
				if idx >= w.cfg.Lessons-1 {
					return errExhausted
				}
				if err := w.completeLesson(ctx, e, e.course.lessons[idx], false, o); err != nil {
					return err
				}
				e.done.Add(1)
				return nil
			},
		},
		{
			// The last lesson: the completion workflow (enrollment completed and
			// certificate issued together), then course_completed and
			// certificate_issued are published.
			name: "complete", primary: "complete.e2e", api: "complete.api", e2e: "complete.e2e",
			stages: w.cfg.Stages["complete"],
			setup: func(ctx context.Context, total int) error {
				// The enrollments the lesson flow advanced come first (fewest calls to prepare).
				if err := w.ensureEnrollments(ctx, total); err != nil {
					return err
				}
				completeSet = w.snapshotEnrollments(total)
				_, _ = fmt.Fprintf(w.log, "  preparing %d enrollments up to their last lesson\n", len(completeSet))
				return parallel(ctx, len(completeSet), w.cfg.SetupConcurrency*2, func(ctx context.Context, i int) error {
					e := completeSet[i]
					if int(e.done.Load()) >= len(e.course.lessons)-1 {
						return nil
					}
					// Not every earlier lesson is known to be recorded (one may have
					// failed): send them all; a lesson sent again changes nothing.
					for j := 0; j < len(e.course.lessons)-1; j++ {
						if err := w.completeLesson(ctx, e, e.course.lessons[j], false, nil); err != nil {
							return fmt.Errorf("prepare lessons: %w", err)
						}
					}
					e.done.Store(int32(len(e.course.lessons) - 1))
					return nil
				})
			},
			iter: func(ctx context.Context, o *op) error {
				i := int(completeNext.Add(1) - 1)
				if i >= len(completeSet) {
					return errExhausted
				}
				e := completeSet[i]
				return w.completeLesson(ctx, e, e.course.lessons[len(e.course.lessons)-1], true, o)
			},
		},
	}
}

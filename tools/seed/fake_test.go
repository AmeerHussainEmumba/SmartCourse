package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	testAdminEmail = "root@example.test"
	testAdminPW    = "fake-admin-pw-for-tests"
)

type fakeUser struct {
	id, email, name, password, role string
}

type fakeCourse struct {
	id, slug, owner string
	state           string // draft, publishing, ready, archived
	limit           int
	modules         [][]string // lesson keys per module
	statusCalls     int
}

type moduleRef struct {
	c   *fakeCourse
	idx int
}

type fakeEnrollment struct {
	id, student, course string
	done                map[string]bool
	queued              map[string]bool // completions accepted (202) but not yet recorded by the "workflow"
	progressReads       int
	// polls counts the status reads of the enrollment: it is pending for the first
	// enrollPendingPolls of them, as a workflow that has not run yet would be.
	polls int
}

// enrollPendingPolls is how many status reads answer pending before the
// enrollment settles (active, or rejected when the course was full).
const enrollPendingPolls = 2

// fake is an in-memory stand-in for identity-api, course-api and analytics-api.
type fake struct {
	mu sync.Mutex
	t  *testing.T

	users       map[string]*fakeUser // by email
	tokens      map[string]*fakeUser
	courses     map[string]*fakeCourse // by slug
	byID        map[string]*fakeCourse
	enrollments []*fakeEnrollment
	rejected    map[string]string // enrollment id -> the code of its rejection (course_full)
	moduleOf    map[string]moduleRef
	seq         int

	publish503     bool // publish start answers 503
	pendingPolls   int  // publish-status answers publishing this many times first
	registerLimits int  // the first N register calls answer 429
	counts         map[string]int
	xff            map[string]bool
	seenXFF        int

	pendingTokens map[string]string // verification link token -> email
	mails         []fakeMail

	identity, course, analytics, mailpit *httptest.Server
}

// fakeMail is a verification mail the fake identity "sent" to its fake Mailpit.
type fakeMail struct{ to, token string }

// serveMailpit is the two Mailpit API calls the tool makes: search the
// verification mail to an address, read its text.
func (f *fake) serveMailpit(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.URL.Path == "/api/v1/search":
		q := r.URL.Query().Get("query")
		var out []map[string]string
		for i := len(f.mails) - 1; i >= 0; i-- {
			if strings.Contains(q, "to:"+f.mails[i].to+" ") {
				out = append(out, map[string]string{"ID": fmt.Sprint(i)})
			}
		}
		writeJSON(w, 200, map[string]any{"messages": out})
	case strings.HasPrefix(r.URL.Path, "/api/v1/message/"):
		var i int
		if _, err := fmt.Sscan(strings.TrimPrefix(r.URL.Path, "/api/v1/message/"), &i); err != nil || i < 0 || i >= len(f.mails) {
			w.WriteHeader(404)
			return
		}
		writeJSON(w, 200, map[string]string{"Text": "Open http://app/verify-email?token=" + f.mails[i].token})
	default:
		w.WriteHeader(404)
	}
}

func init() { enrollPoll = time.Millisecond }

func newFake(t *testing.T) *fake {
	f := &fake{t: t, users: map[string]*fakeUser{}, tokens: map[string]*fakeUser{}, courses: map[string]*fakeCourse{},
		byID: map[string]*fakeCourse{}, moduleOf: map[string]moduleRef{}, counts: map[string]int{}, xff: map[string]bool{},
		pendingTokens: map[string]string{}}
	f.addUser(testAdminEmail, "Admin", testAdminPW, "admin")
	f.identity = httptest.NewServer(http.HandlerFunc(f.serveIdentity))
	f.course = httptest.NewServer(http.HandlerFunc(f.serveCourse))
	f.analytics = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	f.mailpit = httptest.NewServer(http.HandlerFunc(f.serveMailpit))
	t.Cleanup(func() { f.identity.Close(); f.course.Close(); f.analytics.Close(); f.mailpit.Close() })
	return f
}

func (f *fake) id(prefix string) string { f.seq++; return fmt.Sprintf("%s-%d", prefix, f.seq) }

func (f *fake) addUser(email, name, pw, role string) *fakeUser {
	u := &fakeUser{id: f.id("u"), email: email, name: name, password: pw, role: role}
	f.users[email] = u
	return u
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if v != nil {
		_ = json.NewEncoder(w).Encode(v)
	}
}

func apiErr(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"code": code, "message": code})
}

func decode(r *http.Request) map[string]any {
	var m map[string]any
	_ = json.NewDecoder(r.Body).Decode(&m)
	return m
}

func (f *fake) caller(r *http.Request) *fakeUser {
	return f.tokens[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
}

func (f *fake) note(r *http.Request) {
	f.counts[r.Method+" "+r.URL.Path]++
	if ip := r.Header.Get("X-Forwarded-For"); ip != "" {
		if f.xff[ip] {
			f.t.Errorf("X-Forwarded-For %s reused", ip)
		}
		f.xff[ip] = true
		f.seenXFF++
	}
}

func (f *fake) serveIdentity(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.note(r)
	switch {
	case r.URL.Path == "/health/ready":
		w.WriteHeader(200)
	case r.URL.Path == "/api/v1/auth/login":
		b := decode(r)
		u := f.users[fmt.Sprint(b["email"])]
		if u == nil || u.password != b["password"] {
			apiErr(w, 401, "invalid_credentials")
			return
		}
		tok := "tok-" + f.id("t")
		f.tokens[tok] = u
		writeJSON(w, 200, map[string]any{"access_token": tok})
	case r.URL.Path == "/api/v1/me":
		u := f.caller(r)
		if u == nil {
			apiErr(w, 401, "unauthorized")
			return
		}
		writeJSON(w, 200, map[string]string{"id": u.id, "role": u.role})
	case r.URL.Path == "/api/v1/auth/verify-email/confirm":
		b := decode(r)
		email := f.pendingTokens[fmt.Sprint(b["token"])]
		if email == "" {
			apiErr(w, 400, "link_invalid")
			return
		}
		if f.users[email] == nil {
			f.addUser(email, fmt.Sprint(b["full_name"]), fmt.Sprint(b["password"]), "student")
		}
		writeJSON(w, 200, map[string]string{"message": "active"})
	case r.URL.Path == "/api/v1/auth/register":
		if f.registerLimits > 0 {
			f.registerLimits--
			apiErr(w, 429, "rate_limited")
			return
		}
		b := decode(r)
		email := fmt.Sprint(b["email"])
		if f.users[email] == nil {
			tok := "link-" + f.id("l")
			f.pendingTokens[tok] = email
			f.mails = append(f.mails, fakeMail{to: email, token: tok})
		}
		writeJSON(w, 202, map[string]string{"message": "accepted"})
	case strings.HasPrefix(r.URL.Path, "/api/v1/admin/users/") && strings.HasSuffix(r.URL.Path, "/role"):
		if c := f.caller(r); c == nil || c.role != "admin" {
			apiErr(w, 403, "forbidden")
			return
		}
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/admin/users/"), "/role")
		for _, u := range f.users {
			if u.id == id {
				u.role = fmt.Sprint(decode(r)["role"])
				writeJSON(w, 200, map[string]string{"id": id})
				return
			}
		}
		apiErr(w, 404, "not_found")
	default:
		apiErr(w, 404, "not_found")
	}
}

func (f *fake) serveCourse(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.note(r)
	p := r.URL.Path
	parts := strings.Split(strings.Trim(p, "/"), "/") // api v1 ...
	caller := f.caller(r)
	switch {
	case p == "/health/ready":
		w.WriteHeader(200)
	case p == "/api/v1/courses" && r.Method == http.MethodPost:
		if caller == nil || caller.role != "instructor" {
			apiErr(w, 403, "forbidden")
			return
		}
		b := decode(r)
		slug := fmt.Sprint(b["slug"])
		if f.courses[slug] != nil {
			apiErr(w, 409, "slug_taken")
			return
		}
		c := &fakeCourse{id: f.id("c"), slug: slug, owner: caller.id, state: "draft"}
		if l, ok := b["enrollment_limit"].(float64); ok {
			c.limit = int(l)
		}
		f.courses[slug], f.byID[c.id] = c, c
		writeJSON(w, 201, map[string]any{"course": map[string]string{"id": c.id, "slug": slug}, "version": map[string]string{"state": "draft"}})
	case len(parts) == 5 && parts[2] == "courses" && parts[4] == "modules":
		c := f.byID[parts[3]]
		if c == nil || caller == nil || c.owner != caller.id {
			apiErr(w, 404, "not_found")
			return
		}
		c.modules = append(c.modules, nil)
		mid := f.id("m")
		f.moduleOf[mid] = moduleRef{c, len(c.modules) - 1}
		writeJSON(w, 201, map[string]string{"id": mid})
	case len(parts) == 5 && parts[2] == "modules" && parts[4] == "lessons":
		ref, ok := f.moduleOf[parts[3]]
		if !ok || caller == nil || ref.c.owner != caller.id {
			apiErr(w, 404, "not_found")
			return
		}
		key := f.id("key")
		ref.c.modules[ref.idx] = append(ref.c.modules[ref.idx], key)
		writeJSON(w, 201, map[string]string{"id": f.id("l"), "lesson_key": key})
	case len(parts) == 5 && parts[2] == "courses" && parts[4] == "publish":
		c := f.byID[parts[3]]
		if f.publish503 {
			apiErr(w, 503, "temporarily_unavailable")
			return
		}
		c.state = "publishing"
		writeJSON(w, 202, map[string]string{"state": "publishing"})
	case len(parts) == 5 && parts[2] == "courses" && parts[4] == "publish-status":
		c := f.byID[parts[3]]
		c.statusCalls++
		if c.state == "publishing" && c.statusCalls > f.pendingPolls {
			c.state = "ready"
		}
		st := c.state
		if st == "archived" {
			st = "ready"
		}
		writeJSON(w, 200, map[string]string{"state": st})
	case len(parts) == 5 && parts[2] == "courses" && parts[4] == "archive":
		f.byID[parts[3]].state = "archived"
		w.WriteHeader(204)
	case len(parts) == 4 && parts[2] == "courses" && r.Method == http.MethodGet:
		c := f.courses[parts[3]]
		if c == nil || c.state != "ready" {
			apiErr(w, 404, "not_found")
			return
		}
		var mods []map[string]any
		for _, m := range c.modules {
			var ls []map[string]string
			for _, k := range m {
				ls = append(ls, map[string]string{"lesson_key": k})
			}
			mods = append(mods, map[string]any{"lessons": ls})
		}
		writeJSON(w, 200, map[string]any{"course": map[string]string{"id": c.id}, "modules": mods})
	case p == "/api/v1/enrollments" && r.Method == http.MethodPost:
		f.enroll(w, r, caller)
	case len(parts) == 4 && parts[2] == "enrollments" && r.Method == http.MethodGet:
		f.enrollmentStatus(w, parts[3], caller)
	case p == "/api/v1/enrollments" && r.Method == http.MethodGet:
		var items []map[string]string
		for _, e := range f.enrollments {
			if e.student == caller.id {
				items = append(items, map[string]string{"id": e.id, "course_id": e.course})
			}
		}
		writeJSON(w, 200, map[string]any{"items": items})
	case len(parts) == 7 && parts[2] == "enrollments" && parts[4] == "lessons":
		for _, e := range f.enrollments {
			if e.id == parts[3] && e.student == caller.id {
				// Accepted: the workflow records the completion later, on a progress read.
				if e.queued == nil {
					e.queued = map[string]bool{}
				}
				e.queued[parts[5]] = true
				w.Header().Set("Location", "/api/v1/enrollments/"+e.id+"/progress")
				writeJSON(w, 202, map[string]string{"enrollment_id": e.id, "lesson_key": parts[5]})
				return
			}
		}
		apiErr(w, 404, "not_found")
	case len(parts) == 5 && parts[2] == "enrollments" && parts[4] == "progress" && r.Method == http.MethodGet:
		for _, e := range f.enrollments {
			if e.id != parts[3] || e.student != caller.id {
				continue
			}
			e.progressReads++
			if e.progressReads > 1 { // the first read still sees the completions as not yet recorded
				for k := range e.queued {
					e.done[k] = true
				}
			}
			var items []map[string]string
			if c := f.byID[e.course]; c != nil {
				for _, m := range c.modules {
					for _, k := range m {
						it := map[string]string{"lesson_key": k}
						if e.done[k] {
							it["completed_at"] = "2026-01-01T00:00:00Z"
						}
						items = append(items, it)
					}
				}
			}
			writeJSON(w, 200, map[string]any{"items": items})
			return
		}
		apiErr(w, 404, "not_found")
	default:
		apiErr(w, 404, "not_found")
	}
}

func (f *fake) enroll(w http.ResponseWriter, r *http.Request, caller *fakeUser) {
	cid := fmt.Sprint(decode(r)["course_id"])
	c := f.byID[cid]
	if c == nil || c.state != "ready" {
		apiErr(w, 409, "course_not_published")
		return
	}
	n := 0
	for _, e := range f.enrollments {
		if e.course == cid {
			n++
			if e.student == caller.id {
				apiErr(w, 409, "already_enrolled")
				return
			}
		}
	}
	id := f.id("e")
	if c.limit > 0 && n >= c.limit {
		// The API cannot see the seat limit: the workflow refuses later, and the
		// status read reports it.
		if f.rejected == nil {
			f.rejected = map[string]string{}
		}
		f.rejected[id] = "course_full"
		f.enrollments = append(f.enrollments, &fakeEnrollment{id: id, student: caller.id, course: "rejected:" + cid, done: map[string]bool{}})
	} else {
		f.enrollments = append(f.enrollments, &fakeEnrollment{id: id, student: caller.id, course: cid, done: map[string]bool{}})
	}
	w.Header().Set("Location", "/api/v1/enrollments/"+id)
	writeJSON(w, 202, map[string]string{"id": id, "status": "pending"})
}

// enrollmentStatus answers GET /enrollments/{id}: pending for the first reads, then
// active (or rejected with the code of the refusal).
func (f *fake) enrollmentStatus(w http.ResponseWriter, id string, caller *fakeUser) {
	for _, e := range f.enrollments {
		if e.id != id || e.student != caller.id {
			continue
		}
		e.polls++
		switch {
		case e.polls <= enrollPendingPolls:
			writeJSON(w, 200, map[string]string{"id": id, "status": "pending"})
		case f.rejected[id] != "":
			writeJSON(w, 200, map[string]string{"id": id, "status": "rejected", "code": f.rejected[id]})
		default:
			writeJSON(w, 200, map[string]string{"id": id, "status": "active", "course_id": e.course})
		}
		return
	}
	apiErr(w, 404, "not_found")
}

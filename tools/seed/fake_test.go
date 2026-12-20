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
	publishing      bool
	live            bool
	archiveReads    int // owner-view reads left before an asked archive takes effect (-1: none asked)
	archived        bool
	limit           int
	modules         [][]string // lesson keys per module (the draft; a publish makes them live)
	statusCalls     int
}

// state is the course's lifecycle state as the tests name it.
func (c *fakeCourse) state() string {
	switch {
	case c.archived:
		return "archived"
	case c.live:
		return "live"
	}
	return "draft"
}

type moduleRef struct {
	c   *fakeCourse
	idx int
}

type fakeEnrollment struct {
	id, student, course string
	done                map[string]bool
}

// enrollKeyState is one Idempotency-Key of POST /enrollments: undecided for
// the first enrollPendingPolls requests (202), as a slow workflow would be,
// then the decision, which every repeat replays.
type enrollKeyState struct {
	posts    int
	decided  bool
	status   int
	code, id string
}

// enrollPendingPolls is how many requests with one key answer 202 before the
// enrollment is decided.
const enrollPendingPolls = 2

// engineering is the fake's one category.
const engineering = "cat-engineering"

// fake is an in-memory stand-in for identity-api, course-api and analytics-api.
type fake struct {
	mu sync.Mutex
	t  *testing.T

	users       map[string]*fakeUser // by email
	tokens      map[string]*fakeUser
	courses     map[string]*fakeCourse // by slug
	byID        map[string]*fakeCourse
	enrollments []*fakeEnrollment
	enrollKeys  map[string]*enrollKeyState // user id + key
	courseKeys  map[string]string          // user id + key -> course id (POST /courses replay)
	moduleOf    map[string]moduleRef
	seq         int

	publish503     bool // publish start answers 503
	publishRunning bool // publish start answers 409 publish_running: an earlier run's publish is still going
	pendingPolls   int  // publish-status answers publishing this many times first
	registerLimits int  // the first N register calls answer 429
	complete503    int  // the next N lesson completions answer 503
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
		pendingTokens: map[string]string{}, enrollKeys: map[string]*enrollKeyState{}, courseKeys: map[string]string{}}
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

// slugify is the API's slug rule for the dataset's plain titles.
func slugify(title string) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(title) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			dash = false
		} else if !dash && b.Len() > 0 {
			b.WriteByte('-')
			dash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

func outline(mods [][]string) []map[string]any {
	out := []map[string]any{}
	for _, m := range mods {
		ls := []map[string]string{}
		for _, k := range m {
			ls = append(ls, map[string]string{"lesson_key": k})
		}
		out = append(out, map[string]any{"lessons": ls})
	}
	return out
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
	case p == "/api/v1/categories" && r.Method == http.MethodGet:
		writeJSON(w, 200, map[string]any{"items": []map[string]string{{"id": engineering, "name": "Engineering"}, {"id": "cat-misc", "name": "Misc"}}})
	case p == "/api/v1/courses" && r.Method == http.MethodPost:
		f.createCourse(w, r, caller)
	case len(parts) == 5 && parts[2] == "courses" && parts[4] == "modules" && r.Method == http.MethodPost:
		c := f.byID[parts[3]]
		if c == nil || caller == nil || c.owner != caller.id {
			apiErr(w, 404, "not_found")
			return
		}
		if b := decode(r); b["position"] == nil || b["position"].(float64) < 0 {
			apiErr(w, 400, "validation_failed")
			return
		}
		c.modules = append(c.modules, nil)
		mid := f.id("m")
		f.moduleOf[mid] = moduleRef{c, len(c.modules) - 1}
		writeJSON(w, 201, map[string]string{"id": mid})
	case len(parts) == 5 && parts[2] == "modules" && parts[4] == "lessons" && r.Method == http.MethodPost:
		ref, ok := f.moduleOf[parts[3]]
		if !ok || caller == nil || ref.c.owner != caller.id {
			apiErr(w, 404, "not_found")
			return
		}
		b := decode(r)
		if b["content_type"] != "text" || b["title"] == nil {
			apiErr(w, 400, "validation_failed")
			return
		}
		key := f.id("key")
		ref.c.modules[ref.idx] = append(ref.c.modules[ref.idx], key)
		writeJSON(w, 201, map[string]string{"id": f.id("l"), "lesson_key": key})
	case len(parts) == 5 && parts[2] == "courses" && parts[4] == "publish" && r.Method == http.MethodPost:
		c := f.byID[parts[3]]
		if f.publish503 {
			apiErr(w, 503, "temporarily_unavailable")
			return
		}
		c.publishing = true
		if f.publishRunning {
			apiErr(w, 409, "publish_running")
			return
		}
		writeJSON(w, 202, map[string]string{"status": "publishing", "workflow_id": "publish-" + c.id})
	case len(parts) == 5 && parts[2] == "courses" && parts[4] == "publish-status" && r.Method == http.MethodGet:
		c := f.byID[parts[3]]
		c.statusCalls++
		if c.publishing && c.statusCalls > f.pendingPolls {
			c.publishing, c.live = false, true
		}
		st := "draft"
		switch {
		case c.publishing:
			st = "publishing"
		case c.live:
			st = "live"
		}
		writeJSON(w, 200, map[string]string{"status": st})
	case len(parts) == 5 && parts[2] == "courses" && parts[4] == "archive" && r.Method == http.MethodPost:
		c := f.byID[parts[3]]
		c.archiveReads = 1 // the workflow finishes after one more read
		writeJSON(w, 202, map[string]string{"status": "archiving"})
	case len(parts) == 4 && parts[2] == "courses" && r.Method == http.MethodGet:
		if c := f.byID[parts[3]]; c != nil && caller != nil && c.owner == caller.id {
			f.ownerView(w, c)
			return
		}
		c := f.courses[parts[3]]
		if c == nil || !c.live || c.archived {
			apiErr(w, 404, "not_found")
			return
		}
		writeJSON(w, 200, map[string]any{"id": c.id, "slug": c.slug, "modules": outline(c.modules)})
	case p == "/api/v1/enrollments" && r.Method == http.MethodPost:
		f.enroll(w, r, caller)
	case p == "/api/v1/enrollments" && r.Method == http.MethodGet:
		items := []map[string]string{}
		for _, e := range f.enrollments {
			if e.student == caller.id {
				items = append(items, map[string]string{"id": e.id, "course_id": e.course})
			}
		}
		writeJSON(w, 200, map[string]any{"items": items})
	case len(parts) == 7 && parts[2] == "enrollments" && parts[4] == "lessons" && r.Method == http.MethodPost:
		for _, e := range f.enrollments {
			if e.id == parts[3] && e.student == caller.id {
				if f.complete503 > 0 {
					f.complete503--
					apiErr(w, 503, "temporarily_unavailable")
					return
				}
				e.done[parts[5]] = true
				writeJSON(w, 200, map[string]bool{"course_completed": false})
				return
			}
		}
		apiErr(w, 404, "not_found")
	case len(parts) == 5 && parts[2] == "enrollments" && parts[4] == "progress" && r.Method == http.MethodGet:
		for _, e := range f.enrollments {
			if e.id != parts[3] || e.student != caller.id {
				continue
			}
			keys := []string{}
			for k := range e.done {
				keys = append(keys, k)
			}
			writeJSON(w, 200, map[string]any{"completed_lesson_keys": keys, "lessons_completed": len(keys)})
			return
		}
		apiErr(w, 404, "not_found")
	default:
		apiErr(w, 404, "not_found")
	}
}

func (f *fake) ownerView(w http.ResponseWriter, c *fakeCourse) {
	if c.archiveReads > 0 {
		c.archiveReads--
	} else if c.archiveReads == 0 {
		c.archived = true
	}
	v := map[string]any{"course": map[string]any{"id": c.id, "slug": c.slug, "archived": c.archived}}
	if c.live {
		v["live"] = map[string]any{"modules": outline(c.modules)}
	} else {
		v["draft"] = map[string]any{"modules": outline(c.modules)}
	}
	writeJSON(w, 200, v)
}

func (f *fake) createCourse(w http.ResponseWriter, r *http.Request, caller *fakeUser) {
	if caller == nil || caller.role != "instructor" {
		apiErr(w, 403, "forbidden")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		apiErr(w, 400, "idempotency_key_required")
		return
	}
	if id, ok := f.courseKeys[caller.id+"|"+key]; ok {
		c := f.byID[id]
		writeJSON(w, 201, map[string]any{"course": map[string]string{"id": c.id, "slug": c.slug}})
		return
	}
	b := decode(r)
	if b["category_id"] != engineering || b["level"] == nil || b["slug"] != nil || b["category"] != nil {
		apiErr(w, 400, "validation_failed")
		return
	}
	slug := slugify(fmt.Sprint(b["title"]))
	if f.courses[slug] != nil {
		slug += "-" + f.id("x")
	}
	c := &fakeCourse{id: f.id("c"), slug: slug, owner: caller.id, archiveReads: -1}
	if l, ok := b["enrollment_limit"].(float64); ok {
		c.limit = int(l)
	}
	f.courses[slug], f.byID[c.id] = c, c
	f.courseKeys[caller.id+"|"+key] = c.id
	writeJSON(w, 201, map[string]any{"course": map[string]string{"id": c.id, "slug": slug}, "draft": map[string]any{"modules": []any{}}})
}

// enroll is POST /enrollments: 202 for the first enrollPendingPolls requests of
// a key, then the decision (201 or a 409), which every repeat of the key replays.
func (f *fake) enroll(w http.ResponseWriter, r *http.Request, caller *fakeUser) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		apiErr(w, 400, "idempotency_key_required")
		return
	}
	ks := f.enrollKeys[caller.id+"|"+key]
	if ks == nil {
		ks = &enrollKeyState{}
		f.enrollKeys[caller.id+"|"+key] = ks
	}
	ks.posts++
	if !ks.decided && ks.posts <= enrollPendingPolls {
		writeJSON(w, 202, map[string]string{"status": "pending", "message": "Still being decided."})
		return
	}
	if !ks.decided {
		ks.decided = true
		ks.status, ks.code, ks.id = f.decide(fmt.Sprint(decode(r)["course_id"]), caller)
	}
	if ks.status != 201 {
		apiErr(w, ks.status, ks.code)
		return
	}
	writeJSON(w, 201, map[string]string{"id": ks.id, "status": "active"})
}

func (f *fake) decide(cid string, caller *fakeUser) (int, string, string) {
	c := f.byID[cid]
	if c == nil || !c.live || c.archived {
		return 404, "not_found", ""
	}
	n := 0
	for _, e := range f.enrollments {
		if e.course == cid {
			n++
			if e.student == caller.id {
				return 409, "already_enrolled", ""
			}
		}
	}
	if c.limit > 0 && n >= c.limit {
		return 409, "course_full", ""
	}
	e := &fakeEnrollment{id: f.id("e"), student: caller.id, course: cid, done: map[string]bool{}}
	f.enrollments = append(f.enrollments, e)
	return 201, "", e.id
}

package harness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Password is the password of every user the harness creates.
const Password = "correct-horse-battery-1"

// User is a registered, logged-in account.
type User struct {
	Email        string
	ID           uuid.UUID
	Name         string
	Role         string
	Token        string // access token of the latest login
	RefreshToken string
}

// Course is a course the harness created.
type Course struct {
	ID         uuid.UUID
	Slug       string
	Title      string
	Module     uuid.UUID
	LessonIDs  []uuid.UUID
	LessonKeys []uuid.UUID
}

var httpClient = &http.Client{Timeout: 30 * time.Second}

// ipSeq numbers the client addresses sent as X-Forwarded-For: the identity
// service rate-limits register and login per client IP (5 and 20 a minute),
// and every request from the test comes from 127.0.0.1. The services trust the
// loopback proxy (TRUSTED_PROXIES), so each request claims its own address.
var ipSeq atomic.Uint32

func nextIP() string {
	n := ipSeq.Add(1)
	return fmt.Sprintf("10.%d.%d.%d", (n>>16)&255, (n>>8)&255, n&255)
}

// Do sends one JSON request and returns the status and body. token may be
// empty; body may be nil.
func Do(method, url, token string, body any) (int, []byte, error) {
	r, err := DoFull(method, url, token, body, nil)
	if err != nil {
		return 0, nil, err
	}
	return r.Status, r.Body, nil
}

// Response is a full HTTP response: status, headers and body.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// ErrorCode is the `code` of the standard {code, message} error body, "" when
// the body is not one.
func (r *Response) ErrorCode() string {
	var e struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(r.Body, &e)
	return e.Code
}

// DoFull is Do with extra request headers (an Idempotency-Key, a traceparent,
// an X-Forwarded-For of the caller's choosing) and the response headers back.
func DoFull(method, url, token string, body any, headers map[string]string) (*Response, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, rd)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("X-Forwarded-For", nextIP())
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return &Response{Status: resp.StatusCode, Header: resp.Header, Body: raw}, nil
}

// call is Do that fails the test unless the status is want.
func call(t testing.TB, want int, method, url, token string, body any) []byte {
	t.Helper()
	code, raw, err := Do(method, url, token, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	if code != want {
		t.Fatalf("%s %s: HTTP %d, want %d: %s", method, url, code, want, raw)
	}
	return raw
}

func decode(t testing.TB, raw []byte, into any) {
	t.Helper()
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
}

// ---- identity ----

// Register signs email up the way a person does (sequence doc, flow 1): signup
// with the email only (202), the verification mail arrives in Mailpit, the link's
// token is posted back with the password and name (always 202 {status:
// activating}, no Location), and the login is retried until it answers 200:
// the login is the status read of the activation.
func (s *Stack) Register(t testing.TB, email, name string) {
	t.Helper()
	if err := s.signup(email, name); err != nil {
		t.Fatal(err)
	}
}

func (s *Stack) signup(email, name string) error {
	code, raw, err := Do("POST", s.IdentityURL+"/api/v1/auth/register", "", map[string]string{"email": email})
	if err != nil || code != http.StatusAccepted {
		return fmt.Errorf("register %s: HTTP %d %s (err %v)", email, code, raw, err)
	}
	token, err := s.Mailpit.LinkToken(email, "Confirm", 60*time.Second)
	if err != nil {
		return fmt.Errorf("verification link for %s: %w", email, err)
	}
	res, err := postAccepted("POST", s.IdentityURL+"/api/v1/auth/verify-email/confirm", "", map[string]string{
		"token": token, "password": Password, "full_name": name,
	}, nil)
	if err != nil {
		return fmt.Errorf("verify %s: %w", email, err)
	}
	if err := CheckActivating(res); err != nil {
		return fmt.Errorf("verify %s: %w", email, err)
	}
	if code, body, err := s.waitActive(email); err != nil {
		return fmt.Errorf("account %s did not become active: HTTP %d %s (err %v)", email, code, body, err)
	}
	return nil
}

// CheckActivating checks the answer of POST /auth/verify-email/confirm: 202
// {status: activating} with a message and no Location (the status read is
// the login).
func CheckActivating(res *Response) error {
	if res.Status != http.StatusAccepted {
		return fmt.Errorf("HTTP %d %s, want 202 activating", res.Status, res.Body)
	}
	var r struct {
		Status  string `json:"status"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(res.Body, &r); err != nil || r.Status != "activating" || r.Message == "" {
		return fmt.Errorf("202 body %s (err %v), want status activating with a message", res.Body, err)
	}
	if loc := res.Header.Get("Location"); loc != "" {
		return fmt.Errorf("202 with Location %q, want none (the login is the status read)", loc)
	}
	return nil
}

// WaitActive polls the login of an account whose link was confirmed until it
// answers 200 (the activation committed). It never fails the test.
func (s *Stack) WaitActive(email string) (int, []byte, error) { return s.waitActive(email) }

// waitActive polls the login of a just-registered account until it succeeds. A
// pending account is refused like a wrong password (401) and each refusal counts
// against the login budget, so the polls back off and a 429 waits the budget out.
func (s *Stack) waitActive(email string) (int, []byte, error) {
	deadline := time.Now().Add(60 * time.Second)
	pause := 250 * time.Millisecond
	for {
		code, raw, err := Do("POST", s.IdentityURL+"/api/v1/auth/login", "", map[string]string{"email": email, "password": Password})
		if err == nil && code == http.StatusOK {
			return code, raw, nil
		}
		if err == nil && code != http.StatusUnauthorized && code != http.StatusTooManyRequests {
			return code, raw, fmt.Errorf("login answered %d", code)
		}
		if time.Now().After(deadline) {
			return code, raw, fmt.Errorf("still not active after 60s (last answer %d, err %v)", code, err)
		}
		wait := pause
		if code == http.StatusTooManyRequests {
			wait = 5 * time.Second
		}
		time.Sleep(wait)
		if pause < 2*time.Second {
			pause *= 2
		}
	}
}

// Login logs email in (200) and returns the user with a fresh access token.
func (s *Stack) Login(t testing.TB, email string) *User {
	t.Helper()
	raw := call(t, http.StatusOK, "POST", s.IdentityURL+"/api/v1/auth/login", "", map[string]string{
		"email": email, "password": Password,
	})
	u, err := s.userFromLogin(email, raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func uniqueEmail(prefix string) string {
	return fmt.Sprintf("%s-%s@e2e.example.test", prefix, uuid.NewString()[:8])
}

// NewStudent signs a fresh student up through the emailed link and logs in.
func (s *Stack) NewStudent(t testing.TB) *User { return s.NewStudentNamed(t, "Student") }

// NewStudentNamed is NewStudent with a name prefix.
func (s *Stack) NewStudentNamed(t testing.TB, name string) *User {
	t.Helper()
	email := uniqueEmail("student")
	s.Register(t, email, name+" E2E")
	return s.Login(t, email)
}

// NewInstructor signs a user up, promotes it to instructor through the admin
// API (PATCH /admin/users/{id}/role: 202, then the role change's status read
// turns completed) and logs in again. The role is read from
// the auth Redis on every request, so the old token would work too; a fresh
// login keeps User.Role right.
func (s *Stack) NewInstructor(t testing.TB) *User {
	t.Helper()
	email := uniqueEmail("instructor")
	s.Register(t, email, "Instructor E2E")
	u := s.Login(t, email)
	s.ChangeRole(t, s.AdminToken(t), u.ID, "instructor", "active")
	return s.Login(t, email)
}

// AdminToken returns a fresh admin access token. The admin account is
// bootstrapped by Start (see bootstrapAdmin): there is no API to create the
// first admin.
func (s *Stack) AdminToken(t testing.TB) string {
	t.Helper()
	return s.Login(t, s.adminEmail).Token
}

// ---- course ----

// EngineeringCategory is a seeded category (migrations/course/000001).
const EngineeringCategory = "01937000-0000-7000-8000-000000000001"

// NewCourse creates a draft course with one module and `lessons` lessons;
// enrollmentLimit 0 means no limit.
func (s *Stack) NewCourse(t testing.TB, inst *User, lessons, enrollmentLimit int) *Course {
	t.Helper()
	c := &Course{Title: "E2E Course " + uuid.NewString()[:12]}
	body := map[string]any{"title": c.Title, "description": "created by the e2e harness", "level": "beginner", "category_id": EngineeringCategory}
	if enrollmentLimit > 0 {
		body["enrollment_limit"] = enrollmentLimit
	}
	res, err := DoFull("POST", s.CourseURL+"/api/v1/courses", inst.Token, body, map[string]string{"Idempotency-Key": uuid.NewString()})
	if err != nil || res.Status != http.StatusCreated {
		t.Fatalf("create course: %v %+v", err, res)
	}
	var cr struct {
		Course struct {
			ID   string `json:"id"`
			Slug string `json:"slug"`
		} `json:"course"`
	}
	decode(t, res.Body, &cr)
	c.ID, c.Slug = mustUUID(t, cr.Course.ID), cr.Course.Slug

	raw := call(t, http.StatusCreated, "POST", s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/modules", inst.Token,
		map[string]any{"title": "Module 1", "position": 0})
	var mr struct {
		ID string `json:"id"`
	}
	decode(t, raw, &mr)
	c.Module = mustUUID(t, mr.ID)

	for i := 0; i < lessons; i++ {
		raw = call(t, http.StatusCreated, "POST", s.CourseURL+"/api/v1/modules/"+c.Module.String()+"/lessons", inst.Token, map[string]any{
			"title": fmt.Sprintf("Lesson %d", i+1), "position": i, "content_type": "text",
			"content": map[string]string{"body": "hello"},
		})
		var lr struct {
			ID        string `json:"id"`
			LessonKey string `json:"lesson_key"`
		}
		decode(t, raw, &lr)
		c.LessonIDs = append(c.LessonIDs, mustUUID(t, lr.ID))
		c.LessonKeys = append(c.LessonKeys, mustUUID(t, lr.LessonKey))
	}
	return c
}

// StartPublish asks to publish (202) and returns without waiting. Removed
// lessons are confirmed.
func (s *Stack) StartPublish(t testing.TB, inst *User, c *Course) {
	t.Helper()
	// The shared Temporal can answer 503 (the start failed) for a moment after
	// a scenario that killed workers; the claim is dropped then, so a retry is
	// safe.
	Eventually(t, 45*time.Second, "publish to be accepted (202)", func() error {
		code, raw, err := Do("POST", s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/publish?confirm_removals=true", inst.Token, nil)
		if err != nil {
			return err
		}
		if code != http.StatusAccepted {
			return Errf("HTTP %d %s", code, raw)
		}
		return nil
	})
}

// PublishState is the status publish-status reports: draft, publishing, live
// or failed.
func (s *Stack) PublishState(t testing.TB, inst *User, c *Course) string {
	t.Helper()
	raw := call(t, http.StatusOK, "GET", s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/publish-status", inst.Token, nil)
	var r struct {
		Status string `json:"status"`
		Step   string `json:"failed_step"`
		Reason string `json:"reason"`
	}
	decode(t, raw, &r)
	if r.Status == "failed" {
		return "failed: " + r.Step + ": " + r.Reason
	}
	return r.Status
}

// WaitPublished polls publish-status until "live" (the workflow ran).
func (s *Stack) WaitPublished(t testing.TB, inst *User, c *Course) {
	t.Helper()
	last := ""
	Eventually(t, 2*time.Minute, "publish-status live for "+c.Slug, func() error {
		last = s.PublishState(t, inst, c)
		switch {
		case last == "live":
			return nil
		case strings.HasPrefix(last, "failed"):
			t.Fatalf("publish of %s %s", c.Slug, last)
		}
		return Errf("publish-status %q", last)
	})
}

// PublishedCourse creates a course with `lessons` lessons and publishes it.
func (s *Stack) PublishedCourse(t testing.TB, inst *User, lessons int) *Course {
	t.Helper()
	c := s.NewCourse(t, inst, lessons, 100)
	s.StartPublish(t, inst, c)
	s.WaitPublished(t, inst, c)
	return c
}

// ---- enrollment and progress ----

// EnrollResult is one enrollment request followed to its end. HTTP is the
// status of POST /enrollments: 202, or a refusal answered at once (409
// course_unavailable, 400 without a key, 403 for a non-student) with Code.
// For a 202, ID and Location come from the answer, and Status is the final
// state of GET /enrollments/{id}: active, rejected or failed (Code is then
// the reason, such as course_full).
type EnrollResult struct {
	HTTP     int
	ID       uuid.UUID
	Location string
	Status   string
	Code     string
	Message  string
}

// Active reports whether the enrollment was accepted and is active.
func (r EnrollResult) Active() bool { return r.HTTP == http.StatusAccepted && r.Status == "active" }

// Rejected reports whether the enrollment was accepted (202) and then
// rejected with the reason code.
func (r EnrollResult) Rejected(code string) bool {
	return r.HTTP == http.StatusAccepted && r.Status == "rejected" && r.Code == code
}

// StartEnroll posts one enrollment with key (a new key when empty) and does
// not poll. A 503 is sent again with the same key. On a 202 the result has
// the id and the Location; Status is the 202 body's (pending).
func (s *Stack) StartEnroll(student *User, c *Course, key string) (EnrollResult, error) {
	if key == "" {
		key = uuid.NewString()
	}
	res, err := postAccepted("POST", s.CourseURL+"/api/v1/enrollments", student.Token,
		map[string]string{"course_id": c.ID.String()}, map[string]string{"Idempotency-Key": key})
	if err != nil {
		return EnrollResult{}, err
	}
	out := EnrollResult{HTTP: res.Status, Code: res.ErrorCode()}
	if res.Status != http.StatusAccepted {
		return out, nil
	}
	if out.Location, err = Accepted(res); err != nil {
		return out, err
	}
	var r struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(res.Body, &r); err != nil {
		return out, err
	}
	out.Status = r.Status
	out.ID, err = uuid.Parse(r.ID)
	return out, err
}

// TryEnroll posts one enrollment with key (a new key when empty) and, on a
// 202, follows the Location until the status is no longer pending. It never
// fails the test.
func (s *Stack) TryEnroll(student *User, c *Course, key string) (EnrollResult, error) {
	out, err := s.StartEnroll(student, c, key)
	if err != nil || out.HTTP != http.StatusAccepted {
		return out, err
	}
	st, err := s.AwaitEnrollmentSettled(student, out.ID, StatusTimeout)
	out.Status, out.Code, out.Message = st.Status, st.Reason, st.Message
	return out, err
}

// Enroll enrolls student in c (202, then active) and returns the enrollment id.
func (s *Stack) Enroll(t testing.TB, student *User, c *Course) uuid.UUID {
	t.Helper()
	r, err := s.TryEnroll(student, c, "")
	if err != nil || !r.Active() {
		t.Fatalf("enroll in %s: %+v (err %v), want 202 then active", c.Slug, r, err)
	}
	return r.ID
}

// EnrollAccepted is Enroll (the name stays for the scenarios).
func (s *Stack) EnrollAccepted(t testing.TB, student *User, c *Course) uuid.UUID {
	t.Helper()
	return s.Enroll(t, student, c)
}

// EnrollmentStatus is one read of GET /enrollments/{id}. Code is the error
// code of a non-200 answer; Reason and Message explain a rejected or failed
// enroll; LastRequest is a withdrawal that was refused or failed.
type EnrollmentStatus struct {
	HTTP        int
	Status      string
	Code        string
	Reason      string
	Message     string
	LastRequest *RequestStatus
}

// EnrollmentStatus reads the enrollment as student. A transport error is returned.
func (s *Stack) EnrollmentStatus(student *User, id uuid.UUID) (EnrollmentStatus, error) {
	res, err := DoFull("GET", s.CourseURL+"/api/v1/enrollments/"+id.String(), student.Token, nil, nil)
	if err != nil {
		return EnrollmentStatus{}, err
	}
	st := EnrollmentStatus{HTTP: res.Status, Code: res.ErrorCode()}
	if res.Status == http.StatusOK {
		var r struct {
			Status      string         `json:"status"`
			Reason      string         `json:"reason"`
			Message     string         `json:"message"`
			LastRequest *RequestStatus `json:"last_request"`
		}
		if err := json.Unmarshal(res.Body, &r); err != nil {
			return st, err
		}
		st.Status, st.Reason, st.Message, st.LastRequest = r.Status, r.Reason, r.Message, r.LastRequest
	}
	return st, nil
}

// AwaitEnrollment polls the enrollment until its status is want. It never
// fails the test, so goroutines can call it.
func (s *Stack) AwaitEnrollment(student *User, id uuid.UUID, want string, timeout time.Duration) (EnrollmentStatus, error) {
	var last EnrollmentStatus
	err := WaitFor(timeout, func() error {
		st, err := s.EnrollmentStatus(student, id)
		if err != nil {
			return err
		}
		last = st
		if st.HTTP == http.StatusOK && st.Status == want {
			return nil
		}
		return Errf("HTTP %d status %q reason %q last_request %s, want %q", st.HTTP, st.Status, st.Reason, st.LastRequest, want)
	})
	return last, err
}

// AwaitEnrollmentSettled polls the enrollment until the enroll is decided:
// any status but pending. It never fails the test.
func (s *Stack) AwaitEnrollmentSettled(student *User, id uuid.UUID, timeout time.Duration) (EnrollmentStatus, error) {
	var last EnrollmentStatus
	err := WaitFor(timeout, func() error {
		st, err := s.EnrollmentStatus(student, id)
		if err != nil {
			return err
		}
		last = st
		if st.HTTP == http.StatusOK && st.Status != "pending" {
			return nil
		}
		return Errf("HTTP %d status %q, want it decided", st.HTTP, st.Status)
	})
	return last, err
}

// WaitEnrollment waits until the enrollment's status is want.
func (s *Stack) WaitEnrollment(t testing.TB, student *User, id uuid.UUID, want string) EnrollmentStatus {
	t.Helper()
	st, err := s.AwaitEnrollment(student, id, want, StatusTimeout)
	if err != nil {
		t.Fatalf("enrollment %s did not become %s: %v (last %+v)", id, want, err, st)
	}
	return st
}

// StartWithdraw sends POST /enrollments/{id}/withdraw once (a 503 is sent
// again). The answer is 202 {id, status: withdrawing} with a Location, or a
// refusal (404, 409 enrollment_not_active).
func (s *Stack) StartWithdraw(student *User, enrollment uuid.UUID) (*Response, error) {
	return postAccepted("POST", s.CourseURL+"/api/v1/enrollments/"+enrollment.String()+"/withdraw", student.Token, nil, nil)
}

// TryWithdraw withdraws the enrollment (202) and polls the Location until it
// is withdrawn, or the withdrawal is refused or failed (last_request). It
// never fails the test.
func (s *Stack) TryWithdraw(student *User, enrollment uuid.UUID) (EnrollmentStatus, error) {
	res, err := s.StartWithdraw(student, enrollment)
	if err != nil {
		return EnrollmentStatus{}, err
	}
	if _, err := Accepted(res); err != nil {
		return EnrollmentStatus{HTTP: res.Status, Code: res.ErrorCode()}, err
	}
	var last EnrollmentStatus
	err = WaitFor(StatusTimeout, func() error {
		st, err := s.EnrollmentStatus(student, enrollment)
		if err != nil {
			return err
		}
		last = st
		if st.HTTP == http.StatusOK && (st.Status == "withdrawn" || st.LastRequest.Settled()) {
			return nil
		}
		return Errf("HTTP %d status %q", st.HTTP, st.Status)
	})
	if err == nil && last.Status != "withdrawn" {
		err = fmt.Errorf("withdrawal ended %s", last.LastRequest)
	}
	return last, err
}

// Withdraw withdraws an enrollment: 202, then the status read turns withdrawn.
func (s *Stack) Withdraw(t testing.TB, student *User, enrollment uuid.UUID) {
	t.Helper()
	if st, err := s.TryWithdraw(student, enrollment); err != nil {
		t.Fatalf("withdraw %s: %v (last %+v)", enrollment, err, st)
	}
}

// WithdrawAccepted is Withdraw (the name stays for the scenarios).
func (s *Stack) WithdrawAccepted(t testing.TB, student *User, enrollment uuid.UUID) {
	t.Helper()
	s.Withdraw(t, student, enrollment)
}

// LessonKeys lists the lesson keys of the live version of the enrollment's
// course, from its public outline.
func (s *Stack) LessonKeys(t testing.TB, student *User, enrollment uuid.UUID) []uuid.UUID {
	t.Helper()
	raw := call(t, http.StatusOK, "GET", s.CourseURL+"/api/v1/enrollments?limit=100", student.Token, nil)
	var list struct {
		Items []struct {
			ID         string `json:"id"`
			CourseSlug string `json:"course_slug"`
		} `json:"items"`
	}
	decode(t, raw, &list)
	slug := ""
	for _, it := range list.Items {
		if it.ID == enrollment.String() {
			slug = it.CourseSlug
		}
	}
	if slug == "" {
		t.Fatalf("enrollment %s is not in the student's list", enrollment)
	}
	raw = call(t, http.StatusOK, "GET", s.CourseURL+"/api/v1/courses/"+slug, student.Token, nil)
	var d struct {
		Modules []struct {
			Lessons []struct {
				LessonKey string `json:"lesson_key"`
			} `json:"lessons"`
		} `json:"modules"`
	}
	decode(t, raw, &d)
	var keys []uuid.UUID
	for _, m := range d.Modules {
		for _, l := range m.Lessons {
			keys = append(keys, mustUUID(t, l.LessonKey))
		}
	}
	return keys
}

// CompleteLessonResult is one POST .../lessons/{key}/complete. HTTP is 202 or
// a refusal answered at once (404, 409) with Code. Status is the 202 body's:
// recorded (an ordinary lesson, saved already), completing (the last lesson:
// the completion workflow runs) or completed (the course was completed
// already). Location is the progress read.
type CompleteLessonResult struct {
	HTTP     int
	Code     string
	Status   string
	Location string
}

// TryCompleteLesson sends one completion (a 503 is sent again) and does not
// poll; it never fails the test.
func (s *Stack) TryCompleteLesson(student *User, enrollment, lessonKey uuid.UUID) (CompleteLessonResult, error) {
	res, err := postAccepted("POST", s.CourseURL+"/api/v1/enrollments/"+enrollment.String()+"/lessons/"+lessonKey.String()+"/complete", student.Token, nil, nil)
	if err != nil {
		return CompleteLessonResult{}, err
	}
	out := CompleteLessonResult{HTTP: res.Status, Code: res.ErrorCode()}
	if res.Status == http.StatusAccepted {
		if out.Location, err = Accepted(res); err != nil {
			return out, err
		}
		var r struct {
			Status string `json:"status"`
		}
		if err := json.Unmarshal(res.Body, &r); err != nil {
			return out, err
		}
		out.Status = r.Status
	}
	return out, nil
}

// CompleteLessonAccepted is CompleteLesson (the name stays for the scenarios).
func (s *Stack) CompleteLessonAccepted(t testing.TB, student *User, enrollment, lessonKey uuid.UUID) {
	t.Helper()
	s.CompleteLesson(t, student, enrollment, lessonKey)
}

// Progress is GET /enrollments/{id}/progress, the status read of lesson
// completion. Status is active, completing (the completion runs), completed
// or withdrawn; LastRequest is a completion that was refused or failed.
type Progress struct {
	Status              string         `json:"status"`
	CourseCompleted     bool           `json:"course_completed"`
	CompletedLessonKeys []string       `json:"completed_lesson_keys"`
	LessonsCompleted    int            `json:"lessons_completed"`
	LessonsTotal        int64          `json:"lessons_total"`
	Percent             int            `json:"percent"`
	LastRequest         *RequestStatus `json:"last_request"`
}

// Has reports whether the progress lists lessonKey.
func (p Progress) Has(lessonKey uuid.UUID) bool {
	for _, k := range p.CompletedLessonKeys {
		if k == lessonKey.String() {
			return true
		}
	}
	return false
}

// ReadProgress reads the enrollment's progress as student.
func (s *Stack) ReadProgress(student *User, enrollment uuid.UUID) (Progress, error) {
	var p Progress
	code, raw, err := Do("GET", s.CourseURL+"/api/v1/enrollments/"+enrollment.String()+"/progress", student.Token, nil)
	if err != nil {
		return p, err
	}
	if code != http.StatusOK {
		return p, Errf("GET progress: HTTP %d %s", code, raw)
	}
	err = json.Unmarshal(raw, &p)
	return p, err
}

// LessonCompleted reports whether the enrollment's progress lists lessonKey.
func (s *Stack) LessonCompleted(student *User, enrollment, lessonKey uuid.UUID) (bool, error) {
	p, err := s.ReadProgress(student, enrollment)
	if err != nil {
		return false, err
	}
	return p.Has(lessonKey), nil
}

// AwaitCourseCompleted polls the progress until course_completed, or until
// the completion is refused or failed (last_request), which is an error. It
// never fails the test.
func (s *Stack) AwaitCourseCompleted(student *User, enrollment uuid.UUID, timeout time.Duration) (Progress, error) {
	var last Progress
	err := WaitFor(timeout, func() error {
		p, err := s.ReadProgress(student, enrollment)
		if err != nil {
			return err
		}
		last = p
		if p.CourseCompleted || (p.Status != "completing" && p.LastRequest.Settled()) {
			return nil
		}
		return Errf("progress status %q course_completed %v last_request %s", p.Status, p.CourseCompleted, p.LastRequest)
	})
	if err == nil && !last.CourseCompleted {
		err = fmt.Errorf("the completion ended %s", last.LastRequest)
	}
	return last, err
}

// CompleteLesson marks a lesson complete (202) and polls the progress read
// until the lesson is recorded, or, for the last lesson, until the course is
// completed (the certificate is then in GET /certificates).
func (s *Stack) CompleteLesson(t testing.TB, student *User, enrollment, lessonKey uuid.UUID) {
	t.Helper()
	r, err := s.TryCompleteLesson(student, enrollment, lessonKey)
	if err != nil || r.HTTP != http.StatusAccepted {
		t.Fatalf("complete lesson %s: %+v (err %v), want 202", lessonKey, r, err)
	}
	switch r.Status {
	case "recorded":
		p, err := s.ReadProgress(student, enrollment)
		if err != nil || !p.Has(lessonKey) {
			t.Fatalf("lesson %s answered recorded but progress is %+v (err %v)", lessonKey, p, err)
		}
	case "completing", "completed":
		if p, err := s.AwaitCourseCompleted(student, enrollment, StatusTimeout); err != nil {
			t.Fatalf("the last lesson %s: %v (progress %+v)", lessonKey, err, p)
		}
	default:
		t.Fatalf("complete lesson %s: status %q, want recorded, completing or completed", lessonKey, r.Status)
	}
}

// CompleteAll completes every lesson of the enrollment, one after the other.
func (s *Stack) CompleteAll(t testing.TB, student *User, enrollment uuid.UUID) {
	t.Helper()
	for _, k := range s.LessonKeys(t, student, enrollment) {
		s.CompleteLesson(t, student, enrollment, k)
	}
}

// Certificates lists the caller's certificates (GET /certificates).
func (s *Stack) Certificates(t testing.TB, student *User) []map[string]any {
	t.Helper()
	raw := call(t, http.StatusOK, "GET", s.CourseURL+"/api/v1/certificates", student.Token, nil)
	var r struct {
		Items []map[string]any `json:"items"`
	}
	decode(t, raw, &r)
	return r.Items
}

// Archive archives the course (202) and waits until the catalogue no longer
// shows it.
func (s *Stack) Archive(t testing.TB, inst *User, c *Course) {
	t.Helper()
	Eventually(t, time.Minute, "archive accepted", func() error {
		code, raw, err := Do("POST", s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/archive", inst.Token, nil)
		if err != nil {
			return err
		}
		if code != http.StatusAccepted {
			return Errf("HTTP %d %s", code, raw)
		}
		return nil
	})
	Eventually(t, 2*time.Minute, "course hidden from the catalogue", func() error {
		code, _, err := Do("GET", s.CourseURL+"/api/v1/courses/"+c.Slug, "", nil)
		if err != nil {
			return err
		}
		if code != http.StatusNotFound {
			return Errf("outline HTTP %d", code)
		}
		return nil
	})
}

// ---- analytics ----

// Platform is GET /analytics/platform.
type Platform struct {
	TotalStudents         int64   `json:"total_students"`
	TotalInstructors      int64   `json:"total_instructors"`
	TotalCoursesPublished int64   `json:"total_courses_published"`
	AvgCoursesPerStudent  float64 `json:"avg_courses_per_student"`
}

// CourseStats is GET /analytics/courses/{id}. TotalEnrollments counts every
// enrollment row, withdrawn ones included (active + completed + withdrawn);
// the completion rate is completed over those not withdrawn.
type CourseStats struct {
	TotalEnrollments  int64    `json:"enrollments"`
	ActiveEnrollments int64    `json:"active"`
	Completions       int64    `json:"completed"`
	Withdrawn         int64    `json:"withdrawn"`
	CompletionRate    float64  `json:"completion_rate"`
	AvgCompletionS    *float64 `json:"avg_seconds_to_complete"`
}

// Same compares two readings by value (AvgCompletionS is a pointer, so ==
// would compare addresses).
func (c CourseStats) Same(o CourseStats) bool {
	if (c.AvgCompletionS == nil) != (o.AvgCompletionS == nil) {
		return false
	}
	if c.AvgCompletionS != nil && *c.AvgCompletionS != *o.AvgCompletionS {
		return false
	}
	return c.TotalEnrollments == o.TotalEnrollments && c.ActiveEnrollments == o.ActiveEnrollments &&
		c.Completions == o.Completions && c.Withdrawn == o.Withdrawn && c.CompletionRate == o.CompletionRate
}

// PlatformStats reads the platform snapshot as user.
func (s *Stack) PlatformStats(t testing.TB, user *User) Platform {
	t.Helper()
	raw := call(t, http.StatusOK, "GET", s.AnalyticsURL+"/api/v1/analytics/platform", user.Token, nil)
	var p Platform
	decode(t, raw, &p)
	return p
}

// CourseStatsFor reads a course's stats as user (the instructor, an enrolled
// student or an admin; others get 404).
func (s *Stack) CourseStatsFor(t testing.TB, user *User, c *Course) CourseStats {
	t.Helper()
	raw := call(t, http.StatusOK, "GET", s.AnalyticsURL+"/api/v1/analytics/courses/"+c.ID.String(), user.Token, nil)
	var cs CourseStats
	decode(t, raw, &cs)
	return cs
}

// PopularCourses reads GET /analytics/popular-courses as user.
func (s *Stack) PopularCourses(t testing.TB, user *User) []struct {
	CourseID    string `json:"course_id"`
	Enrollments int64  `json:"enrollments"`
} {
	t.Helper()
	raw := call(t, http.StatusOK, "GET", s.AnalyticsURL+"/api/v1/analytics/popular-courses", user.Token, nil)
	var r struct {
		Items []struct {
			CourseID    string `json:"course_id"`
			Enrollments int64  `json:"enrollments"`
		} `json:"items"`
	}
	decode(t, raw, &r)
	return r.Items
}

// DailyEnrollments reads the per-day enrollment counts of a course.
func (s *Stack) DailyEnrollments(t testing.TB, user *User, c *Course) int64 {
	t.Helper()
	raw := call(t, http.StatusOK, "GET", s.AnalyticsURL+"/api/v1/analytics/courses/"+c.ID.String()+"/daily-enrollments", user.Token, nil)
	var r struct {
		Items []struct {
			Count int64 `json:"enrollments"`
		} `json:"items"`
	}
	decode(t, raw, &r)
	var n int64
	for _, it := range r.Items {
		n += it.Count
	}
	return n
}

// Issues reads GET /analytics/issues (admin) and returns the raw document.
func (s *Stack) Issues(t testing.TB) map[string]any {
	t.Helper()
	raw := call(t, http.StatusOK, "GET", s.AnalyticsURL+"/api/v1/analytics/issues", s.AdminToken(t), nil)
	var m map[string]any
	decode(t, raw, &m)
	return m
}

func mustUUID(t testing.TB, s string) uuid.UUID {
	t.Helper()
	id, err := uuid.Parse(s)
	if err != nil {
		t.Fatalf("not a uuid: %q", s)
	}
	return id
}

// userFromLogin reads the login answer's tokens and the user's id, name and role
// from GET /me (the tokens carry only the user and the session).
func (s *Stack) userFromLogin(email string, raw []byte) (*User, error) {
	var r struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.Unmarshal(raw, &r); err != nil || r.AccessToken == "" {
		return nil, fmt.Errorf("login %s: no token in %s", email, raw)
	}
	code, me, err := Do("GET", s.IdentityURL+"/api/v1/me", r.AccessToken, nil)
	if err != nil || code != http.StatusOK {
		return nil, fmt.Errorf("GET /me for %s: HTTP %d %s (err %v)", email, code, me, err)
	}
	var m struct {
		ID       string `json:"id"`
		FullName string `json:"full_name"`
		Role     string `json:"role"`
	}
	if err := json.Unmarshal(me, &m); err != nil {
		return nil, fmt.Errorf("decode /me %s: %w", me, err)
	}
	id, err := uuid.Parse(m.ID)
	if err != nil {
		return nil, fmt.Errorf("/me for %s: bad id in %s", email, me)
	}
	return &User{Email: email, ID: id, Name: m.FullName, Role: m.Role, Token: r.AccessToken, RefreshToken: r.RefreshToken}, nil
}

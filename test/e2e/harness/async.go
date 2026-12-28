package harness

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
)

// The async contract (owner decision 2026-12-28). A call that starts a
// workflow answers 202 at once. The body names the thing being changed and its
// status. The Location header is the status read, a path on the same service.
// The status read answers 200 with the current state: pending (or withdrawing,
// completing, deleting, ...) and then the final state, or rejected or failed
// with a reason code. The helpers here follow the Location until the state is
// final.

// StatusTimeout is how long a helper polls a status read for a final state.
const StatusTimeout = 2 * time.Minute

// RequestStatus is `last_request` on a status read: a request that has not
// changed the resource yet. Status is pending, rejected or failed; Reason is
// the error code (workflow_failed for failed).
type RequestStatus struct {
	Action  string `json:"action"`
	Status  string `json:"status"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// Settled reports whether the request ended without completing (rejected, or
// failed, which may have changed the resource: read it).
func (r *RequestStatus) Settled() bool {
	return r != nil && (r.Status == "rejected" || r.Status == "failed")
}

func (r *RequestStatus) String() string {
	if r == nil {
		return "none"
	}
	return fmt.Sprintf("%s %s %s %q", r.Action, r.Status, r.Reason, r.Message)
}

// Accepted checks that res is a 202 with a Location and returns the Location.
func Accepted(res *Response) (string, error) {
	if res.Status != http.StatusAccepted {
		return "", fmt.Errorf("HTTP %d %s, want 202", res.Status, res.Body)
	}
	loc := res.Header.Get("Location")
	if loc == "" {
		return "", fmt.Errorf("202 without a Location: %s", res.Body)
	}
	return loc, nil
}

// PollJSON GETs url as token until done returns true for a 200 body decoded
// into T, or timeout passes. A non-200 answer is polled again. It never
// fails the test, so goroutines can call it. It returns the last decoded body.
func PollJSON[T any](url, token string, timeout time.Duration, done func(T) bool) (T, error) {
	var last T
	err := WaitFor(timeout, func() error {
		res, err := DoFull("GET", url, token, nil, nil)
		if err != nil {
			return err
		}
		if res.Status != http.StatusOK {
			return Errf("GET %s: HTTP %d %s", url, res.Status, res.Body)
		}
		var v T
		if err := json.Unmarshal(res.Body, &v); err != nil {
			return Errf("decode %s: %v", res.Body, err)
		}
		last = v
		if done(v) {
			return nil
		}
		return Errf("GET %s: %s", url, res.Body)
	})
	return last, err
}

// postAccepted sends one request that starts a workflow under an id the
// request names (the enrollment, the course, the category, the lesson, or the
// Idempotency-Key). A 503 (Temporal could not take the start for a moment) is
// sent again: a start that did go through is joined under the same id. Do not
// use it for a call whose workflow id is fresh per request (PATCH
// /admin/users/{id}/role); use DoFull once. Any other answer is returned as it
// is.
func postAccepted(method, url, token string, body any, headers map[string]string) (*Response, error) {
	var out *Response
	err := WaitFor(45*time.Second, func() error {
		res, err := DoFull(method, url, token, body, headers)
		if err != nil {
			return err
		}
		out = res
		if res.Status == http.StatusServiceUnavailable {
			return Errf("HTTP 503 %s", res.Body)
		}
		return nil
	})
	if out == nil {
		return nil, err
	}
	return out, nil
}

// ---- instructor removes a student ----

// StudentStatus is GET /courses/{id}/students/{studentId}, the instructor's
// status read of a removal.
type StudentStatus struct {
	EnrollmentID string         `json:"enrollment_id"`
	Status       string         `json:"status"`
	LastRequest  *RequestStatus `json:"last_request"`
}

// StartRemoveStudent sends DELETE /courses/{id}/students/{studentId} once.
func (s *Stack) StartRemoveStudent(inst *User, c *Course, student uuid.UUID) (*Response, error) {
	return postAccepted("DELETE", s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/students/"+student.String(), inst.Token, nil, nil)
}

// RemoveStudent removes the student from the instructor's course (202) and
// polls the Location until the student is withdrawn.
func (s *Stack) RemoveStudent(t testing.TB, inst *User, c *Course, student uuid.UUID) {
	t.Helper()
	res, err := s.StartRemoveStudent(inst, c, student)
	if err != nil {
		t.Fatalf("remove student %s: %v", student, err)
	}
	loc, err := Accepted(res)
	if err != nil {
		t.Fatalf("remove student %s: %v", student, err)
	}
	last, err := PollJSON(s.CourseURL+loc, inst.Token, StatusTimeout, func(v StudentStatus) bool {
		return v.Status == "withdrawn" || v.LastRequest.Settled()
	})
	if err != nil || last.Status != "withdrawn" {
		t.Fatalf("removal of %s: %+v last_request %s (err %v), want withdrawn", student, last, last.LastRequest, err)
	}
}

// ---- unarchive ----

// OwnerCourse is the part of GET /courses/{id} (owner view) a status poll needs.
type OwnerCourse struct {
	Course struct {
		ID       string `json:"id"`
		Archived bool   `json:"archived"`
	} `json:"course"`
	LastRequest *RequestStatus `json:"last_request"`
}

// StartUnarchive sends POST /courses/{id}/unarchive once.
func (s *Stack) StartUnarchive(inst *User, c *Course) (*Response, error) {
	return postAccepted("POST", s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/unarchive", inst.Token, nil, nil)
}

// Unarchive asks to unarchive the course (202) and polls the Location (GET
// /courses/{id}) until course.archived is false.
func (s *Stack) Unarchive(t testing.TB, inst *User, c *Course) {
	t.Helper()
	res, err := s.StartUnarchive(inst, c)
	if err != nil {
		t.Fatalf("unarchive %s: %v", c.Slug, err)
	}
	loc, err := Accepted(res)
	if err != nil {
		t.Fatalf("unarchive %s: %v", c.Slug, err)
	}
	if err := s.AwaitUnarchived(inst, loc); err != nil {
		t.Fatalf("unarchive %s: %v", c.Slug, err)
	}
}

// AwaitUnarchived polls a course's owner view (loc, a path) until it is not
// archived. A refused or failed unarchive ends the poll with an error.
func (s *Stack) AwaitUnarchived(inst *User, loc string) error {
	last, err := PollJSON(s.CourseURL+loc, inst.Token, StatusTimeout, func(v OwnerCourse) bool {
		return !v.Course.Archived || v.LastRequest.Settled()
	})
	if err != nil || last.Course.Archived {
		return fmt.Errorf("still archived, last_request %s (err %v)", last.LastRequest, err)
	}
	return nil
}

// ---- category delete ----

// CategoryStatus is GET /admin/categories/{id}: active, deleting or deleted.
type CategoryStatus struct {
	ID          string         `json:"id"`
	Name        string         `json:"name"`
	Status      string         `json:"status"`
	LastRequest *RequestStatus `json:"last_request"`
}

// StartDeleteCategory sends DELETE /admin/categories/{id} once.
func (s *Stack) StartDeleteCategory(adminToken, id string) (*Response, error) {
	return postAccepted("DELETE", s.CourseURL+"/api/v1/admin/categories/"+id, adminToken, nil, nil)
}

// DeleteCategory deletes a category (202) and polls the Location until it is
// deleted.
func (s *Stack) DeleteCategory(t testing.TB, adminToken, id string) {
	t.Helper()
	res, err := s.StartDeleteCategory(adminToken, id)
	if err != nil {
		t.Fatalf("delete category %s: %v", id, err)
	}
	loc, err := Accepted(res)
	if err != nil {
		t.Fatalf("delete category %s: %v", id, err)
	}
	last, err := PollJSON(s.CourseURL+loc, adminToken, StatusTimeout, func(v CategoryStatus) bool {
		return v.Status == "deleted" || v.LastRequest.Settled()
	})
	if err != nil || last.Status != "deleted" {
		t.Fatalf("delete category %s: %+v last_request %s (err %v), want deleted", id, last, last.LastRequest, err)
	}
}

// ---- role change ----

// RoleChange is the outcome of PATCH /admin/users/{id}/role. HTTP is the
// PATCH's status: 200 for a no-op (nothing to change, no workflow), 202 when
// a role change started, or a refusal (Code). For a 202, Status is the final
// state of the status read (completed, rejected, failed) with Reason, Role
// and UserStatus.
type RoleChange struct {
	HTTP       int
	Code       string
	Body       string
	RequestID  string
	Status     string
	Reason     string
	Role       string
	UserStatus string
}

// RoleChangeStatus is GET /admin/users/{id}/role-changes/{requestId}.
type RoleChangeStatus struct {
	RequestID  string `json:"request_id"`
	Status     string `json:"status"`
	Reason     string `json:"reason"`
	Message    string `json:"message"`
	Role       string `json:"role"`
	UserStatus string `json:"user_status"`
}

// StartRoleChange sends PATCH /admin/users/{id}/role once. A 503 is returned,
// not sent again: each PATCH names a fresh request id, so a resend after a 503
// whose start did go through would start a second role change.
func (s *Stack) StartRoleChange(adminToken string, user uuid.UUID, role, status string) (*Response, error) {
	return DoFull("PATCH", s.IdentityURL+"/api/v1/admin/users/"+user.String()+"/role", adminToken,
		map[string]string{"role": role, "status": status}, nil)
}

// TryChangeRole changes a user's role and status and, on a 202, polls the
// Location until the change is completed, rejected or failed. It never fails
// the test.
func (s *Stack) TryChangeRole(adminToken string, user uuid.UUID, role, status string) (RoleChange, error) {
	res, err := s.StartRoleChange(adminToken, user, role, status)
	if err != nil {
		return RoleChange{}, err
	}
	out := RoleChange{HTTP: res.Status, Code: res.ErrorCode(), Body: string(res.Body)}
	if res.Status != http.StatusAccepted {
		return out, nil
	}
	loc, err := Accepted(res)
	if err != nil {
		return out, err
	}
	last, err := PollJSON(s.IdentityURL+loc, adminToken, StatusTimeout, func(v RoleChangeStatus) bool {
		return v.Status != "pending"
	})
	out.RequestID, out.Status, out.Reason, out.Role, out.UserStatus = last.RequestID, last.Status, last.Reason, last.Role, last.UserStatus
	return out, err
}

// Done reports whether the role and status are now what was asked: a no-op
// 200, or a 202 whose status read ended completed.
func (r RoleChange) Done() bool {
	return r.HTTP == http.StatusOK || (r.HTTP == http.StatusAccepted && r.Status == "completed")
}

// ChangeRole is TryChangeRole that fails the test unless the change is done.
func (s *Stack) ChangeRole(t testing.TB, adminToken string, user uuid.UUID, role, status string) RoleChange {
	t.Helper()
	r, err := s.TryChangeRole(adminToken, user, role, status)
	if err != nil || !r.Done() {
		t.Fatalf("change the role of %s to %s/%s: %+v (err %v), want 200 or 202 then completed", user, role, status, r, err)
	}
	return r
}

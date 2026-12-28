//go:build e2e

package e2e_test

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// The scenarios of this file walk the public API surface the flow scenarios
// do not: the authoring routes, the catalogue's filters and paging, the
// enrollment and certificate reads, the identity account routes and the admin
// lists, each with its refusals (validation, ownership, state). They were
// chosen from the E2E coverage report (docs/guides/testing.md, "E2E
// coverage"): each block here exercises service code no other scenario ran.

// api is a request helper that records a mismatch instead of stopping the
// scenario, so one run reports every wrong answer of a surface.
type api struct {
	t *testing.T
}

// call sends one request and checks the status (and, when code is not "",
// the error code). It returns the body.
func (a api) call(label, method, url, token string, body any, status int, code string) []byte {
	a.t.Helper()
	r, err := harness.DoFull(method, url, token, body, map[string]string{"Idempotency-Key": uuid.NewString()})
	if err != nil {
		a.t.Errorf("%s: %s %s: %v", label, method, url, err)
		return nil
	}
	if r.Status != status || (code != "" && r.ErrorCode() != code) {
		a.t.Errorf("%s: %s %s: HTTP %d %s, want %d %s", label, method, url, r.Status, r.Body, status, code)
	}
	return r.Body
}

// id reads the "id" (or another field) of a JSON body.
func field(raw []byte, name string) string {
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	if v, ok := m[name]; ok {
		return fmt.Sprint(v)
	}
	return ""
}

// page reads items and next_cursor of a page answer.
func pageOf(raw []byte) (int, string) {
	var p struct {
		Items      []json.RawMessage `json:"items"`
		NextCursor string            `json:"next_cursor"`
	}
	_ = json.Unmarshal(raw, &p)
	return len(p.Items), p.NextCursor
}

// TestE2E_S01_CourseAuthoringSurface walks course-api's authoring, catalogue,
// prerequisite, enrollment and certificate routes with their refusals.
//
// Steps and assertions, in order:
//  1. Categories: the public list; an admin creates one (201), a duplicate in
//     another letter case is 409 category_exists, a blank name 400, an
//     instructor 403; the fallback category cannot be deleted (409), an
//     unknown one is 404, a malformed id 400; deleting a used category moves
//     its course to the fallback (202; GET /admin/categories/{id} reads
//     active before and deleted after; an unknown id 404, an instructor 403;
//     the course's category is Misc).
//  2. Course creation refusals: a bad level and a zero seat limit (400), an
//     unknown category (404 category_not_found). Settings: PATCH changes the
//     category and the seat limit (200); another instructor gets 404; an
//     unknown category 404. The owner's and the admin's views (200), another
//     instructor's (404).
//  3. Modules and lessons of a draft: a blank title 400; rename and move a
//     module; a lesson's fields changed, moved to another module, an invalid
//     asset key 400, an unknown module 404, content that is not an object
//     400, a bad content type 400; delete a module (204, then 404); another
//     instructor's edits 404. Upload URLs: an unsupported type 400, too large
//     413, another instructor 404.
//  4. Drafts: a draft of a never-published course 409 not_published; a second
//     draft 409 draft_exists; GET draft/changes lists the removed lesson and
//     the active students; a publish that removes a lesson with students and
//     no confirmation is 409 removals_not_confirmed.
//  5. Prerequisites: added (201), again 409 prerequisite_exists, itself and a
//     ring 409 prerequisite_cycle, an unpublished or unknown course 404, an
//     archived one 409 prerequisite_archived; a student without it is refused
//     (202, then the status read says rejected prerequisite_not_met) and
//     admitted once it is completed; the
//     prerequisite cannot be deleted (409 is_prerequisite); removed (204),
//     removed again (404).
//  6. Enrollment switch: closed (200), an enrollment is refused (202, then
//     rejected enrollment_closed), a missing field 400, reopened (200).
//  7. The instructor's student list, paged by cursor (limit 1), a bad cursor
//     400, another instructor's 404; the instructor removes a student (202,
//     then GET /courses/{id}/students/{studentId} reads withdrawn), again
//     (404: no active enrollment to remove); that status read is 404 for
//     another instructor and for a student never enrolled.
//  8. Catalogue: list and search filtered by level and category and paged by
//     cursor; a bad level, a bad category id and a bad cursor are 400.
//  9. A student's enrollments paged by cursor; progress (200), another
//     student's (404); a second withdrawal 409; a completion on a withdrawn
//     enrollment 409; malformed ids 400. Certificates: the list paged, one
//     certificate by id (200), another student's (404); verify by code (200)
//     and an unknown code (404).
func TestE2E_S01_CourseAuthoringSurface(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	a := api{t}
	admin := s.Login(t, s.AdminEmail())
	inst, other := s.NewInstructor(t), s.NewInstructor(t)
	stu, stu2 := s.NewStudentNamed(t, "Surface One"), s.NewStudentNamed(t, "Surface Two")
	C, A := s.CourseURL+"/api/v1", s.CourseURL+"/api/v1/admin/categories"
	const misc = "01937000-0000-7000-8000-000000000004"

	// 1. Categories.
	if n, _ := pageOf(a.call("public category list", "GET", C+"/categories", "", nil, 200, "")); n < 4 {
		t.Errorf("public category list has %d items, want at least the 4 seeded", n)
	}
	catName := "E2E Category " + uuid.NewString()[:6]
	cat := field(a.call("admin creates a category", "POST", A, admin.Token, map[string]string{"name": "  " + catName + "  "}, 201, ""), "id")
	a.call("duplicate category in another case", "POST", A, admin.Token, map[string]string{"name": "e2e CATEGORY " + catName[13:]}, 409, "category_exists")
	a.call("blank category name", "POST", A, admin.Token, map[string]string{"name": "   "}, 400, "")
	a.call("instructor creates a category", "POST", A, inst.Token, map[string]string{"name": "Nope"}, 403, "")
	a.call("delete the fallback category", "DELETE", A+"/"+misc, admin.Token, nil, 409, "fallback_category")
	a.call("delete an unknown category", "DELETE", A+"/"+uuid.NewString(), admin.Token, nil, 404, "category_not_found")
	a.call("delete a malformed category id", "DELETE", A+"/x", admin.Token, nil, 400, "")

	// 2. Course creation and settings.
	a.call("bad level", "POST", C+"/courses", inst.Token, map[string]any{"title": "Bad", "level": "expert", "category_id": harness.EngineeringCategory}, 400, "")
	a.call("zero seat limit", "POST", C+"/courses", inst.Token, map[string]any{"title": "Bad", "level": "beginner", "category_id": harness.EngineeringCategory, "enrollment_limit": 0}, 400, "")
	a.call("unknown category", "POST", C+"/courses", inst.Token, map[string]any{"title": "Bad", "level": "beginner", "category_id": uuid.NewString()}, 404, "category_not_found")
	course := s.NewCourse(t, inst, 2, 0)
	cid := course.ID.String()
	a.call("settings", "PATCH", C+"/courses/"+cid, inst.Token, map[string]any{"category_id": cat, "enrollment_limit": 50}, 200, "")
	a.call("settings by another instructor", "PATCH", C+"/courses/"+cid, other.Token, map[string]any{"category_id": cat}, 404, "")
	a.call("settings with an unknown category", "PATCH", C+"/courses/"+cid, inst.Token, map[string]any{"category_id": uuid.NewString()}, 404, "category_not_found")
	a.call("settings with a malformed id", "PATCH", C+"/courses/x", inst.Token, map[string]any{"category_id": cat}, 400, "")
	a.call("owner view", "GET", C+"/courses/"+cid, inst.Token, nil, 200, "")
	a.call("admin view", "GET", C+"/courses/"+cid, admin.Token, nil, 200, "")
	a.call("another instructor's view", "GET", C+"/courses/"+cid, other.Token, nil, 404, "")

	// 3. Modules, lessons, upload URLs.
	a.call("module with a blank title", "POST", C+"/courses/"+cid+"/modules", inst.Token, map[string]any{"title": " ", "position": 1}, 400, "")
	m2 := field(a.call("second module", "POST", C+"/courses/"+cid+"/modules", inst.Token, map[string]any{"title": "Module 2", "position": 1}, 201, ""), "id")
	a.call("rename and move a module", "PATCH", C+"/modules/"+m2, inst.Token, map[string]any{"title": "Module Two", "position": 0}, 200, "")
	a.call("module title blank", "PATCH", C+"/modules/"+m2, inst.Token, map[string]any{"title": ""}, 400, "")
	a.call("unknown module", "PATCH", C+"/modules/"+uuid.NewString(), inst.Token, map[string]any{"title": "x"}, 404, "")
	a.call("another instructor's module", "PATCH", C+"/modules/"+m2, other.Token, map[string]any{"title": "x"}, 404, "")
	l1 := course.LessonIDs[0].String()
	a.call("lesson fields", "PATCH", C+"/lessons/"+l1, inst.Token, map[string]any{"title": "Lesson One", "content_type": "link", "content": map[string]string{"url": "https://example.test"}}, 200, "")
	a.call("lesson moved to another module", "PATCH", C+"/lessons/"+l1, inst.Token, map[string]any{"module_id": m2, "position": 0}, 200, "")
	a.call("lesson moved to an unknown module", "PATCH", C+"/lessons/"+l1, inst.Token, map[string]any{"module_id": uuid.NewString()}, 404, "")
	a.call("lesson with an invalid asset key", "PATCH", C+"/lessons/"+l1, inst.Token, map[string]any{"asset_key": "courses/x/y.mp4"}, 400, "invalid_asset_key")
	a.call("lesson with the asset cleared", "PATCH", C+"/lessons/"+l1, inst.Token, map[string]any{"asset_key": ""}, 200, "")
	a.call("lesson content not an object", "PATCH", C+"/lessons/"+l1, inst.Token, map[string]any{"content": "text"}, 400, "")
	a.call("lesson with a bad content type", "PATCH", C+"/lessons/"+l1, inst.Token, map[string]any{"content_type": "hologram"}, 400, "")
	a.call("another instructor's lesson", "PATCH", C+"/lessons/"+l1, other.Token, map[string]any{"title": "x"}, 404, "")
	a.call("unknown lesson", "DELETE", C+"/lessons/"+uuid.NewString(), inst.Token, nil, 404, "")
	a.call("lesson added to an unknown module", "POST", C+"/modules/"+uuid.NewString()+"/lessons", inst.Token, map[string]any{"title": "x", "content_type": "text", "content": map[string]string{"body": "x"}}, 404, "")
	a.call("lesson moved back", "PATCH", C+"/lessons/"+l1, inst.Token, map[string]any{"module_id": course.Module.String(), "position": 0}, 200, "")
	a.call("delete a module", "DELETE", C+"/modules/"+m2, inst.Token, nil, 204, "")
	a.call("delete it again", "DELETE", C+"/modules/"+m2, inst.Token, nil, 404, "")
	up := map[string]any{"course_id": cid, "file_name": "intro.exe", "content_type": "application/x-msdownload", "size": 10}
	a.call("upload URL of an unsupported type", "POST", C+"/assets/upload-url", inst.Token, up, 400, "")
	up["file_name"], up["content_type"], up["size"] = "intro.mp4", "video/mp4", int64(1)<<40
	a.call("upload URL too large", "POST", C+"/assets/upload-url", inst.Token, up, 413, "")
	up["size"] = 1000
	a.call("upload URL for another instructor's course", "POST", C+"/assets/upload-url", other.Token, up, 404, "")
	a.call("draft changes of a never-published course", "GET", C+"/courses/"+cid+"/draft/changes", inst.Token, nil, 200, "")
	a.call("draft of a never-published course", "POST", C+"/courses/"+cid+"/draft", inst.Token, nil, 409, "not_published")

	// 4. Publish; drafts; removals.
	s.StartPublish(t, inst, course)
	s.WaitPublished(t, inst, course)
	enr := s.Enroll(t, stu, course)
	d := newDraft(t, s, inst, course, "v2")
	a.call("second draft", "POST", C+"/courses/"+cid+"/draft", inst.Token, nil, 409, "draft_exists")
	a.call("remove a draft lesson", "DELETE", C+"/lessons/"+d.Lessons[len(d.Lessons)-1].String(), inst.Token, nil, 204, "")
	var ch struct {
		Removed []json.RawMessage `json:"lessons_removed"`
		Active  int64             `json:"active_students_affected"`
	}
	_ = json.Unmarshal(a.call("draft changes", "GET", C+"/courses/"+cid+"/draft/changes", inst.Token, nil, 200, ""), &ch)
	if len(ch.Removed) != 1 || ch.Active != 1 {
		t.Errorf("draft changes: %d removed, %d students affected; want 1 and 1", len(ch.Removed), ch.Active)
	}
	a.call("publish removals unconfirmed", "POST", C+"/courses/"+cid+"/publish", inst.Token, nil, 409, "removals_not_confirmed")
	a.call("publish by another instructor", "POST", C+"/courses/"+cid+"/publish", other.Token, nil, 404, "")
	a.call("publish status of another instructor's course", "GET", C+"/courses/"+cid+"/publish-status", other.Token, nil, 404, "")
	s.StartPublish(t, inst, course)
	s.WaitPublished(t, inst, course)

	// 5. Prerequisites.
	pre := s.PublishedCourse(t, inst, 1)
	unpublished := s.NewCourse(t, inst, 1, 0)
	arch := s.PublishedCourse(t, inst, 1)
	s.Archive(t, inst, arch)
	P := C + "/courses/" + cid + "/prerequisites"
	a.call("add a prerequisite", "POST", P, inst.Token, map[string]string{"prerequisite_id": pre.ID.String()}, 201, "")
	a.call("add it again", "POST", P, inst.Token, map[string]string{"prerequisite_id": pre.ID.String()}, 409, "prerequisite_exists")
	a.call("itself", "POST", P, inst.Token, map[string]string{"prerequisite_id": cid}, 409, "prerequisite_cycle")
	a.call("a ring", "POST", C+"/courses/"+pre.ID.String()+"/prerequisites", inst.Token, map[string]string{"prerequisite_id": cid}, 409, "prerequisite_cycle")
	a.call("an unpublished course", "POST", P, inst.Token, map[string]string{"prerequisite_id": unpublished.ID.String()}, 404, "")
	a.call("an unknown course", "POST", P, inst.Token, map[string]string{"prerequisite_id": uuid.NewString()}, 404, "")
	harness.Eventually(t, time.Minute, "the archived course's claim to clear", func() error {
		r, err := harness.DoFull("POST", P, inst.Token, map[string]string{"prerequisite_id": arch.ID.String()}, nil)
		if err != nil || r.ErrorCode() != "prerequisite_archived" {
			return harness.Errf("%+v (err %v)", r, err)
		}
		return nil
	})
	a.call("another instructor adds one", "POST", P, other.Token, map[string]string{"prerequisite_id": pre.ID.String()}, 404, "")
	if r, err := s.TryEnroll(stu2, course, ""); err != nil || !r.Rejected("prerequisite_not_met") {
		t.Errorf("enroll without the prerequisite: %+v (err %v), want 202 then rejected prerequisite_not_met", r, err)
	}
	pe := s.Enroll(t, stu2, pre)
	s.CompleteAll(t, stu2, pe)
	s.WaitEnrollment(t, stu2, pe, "completed")
	enr2 := s.Enroll(t, stu2, course)
	a.call("delete a prerequisite course", "DELETE", C+"/courses/"+pre.ID.String(), inst.Token, nil, 409, "is_prerequisite")
	a.call("remove the prerequisite", "DELETE", P+"/"+pre.ID.String(), inst.Token, nil, 204, "")
	a.call("remove it again", "DELETE", P+"/"+pre.ID.String(), inst.Token, nil, 404, "")

	// 6. Enrollment switch.
	E := C + "/courses/" + cid + "/enrollment"
	a.call("close enrollment", "PUT", E, inst.Token, map[string]any{"open": false}, 200, "")
	late := s.NewStudentNamed(t, "Late")
	if r, err := s.TryEnroll(late, course, ""); err != nil || !r.Rejected("enrollment_closed") {
		t.Errorf("enroll in a closed course: %+v (err %v), want 202 then rejected enrollment_closed", r, err)
	}
	a.call("switch without a value", "PUT", E, inst.Token, map[string]any{}, 400, "")
	a.call("switch by another instructor", "PUT", E, other.Token, map[string]any{"open": true}, 404, "")
	a.call("reopen enrollment", "PUT", E, inst.Token, map[string]any{"open": true}, 200, "")
	enrLate := s.Enroll(t, late, course)

	// 7. Students, removal.
	S := C + "/courses/" + cid + "/students"
	n, next := pageOf(a.call("students page 1", "GET", S+"?limit=1", inst.Token, nil, 200, ""))
	if n != 1 || next == "" {
		t.Errorf("students page 1: %d items, cursor %q; want 1 and a cursor", n, next)
	}
	if n, _ := pageOf(a.call("students page 2", "GET", S+"?limit=1&cursor="+url.QueryEscape(next), inst.Token, nil, 200, "")); n != 1 {
		t.Errorf("students page 2: %d items, want 1", n)
	}
	a.call("students with a bad cursor", "GET", S+"?cursor=!!", inst.Token, nil, 400, "")
	a.call("another instructor's students", "GET", S, other.Token, nil, 404, "")
	// 202, then GET /courses/{id}/students/{studentId} (the Location) turns
	// withdrawn.
	s.RemoveStudent(t, inst, course, late.ID)
	a.call("remove the student again", "DELETE", C+"/courses/"+cid+"/students/"+late.ID.String(), inst.Token, nil, 404, "")
	a.call("the removal's status read by another instructor", "GET", C+"/courses/"+cid+"/students/"+late.ID.String(), other.Token, nil, 404, "")
	a.call("the status read of a student never enrolled", "GET", C+"/courses/"+cid+"/students/"+other.ID.String(), inst.Token, nil, 404, "")
	s.WaitEnrollment(t, late, enrLate, "withdrawn")

	// 8. Catalogue.
	for _, base := range []string{C + "/courses?", C + "/courses/search?q=" + url.QueryEscape("E2E Course") + "&"} {
		n, next := pageOf(a.call("catalogue page 1", "GET", base+"limit=1&level=beginner", "", nil, 200, ""))
		if n != 1 || next == "" {
			t.Errorf("%s page 1: %d items, cursor %q; want 1 and a cursor", base, n, next)
		} else {
			a.call("catalogue page 2", "GET", base+"limit=1&level=beginner&cursor="+url.QueryEscape(next), "", nil, 200, "")
		}
		if n, _ := pageOf(a.call("catalogue by category", "GET", base+"category_id="+cat, "", nil, 200, "")); n != 1 {
			t.Errorf("%s in the new category: %d courses, want 1", base, n)
		}
		a.call("catalogue bad level", "GET", base+"level=expert", "", nil, 400, "")
		a.call("catalogue bad category", "GET", base+"category_id=x", "", nil, 400, "")
		a.call("catalogue bad cursor", "GET", base+"cursor=%7B", "", nil, 400, "")
	}
	a.call("outline of an unknown slug", "GET", C+"/courses/no-such-course-"+uuid.NewString()[:6], "", nil, 404, "")
	a.call("outline for an enrolled student", "GET", C+"/courses/"+course.Slug, stu.Token, nil, 200, "")

	// A used category is deleted: its course moves to the fallback.
	// 202, then GET /admin/categories/{id} (the Location) turns deleted.
	if st := field(a.call("a used category's status read", "GET", A+"/"+cat, admin.Token, nil, 200, ""), "status"); st != "active" {
		t.Errorf("a used category's status read says %q, want active", st)
	}
	s.DeleteCategory(t, admin.Token, cat)
	a.call("the status read of an unknown category", "GET", A+"/"+uuid.NewString(), admin.Token, nil, 404, "")
	a.call("a category's status read by an instructor", "GET", A+"/"+cat, inst.Token, nil, 403, "")
	var moved string
	if err := s.DB().Raw(`SELECT category_id::text FROM course.courses WHERE id = ?`, course.ID).Row().Scan(&moved); err != nil || moved != misc {
		t.Errorf("course category after its category was deleted: %q (err %v), want the fallback %s", moved, err, misc)
	}

	// 9. Enrollments and certificates.
	ER := C + "/enrollments"
	n, next = pageOf(a.call("enrollments page 1", "GET", ER+"?limit=1", stu2.Token, nil, 200, ""))
	if n != 1 || next == "" {
		t.Errorf("enrollments page 1: %d items, cursor %q", n, next)
	} else {
		a.call("enrollments page 2", "GET", ER+"?limit=1&cursor="+url.QueryEscape(next), stu2.Token, nil, 200, "")
	}
	a.call("enrollments bad cursor", "GET", ER+"?cursor=!!", stu2.Token, nil, 400, "")
	a.call("progress", "GET", ER+"/"+enr2.String()+"/progress", stu2.Token, nil, 200, "")
	a.call("another student's progress", "GET", ER+"/"+enr2.String()+"/progress", stu.Token, nil, 404, "")
	a.call("another student's enrollment", "GET", ER+"/"+enr2.String(), stu.Token, nil, 404, "")
	a.call("malformed enrollment id", "GET", ER+"/x", stu.Token, nil, 400, "")
	a.call("enroll without a course id", "POST", ER, stu.Token, map[string]any{}, 400, "")
	s.Withdraw(t, stu, enr)
	a.call("withdraw again", "POST", ER+"/"+enr.String()+"/withdraw", stu.Token, nil, 409, "enrollment_not_active")
	a.call("complete on a withdrawn enrollment", "POST", ER+"/"+enr.String()+"/lessons/"+course.LessonKeys[0].String()+"/complete", stu.Token, nil, 409, "enrollment_not_active")
	a.call("complete an unknown lesson", "POST", ER+"/"+enr2.String()+"/lessons/"+uuid.NewString()+"/complete", stu2.Token, nil, 404, "")
	a.call("complete with a malformed key", "POST", ER+"/"+enr2.String()+"/lessons/x/complete", stu2.Token, nil, 400, "")
	s.CompleteAll(t, stu2, enr2) // a second certificate, so the list has two pages
	s.WaitEnrollment(t, stu2, enr2, "completed")
	if r, err := s.TryEnroll(stu2, course, ""); err != nil || !r.Rejected("already_enrolled") {
		t.Errorf("enroll in a completed course: %+v (err %v), want 202 then rejected already_enrolled", r, err)
	}

	CT := C + "/certificates"
	var certs struct {
		Items []struct {
			ID   string `json:"id"`
			Code string `json:"verification_code"`
		} `json:"items"`
		NextCursor string `json:"next_cursor"`
	}
	_ = json.Unmarshal(a.call("certificates page 1", "GET", CT+"?limit=1", stu2.Token, nil, 200, ""), &certs)
	if len(certs.Items) != 1 || certs.NextCursor == "" {
		t.Fatalf("certificates page 1: %+v, want one certificate and a cursor", certs)
	}
	a.call("certificates page 2", "GET", CT+"?limit=1&cursor="+url.QueryEscape(certs.NextCursor), stu2.Token, nil, 200, "")
	a.call("certificates bad cursor", "GET", CT+"?cursor=!!", stu2.Token, nil, 400, "")
	a.call("one certificate", "GET", CT+"/"+certs.Items[0].ID, stu2.Token, nil, 200, "")
	a.call("another student's certificate", "GET", CT+"/"+certs.Items[0].ID, stu.Token, nil, 404, "")
	a.call("malformed certificate id", "GET", CT+"/x", stu.Token, nil, 400, "")
	a.call("verify a certificate", "GET", CT+"/verify/"+certs.Items[0].Code, "", nil, 200, "")
	a.call("verify an unknown code", "GET", CT+"/verify/AAAAAAAAAAAA", "", nil, 404, "")
}

// TestE2E_S03_StateRefusals: the refusals that depend on a flow being in
// progress, and the validation the binding cannot do.
//
// Steps and assertions:
//  1. Session cap (SESSION_MAX_PER_USER=3): the student already has the
//     session of its first login; four more logins make five, so the two
//     oldest end (the refresh of the first login and of the first of the
//     four is 401) and the newest three still refresh.
//  2. Validation in the services: a blank course title, a blank draft title,
//     a blank lesson title, lesson content over 64 KB (400 each); a module
//     position past the end is clamped (201).
//  3. A course with no lessons publishes and fails at the Validate step
//     (publish-status failed, step and reason given).
//  4. While a publish waits in Promote (the test holds the course's advisory
//     lock shared, so Promote's exclusive lock waits): a draft edit is 409
//     publish_running, a lesson added to the draft is 409, a second publish
//     answers 202 with the same run (already running); after the release the
//     publish goes live.
//  5. While a delete is in its withdraw batch (an enrollment row held): an
//     archive is 409 lifecycle_running, a second delete answers 202, an
//     unarchive is 409 lifecycle_running, a publish is 409; after the release
//     the course is gone and a further delete is 404.
func TestE2E_S03_StateRefusals(t *testing.T) {
	s := harness.Start(t, harness.Options{BinaryEnv: map[string]map[string]string{
		harness.IdentityAPI: {"SESSION_MAX_PER_USER": "3"},
	}})
	a := api{t}
	C := s.CourseURL + "/api/v1"
	inst := s.NewInstructor(t)
	stu := s.NewStudent(t)

	// 1. Session cap.
	var sessions []tokens
	for i := 0; i < 4; i++ {
		code, tk := loginRaw(s, stu.Email)
		if code != 200 {
			t.Fatalf("login %d: %d", i, code)
		}
		sessions = append(sessions, tk)
	}
	// Five sessions with a cap of 3: the first login's and sessions[0] end.
	if code, _, _ := refreshRaw(s, stu.RefreshToken); code != 401 {
		t.Errorf("the oldest session (beyond the cap of 3) refreshed: %d, want 401", code)
	}
	if code, _, raw := refreshRaw(s, sessions[0].Refresh); code != 401 {
		t.Errorf("the second-oldest session (beyond the cap of 3) refreshed: %d %s, want 401", code, raw)
	}
	for i, tk := range sessions[1:] {
		if code, _, raw := refreshRaw(s, tk.Refresh); code != 200 {
			t.Errorf("session %d of the newest three: refresh %d %s, want 200", i+2, code, raw)
		}
	}
	stu = s.Login(t, stu.Email)

	// 2. Validation.
	a.call("blank course title", "POST", C+"/courses", inst.Token, map[string]any{"title": "   ", "level": "beginner", "category_id": harness.EngineeringCategory}, 400, "")
	course := s.NewCourse(t, inst, 1, 0)
	cid := course.ID.String()
	a.call("blank lesson title", "POST", C+"/modules/"+course.Module.String()+"/lessons", inst.Token, map[string]any{"title": "  ", "content_type": "text", "content": map[string]string{"body": "x"}}, 400, "")
	big := map[string]string{"body": strings.Repeat("x", 70<<10)}
	a.call("lesson content over 64 KB", "POST", C+"/modules/"+course.Module.String()+"/lessons", inst.Token, map[string]any{"title": "Big", "content_type": "text", "content": big}, 400, "")
	a.call("module far past the end", "POST", C+"/courses/"+cid+"/modules", inst.Token, map[string]any{"title": "Last", "position": 999}, 201, "")
	a.call("lesson far past the end", "POST", C+"/modules/"+course.Module.String()+"/lessons", inst.Token, map[string]any{"title": "Tail", "position": 999, "content_type": "text", "content": map[string]string{"body": "x"}}, 201, "")

	// 3. Nothing to publish.
	empty := s.NewCourse(t, inst, 0, 0)
	s.StartPublish(t, inst, empty)
	harness.Eventually(t, 2*time.Minute, "the empty course's publish to fail", func() error {
		st := s.PublishState(t, inst, empty)
		if !strings.HasPrefix(st, "failed") || !strings.Contains(st, "no lessons") {
			return harness.Errf("publish-status %q", st)
		}
		return nil
	})

	// 4. A publish waiting in Promote.
	s.StartPublish(t, inst, course)
	s.WaitPublished(t, inst, course)
	draft := newDraft(t, s, inst, course, "Edited")
	a.call("blank draft title", "PATCH", C+"/courses/"+cid+"/draft", inst.Token, map[string]any{"title": " ", "level": "beginner"}, 400, "")
	lock := s.HoldRowLock(t, courseLockShared, course.ID)
	first := publishRaw(t, s, inst, course)
	s.WaitBlockedOn(t, exclusiveCourseLock, time.Minute)
	a.call("draft edit during a publish", "PATCH", C+"/courses/"+cid+"/draft", inst.Token, map[string]any{"title": "Again", "level": "beginner"}, 409, "publish_running")
	a.call("lesson added during a publish", "POST", C+"/modules/"+draft.Module.String()+"/lessons", inst.Token, map[string]any{"title": "x", "content_type": "text", "content": map[string]string{"body": "x"}}, 409, "")
	if again := publishRaw(t, s, inst, course); again != first {
		t.Errorf("second publish click: run %s, want the running %s", again, first)
	}
	lock.Release()
	s.WaitPublished(t, inst, course)

	// 5. A delete in its withdraw batch.
	victim := s.PublishedCourse(t, inst, 1)
	enr := s.Enroll(t, stu, victim)
	vid := victim.ID.String()
	held := s.HoldRowLock(t, `SELECT 1 FROM course.enrollments WHERE id = ? FOR UPDATE`, enr)
	a.call("delete", "DELETE", C+"/courses/"+vid, inst.Token, nil, 202, "")
	s.WaitBlockedOn(t, "FROM enrollments WHERE id", time.Minute)
	a.call("archive during a delete", "POST", C+"/courses/"+vid+"/archive", inst.Token, nil, 409, "lifecycle_running")
	a.call("delete again", "DELETE", C+"/courses/"+vid, inst.Token, nil, 202, "")
	a.call("unarchive during a delete", "POST", C+"/courses/"+vid+"/unarchive", inst.Token, nil, 409, "lifecycle_running")
	a.call("publish during a delete", "POST", C+"/courses/"+vid+"/publish", inst.Token, nil, 409, "")
	held.Release()
	harness.Eventually(t, 2*time.Minute, "the deleted course to be gone", func() error {
		if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ?`, victim.ID); n != 0 {
			return harness.Errf("still there")
		}
		return nil
	})
	a.call("delete a deleted course", "DELETE", C+"/courses/"+vid, inst.Token, nil, 404, "")
}

// TestE2E_S04_AuditAdminRefusals walks audit-api's operator routes (the
// failed-events list, detail and replay, and the audit log) with every query
// parameter refusal and the paging of the audit log.
//
// Assertions: each malformed filter, limit, cursor, id or time range is 400;
// an unknown event is 404 on the detail and on a replay; a student is 403;
// the audit log pages by cursor (limit 1) and filters by actor "system".
func TestE2E_S04_AuditAdminRefusals(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	a := api{t}
	admin := s.Login(t, s.AdminEmail())
	inst := s.NewInstructor(t) // a role change: one audit_log entry
	s.PublishedCourse(t, inst, 1)
	stu := s.NewStudent(t)
	s.WaitSettled(t, time.Minute)
	F := s.AuditURL + "/api/v1/admin/failed-events"
	L := s.AuditURL + "/api/v1/admin/audit-log"
	long := strings.Repeat("c", 129)

	a.call("failed events", "GET", F, admin.Token, nil, 200, "")
	a.call("parked", "GET", F+"?status=parked&consumer=analytics-aggregator&limit=5", admin.Token, nil, 200, "")
	a.call("replayed", "GET", F+"?status=replayed", admin.Token, nil, 200, "")
	a.call("bad status", "GET", F+"?status=lost", admin.Token, nil, 400, "")
	a.call("consumer too long", "GET", F+"?consumer="+long, admin.Token, nil, 400, "")
	a.call("limit 0", "GET", F+"?limit=0", admin.Token, nil, 400, "")
	a.call("limit not a number", "GET", F+"?limit=x", admin.Token, nil, 400, "")
	a.call("bad cursor", "GET", F+"?cursor=%21%21", admin.Token, nil, 400, "")
	a.call("detail, malformed id", "GET", F+"/x", admin.Token, nil, 400, "")
	a.call("detail, unknown event", "GET", F+"/"+uuid.NewString(), admin.Token, nil, 404, "")
	a.call("detail, consumer too long", "GET", F+"/"+uuid.NewString()+"?consumer="+long, admin.Token, nil, 400, "")
	a.call("replay, malformed id", "POST", F+"/x/replay", admin.Token, nil, 400, "")
	a.call("replay, unknown event", "POST", F+"/"+uuid.NewString()+"/replay", admin.Token, nil, 404, "")
	a.call("failed events as a student", "GET", F, stu.Token, nil, 403, "")
	a.call("failed events without a token", "GET", F, "", nil, 401, "")

	harness.Eventually(t, time.Minute, "two audit log entries", func() error {
		if n, _ := pageOf(a.call("audit log", "GET", L, admin.Token, nil, 200, "")); n < 2 {
			return harness.Errf("%d entries", n)
		}
		return nil
	})
	n, next := pageOf(a.call("audit log page 1", "GET", L+"?limit=1", admin.Token, nil, 200, ""))
	if n != 1 || next == "" {
		t.Errorf("audit log page 1: %d items, cursor %q", n, next)
	} else {
		a.call("audit log page 2", "GET", L+"?limit=1&cursor="+url.QueryEscape(next), admin.Token, nil, 200, "")
	}
	a.call("audit log by actor", "GET", L+"?actor="+admin.ID.String(), admin.Token, nil, 200, "")
	a.call("audit log by system", "GET", L+"?actor=system", admin.Token, nil, 200, "")
	a.call("audit log by resource", "GET", L+"?resource="+inst.ID.String(), admin.Token, nil, 200, "")
	a.call("audit log bad actor", "GET", L+"?actor=someone", admin.Token, nil, 400, "")
	a.call("audit log bad resource", "GET", L+"?resource=%00", admin.Token, nil, 400, "")
	a.call("audit log bad to", "GET", L+"?to=tomorrow", admin.Token, nil, 400, "")
	a.call("audit log to before from", "GET", L+"?from=2026-02-01&to=2026-01-01", admin.Token, nil, 400, "")
	a.call("audit log limit 0", "GET", L+"?limit=0", admin.Token, nil, 400, "")
	a.call("audit log bad cursor", "GET", L+"?cursor=%21%21", admin.Token, nil, 400, "")
	a.call("audit log as an instructor", "GET", L, inst.Token, nil, 403, "")
}

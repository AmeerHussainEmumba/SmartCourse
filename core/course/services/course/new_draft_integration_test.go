//go:build integration

// POST /courses/{id}/draft (DR-029, PRD UC-2): the entry point for editing a
// published course. Real Postgres and Redis, nothing mocked; the publish
// pipeline is driven through the activities as in the other tests here.
package course_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"

	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func wantAppErr(t *testing.T, err error, status int, code string) {
	t.Helper()
	var ae *apperrors.AppError
	if !errors.As(err, &ae) || ae.HTTPStatus != status || ae.Code != code {
		t.Fatalf("got %v, want %d %s", err, status, code)
	}
}

// publishedCourse creates a course with `modules` x `lessons`, publishes it and
// returns its ids.
func publishedCourse(t *testing.T, env *testenv.Env, svc *coursesvc.Service, instr uuid.UUID, slug string, modules, lessons int) (courseID, v1 uuid.UUID) {
	t.Helper()
	courseID, v1 = coursetest.NewCourse(t, svc, instr, slug, "Title "+slug)
	authorDraft(t, svc, courseID, instr, modules, lessons)
	if st := runPublishPipeline(t, svc, courseID, instr); st.State != "ready" {
		t.Fatalf("publish state %q", st.State)
	}
	return courseID, v1
}

func lessonKeys(t *testing.T, env *testenv.Env, versionID uuid.UUID) []string {
	t.Helper()
	var keys []string
	err := env.DB.Raw(`SELECT l.lesson_key::text FROM lessons l JOIN modules m ON m.id = l.module_id
		WHERE m.course_version_id = ? ORDER BY m.position, l.position`, versionID).Scan(&keys).Error
	if err != nil {
		t.Fatalf("lesson keys: %v", err)
	}
	return keys
}

func TestCreateDraft_CopiesTreeKeepsKeysAndLeavesLiveVersionAlone(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, v1 := publishedCourse(t, env, svc, instr, "newdraft-happy", 2, 3)

	before, err := svc.GetPublishedDetail(ctx, "newdraft-happy")
	if err != nil {
		t.Fatal(err)
	}
	liveKeys := lessonKeys(t, env, v1)
	if len(liveKeys) != 6 {
		t.Fatalf("live version has %d lessons, want 6", len(liveKeys))
	}

	got, err := svc.CreateDraft(ctx, courseID, instr)
	if err != nil {
		t.Fatalf("CreateDraft: %v", err)
	}
	v2 := uuid.MustParse(got.ID)
	if got.State != "draft" || got.Title != "Title newdraft-happy" {
		t.Fatalf("new draft = %+v", got)
	}

	// Course pointers: live unchanged, draft set, version number 2.
	c, _ := svc.GetCourse(ctx, courseID)
	if c.PublishedVersionID == nil || *c.PublishedVersionID != v1 || c.DraftVersionID == nil || *c.DraftVersionID != v2 {
		t.Fatalf("pointers published=%v draft=%v, want %s / %s", c.PublishedVersionID, c.DraftVersionID, v1, v2)
	}
	if n := count(t, env, `SELECT version_number FROM course_versions WHERE id = ?`, v2); n != 2 {
		t.Fatalf("version_number = %d, want 2", n)
	}

	// The tree is copied with the same module and lesson keys, new row ids.
	newKeys := lessonKeys(t, env, v2)
	if len(newKeys) != 6 {
		t.Fatalf("draft has %d lessons, want 6", len(newKeys))
	}
	for i := range liveKeys {
		if liveKeys[i] != newKeys[i] {
			t.Fatalf("lesson_key %d changed: %s -> %s", i, liveKeys[i], newKeys[i])
		}
	}
	if n := count(t, env, `SELECT count(*) FROM modules a JOIN modules b ON a.module_key = b.module_key AND a.id <> b.id
		WHERE a.course_version_id = ? AND b.course_version_id = ?`, v1, v2); n != 2 {
		t.Fatalf("%d modules share their module_key across versions, want 2", n)
	}
	if n := count(t, env, `SELECT count(*) FROM lessons l JOIN modules m ON m.id = l.module_id WHERE m.course_version_id IN (?, ?)
		AND l.id IN (SELECT l2.id FROM lessons l2 JOIN modules m2 ON m2.id = l2.module_id WHERE m2.course_version_id = ?)`, v1, v2, v1); n != 6 {
		t.Fatalf("live lessons changed identity: %d of 6 remain", n)
	}

	// Readers still see exactly the live version.
	after, err := svc.GetPublishedDetail(ctx, "newdraft-happy")
	if err != nil {
		t.Fatal(err)
	}
	if after.Version.ID != before.Version.ID || len(after.Modules) != 2 || after.Version.State != "ready" {
		t.Fatalf("live detail changed: %+v", after.Version)
	}

	// The draft is editable and publishes: v2 goes live, v1 is superseded, and
	// the lesson keys (which progress joins on) are unchanged.
	if _, err := svc.UpdateDraft(ctx, courseID, instr, apiv1.UpdateDraftRequest{Title: "Title v2", Description: "d v2"}); err != nil {
		t.Fatalf("UpdateDraft: %v", err)
	}
	if st := runPublishPipeline(t, svc, courseID, instr); st.State != "ready" {
		t.Fatalf("republish state %q", st.State)
	}
	live, _ := svc.GetPublishedDetail(ctx, "newdraft-happy")
	if live.Version.ID != v2.String() || live.Version.Title != "Title v2" || len(live.Modules) != 2 {
		t.Fatalf("after republish live = %+v (%d modules)", live.Version, len(live.Modules))
	}
	if n := count(t, env, `SELECT count(*) FROM course_versions WHERE id = ? AND state = 'superseded'`, v1); n != 1 {
		t.Fatal("v1 not superseded")
	}
}

func TestCreateDraft_SecondCallIsDraftExists(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, _ := publishedCourse(t, env, svc, instr, "newdraft-twice", 1, 1)
	if _, err := svc.CreateDraft(ctx, courseID, instr); err != nil {
		t.Fatal(err)
	}
	_, err := svc.CreateDraft(ctx, courseID, instr)
	wantAppErr(t, err, 409, "draft_exists")
	if n := count(t, env, `SELECT count(*) FROM course_versions WHERE course_id = ?`, courseID); n != 2 {
		t.Fatalf("%d versions, want 2", n)
	}
}

func TestCreateDraft_NotPublishedAndArchivedAreRefused(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)

	// Never published: it has a draft already, which is what to edit.
	fresh, _ := coursetest.NewCourse(t, svc, instr, "newdraft-fresh", "Fresh")
	_, err := svc.CreateDraft(ctx, fresh, instr)
	wantAppErr(t, err, 409, "draft_exists")

	// Never published and no draft pointer: nothing to copy from.
	if err := env.DB.Exec(`UPDATE courses SET draft_version_id = NULL WHERE id = ?`, fresh).Error; err != nil {
		t.Fatal(err)
	}
	_, err = svc.CreateDraft(ctx, fresh, instr)
	wantAppErr(t, err, 409, "not_published")

	// Archived.
	arch, _ := publishedCourse(t, env, svc, instr, "newdraft-archived", 1, 1)
	if err := svc.ArchiveCourse(ctx, arch, instr); err != nil {
		t.Fatal(err)
	}
	_, err = svc.CreateDraft(ctx, arch, instr)
	wantAppErr(t, err, 409, "course_archived")
	if n := count(t, env, `SELECT count(*) FROM course_versions WHERE course_id = ?`, arch); n != 1 {
		t.Fatalf("archived course gained a version: %d", n)
	}
}

func TestCreateDraft_NonOwnerAndUnknownCourseAreIndistinguishable(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	owner, other := coursetest.SeedInstructor(t, env), coursetest.SeedInstructor(t, env)
	courseID, _ := publishedCourse(t, env, svc, owner, "newdraft-owner", 1, 1)

	_, errOther := svc.CreateDraft(ctx, courseID, other)
	_, errUnknown := svc.CreateDraft(ctx, uuid.New(), other)
	wantAppErr(t, errOther, 404, "not_found")
	wantAppErr(t, errUnknown, 404, "not_found")
	if n := count(t, env, `SELECT count(*) FROM course_versions WHERE course_id = ?`, courseID); n != 1 {
		t.Fatalf("a non-owner created a version: %d versions", n)
	}
}

func TestCreateDraft_ConcurrentCallsMakeExactlyOneDraft(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, _ := publishedCourse(t, env, svc, instr, "newdraft-race", 2, 2)

	const n = 12
	var wg sync.WaitGroup
	results := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, results[i] = svc.CreateDraft(ctx, courseID, instr)
		}()
	}
	wg.Wait()
	created := 0
	for _, err := range results {
		if err == nil {
			created++
			continue
		}
		wantAppErr(t, err, 409, "draft_exists")
	}
	if created != 1 {
		t.Fatalf("%d calls created a draft, want exactly 1", created)
	}
	if v := count(t, env, `SELECT count(*) FROM course_versions WHERE course_id = ?`, courseID); v != 2 {
		t.Fatalf("%d versions, want 2", v)
	}
	if m := count(t, env, `SELECT count(*) FROM modules m JOIN course_versions v ON v.id = m.course_version_id
		WHERE v.course_id = ? AND v.version_number = 2`, courseID); m != 2 {
		t.Fatalf("draft has %d modules, want 2 (a half-copied tree?)", m)
	}
}

func TestCreateDraft_HTTP(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	r := coursetest.NewTestEngine(svc)
	instr := coursetest.SeedInstructor(t, env)
	courseID, _ := publishedCourse(t, env, svc, instr, "newdraft-http", 1, 1)
	path := "/api/v1/courses/" + courseID.String() + "/draft"

	if rec := coursetest.DoJSON(t, r, http.MethodPost, path, "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d, want 401", rec.Code)
	}
	if rec := coursetest.DoJSON(t, r, http.MethodPost, path, coursetest.BearerToken(t, uuid.New(), "student"), nil); rec.Code != http.StatusForbidden {
		t.Fatalf("student token: %d, want 403", rec.Code)
	}
	if rec := coursetest.DoJSON(t, r, http.MethodPost, "/api/v1/courses/not-a-uuid/draft", coursetest.BearerToken(t, instr, "instructor"), nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad id: %d, want 400", rec.Code)
	}
	if rec := coursetest.DoJSON(t, r, http.MethodPost, path, coursetest.BearerToken(t, uuid.New(), "instructor"), nil); rec.Code != http.StatusNotFound {
		t.Fatalf("another instructor: %d, want 404", rec.Code)
	}

	token := coursetest.BearerToken(t, instr, "instructor")
	rec := coursetest.DoJSON(t, r, http.MethodPost, path, token, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create draft: %d %s, want 201", rec.Code, rec.Body.String())
	}
	var v struct{ ID, State, Title string }
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil || v.State != "draft" || v.ID == "" {
		t.Fatalf("body %s (%v)", rec.Body.String(), err)
	}
	rec = coursetest.DoJSON(t, r, http.MethodPost, path, token, nil)
	var e struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &e)
	if rec.Code != http.StatusConflict || e.Code != "draft_exists" {
		t.Fatalf("second create: %d %s, want 409 draft_exists", rec.Code, rec.Body.String())
	}
}

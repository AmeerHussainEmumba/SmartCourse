//go:build integration

package course_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"

	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// CleanupFailedPublish removes what a failed publish left in the derived stores:
// the search-index row IndexSearch wrote and the cache key WarmCache wrote. These
// tests run it against real Postgres and Redis and check both what it removes and,
// as important, what it must never touch: the live version's row and key.

func versionCacheKey(courseID uuid.UUID, versionNumber int) string {
	return fmt.Sprintf("course:detail:%s:v%d", courseID, versionNumber)
}

func indexRows(t *testing.T, env *testenv.Env, courseID, versionID uuid.UUID) int64 {
	t.Helper()
	var n int64
	if err := env.DB.Raw(`SELECT count(*) FROM course_search_index WHERE course_id = ? AND version_id = ?`, courseID, versionID).Row().Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func keyExists(t *testing.T, env *testenv.Env, key string) bool {
	t.Helper()
	n, err := env.RDB.Exists(context.Background(), key).Result()
	if err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// writeLeftovers runs the two derived-store steps of a publish of versionID, as
// the workflow does before the promote.
func writeLeftovers(t *testing.T, svc *coursesvc.Service, courseID, versionID uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	outline, err := svc.BuildOutline(ctx, courseID, versionID)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.IndexSearch(ctx, outline); err != nil {
		t.Fatal(err)
	}
	if err := svc.WarmCache(ctx, outline); err != nil {
		t.Fatal(err)
	}
}

// A first publish that fails after IndexSearch and WarmCache leaves a row and a
// key; the cleanup removes both.
func TestCleanupFailedPublish_FirstPublish_RemovesTheIndexRowAndTheCacheKey(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, draft := coursetest.NewCourse(t, svc, instr, "cleanup-first", "Cleanup First")
	authorDraft(t, svc, courseID, instr, 1, 1)

	writeLeftovers(t, svc, courseID, draft)
	if err := flowtest.MarkFailed(svc, ctx, draft, "promote failed", "PromoteAndPublish"); err != nil {
		t.Fatal(err)
	}
	if indexRows(t, env, courseID, draft) != 1 || !keyExists(t, env, versionCacheKey(courseID, 1)) {
		t.Fatal("precondition: the failed publish must have left an index row and a cache key")
	}

	if err := svc.CleanupFailedPublish(ctx, draft); err != nil {
		t.Fatal(err)
	}

	if n := indexRows(t, env, courseID, draft); n != 0 {
		t.Errorf("%d index row(s) left after the cleanup, want 0", n)
	}
	if keyExists(t, env, versionCacheKey(courseID, 1)) {
		t.Error("the failed version's cache key is still there after the cleanup")
	}
}

// A failed REPUBLISH must never touch the live version: its row and its cache key
// stay, search still answers with the live title, and the failed version's own
// key is removed.
func TestCleanupFailedPublish_FailedRepublish_LeavesTheLiveVersionIntact(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, v1 := coursetest.NewCourse(t, svc, instr, "cleanup-live", "Walrus Basics")
	authorDraft(t, svc, courseID, instr, 1, 1)
	runPublishPipeline(t, svc, courseID, instr)
	if _, err := svc.GetPublishedDetail(ctx, "cleanup-live"); err != nil { // fills the live version's key
		t.Fatal(err)
	}
	v2 := startVersion2(t, env, courseID, "Narwhal Advanced")
	authorDraft(t, svc, courseID, instr, 1, 1)
	writeLeftovers(t, svc, courseID, v2)
	if err := flowtest.MarkFailed(svc, ctx, v2, "promote failed", "PromoteAndPublish"); err != nil {
		t.Fatal(err)
	}
	if !keyExists(t, env, versionCacheKey(courseID, 1)) || !keyExists(t, env, versionCacheKey(courseID, 2)) {
		t.Fatal("precondition: the live key and the failed version's key must both exist")
	}

	if err := svc.CleanupFailedPublish(ctx, v2); err != nil {
		t.Fatal(err)
	}

	if indexRows(t, env, courseID, v1) != 1 {
		t.Error("the live version's index row was removed")
	}
	if !keyExists(t, env, versionCacheKey(courseID, 1)) {
		t.Error("the live version's cache key was removed")
	}
	if keyExists(t, env, versionCacheKey(courseID, 2)) {
		t.Error("the failed version's cache key survived the cleanup")
	}
	if n := indexRows(t, env, courseID, v2); n != 0 {
		t.Errorf("%d index row(s) of the failed version left", n)
	}
	res, err := svc.SearchCourses(ctx, "Walrus", 10)
	if err != nil || len(res) != 1 {
		t.Fatalf("search for the live title = %d result(s), err %v, want 1", len(res), err)
	}
	if d, err := svc.GetPublishedDetail(ctx, "cleanup-live"); err != nil || d.Version.ID != v1.String() {
		t.Fatalf("the live detail = %+v, err %v, want version %s", d, err, v1)
	}
}

// Only a version that is publish_failed is cleaned: a version still being
// published (or republished after the failure) keeps what its steps wrote.
func TestCleanupFailedPublish_VersionNotFailed_IsUntouched(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, draft := coursetest.NewCourse(t, svc, instr, "cleanup-guard", "Cleanup Guard")
	authorDraft(t, svc, courseID, instr, 1, 1)

	writeLeftovers(t, svc, courseID, draft) // the version is a draft, not publish_failed

	if err := svc.CleanupFailedPublish(ctx, draft); err != nil {
		t.Fatal(err)
	}
	if indexRows(t, env, courseID, draft) != 1 || !keyExists(t, env, versionCacheKey(courseID, 1)) {
		t.Error("the cleanup removed the leftovers of a version that has not failed")
	}
}

// Temporal runs an activity at least once and the workflow retries it: a second
// call, and a call for a version that does not exist, are no-ops without error.
func TestCleanupFailedPublish_IsIdempotent_AndUnknownVersionIsANoop(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, draft := coursetest.NewCourse(t, svc, instr, "cleanup-twice", "Cleanup Twice")
	authorDraft(t, svc, courseID, instr, 1, 1)
	writeLeftovers(t, svc, courseID, draft)
	if err := flowtest.MarkFailed(svc, ctx, draft, "warm cache failed", "WarmCache"); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2; i++ {
		if err := svc.CleanupFailedPublish(ctx, draft); err != nil {
			t.Fatalf("call %d: %v", i+1, err)
		}
	}
	if err := svc.CleanupFailedPublish(ctx, uuid.New()); err != nil {
		t.Fatalf("unknown version: %v", err)
	}
	if indexRows(t, env, courseID, draft) != 0 || keyExists(t, env, versionCacheKey(courseID, 1)) {
		t.Error("leftovers remain after the cleanup")
	}
}

// A failure of the first publish leaves the course out of search again: the
// regression the original F-08 work already guarded, now true without relying on
// the join alone.
func TestCleanupFailedPublish_FailedFirstPublish_CourseIsNotInSearch(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := newTestService(env)
	ctx := context.Background()
	instr := coursetest.SeedInstructor(t, env)
	courseID, draft := coursetest.NewCourse(t, svc, instr, "cleanup-search", "Zebra Cleanup Quantum")
	authorDraft(t, svc, courseID, instr, 1, 1)
	writeLeftovers(t, svc, courseID, draft)
	if err := flowtest.MarkFailed(svc, ctx, draft, "promote failed", "PromoteAndPublish"); err != nil {
		t.Fatal(err)
	}
	if err := svc.CleanupFailedPublish(ctx, draft); err != nil {
		t.Fatal(err)
	}
	var total int64
	if err := env.DB.Raw(`SELECT count(*) FROM course_search_index WHERE course_id = ?`, courseID).Row().Scan(&total); err != nil {
		t.Fatal(err)
	}
	if total != 0 {
		t.Errorf("%d row(s) for the course remain in course_search_index, want none", total)
	}
}

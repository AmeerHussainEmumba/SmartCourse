//go:build integration

// RepairDerivedData against real Postgres and Redis (ADR-0025 amendment, AD-4
// in docs/plans/week-3-acceptance-matrix.md). Courses are published through
// the same Service methods the publish activities forward to, then a derived
// document is damaged by hand and the job must put back exactly what publish
// wrote.
package course_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// repairEnv is a course service over the svc_course role with a Redis, plus a
// superuser connection for observing the database.
type repairEnv struct {
	env   *testenv.Env
	admin *gorm.DB
	svc   *coursesvc.Service
	instr uuid.UUID
}

func newRepairEnv(t *testing.T) *repairEnv {
	t.Helper()
	env := testenv.Setup(t)
	admin := env.DB
	env.DB = env.ServiceDB(t, "course")
	return &repairEnv{env: env, admin: admin, svc: newTestService(env), instr: coursetest.SeedInstructor(t, env)}
}

// publish creates a course with one module of one lesson and publishes it.
func (r *repairEnv) publish(t *testing.T, slug, title string) uuid.UUID {
	t.Helper()
	id, _ := coursetest.NewCourse(t, r.svc, r.instr, slug, title)
	authorDraft(t, r.svc, id, r.instr, 1, 1)
	runPublishPipeline(t, r.svc, id, r.instr)
	return id
}

func detailKey(courseID uuid.UUID, n int) string {
	return fmt.Sprintf("course:detail:%s:v%d", courseID, n)
}

// indexRow is course_search_index as stored, search_vector as text.
type indexRow struct {
	CourseID        uuid.UUID
	VersionID       uuid.UUID
	Title           string
	Description     string
	InstructorName  string
	Category        *string
	Level           *string
	Tags            pq.StringArray `gorm:"type:text[]"`
	EnrollmentCount int
	SearchVector    string
	IndexedAt       time.Time
}

func (r *repairEnv) indexRow(t *testing.T, courseID uuid.UUID) (indexRow, bool) {
	t.Helper()
	var rows []indexRow
	err := r.env.DB.Raw(`SELECT course_id, version_id, title, description, instructor_name, category, level, tags,
		enrollment_count, search_vector::text AS search_vector, indexed_at FROM course_search_index WHERE course_id = ?`, courseID).Scan(&rows).Error
	if err != nil {
		t.Fatalf("read index row: %v", err)
	}
	if len(rows) == 0 {
		return indexRow{}, false
	}
	return rows[0], true
}

func (r *repairEnv) cache(t *testing.T, key string) []byte {
	t.Helper()
	b, err := r.env.RDB.Get(context.Background(), key).Bytes()
	if err != nil {
		t.Fatalf("read cache key %s: %v", key, err)
	}
	return b
}

func (r *repairEnv) run(t *testing.T) coursesvc.RepairResult {
	t.Helper()
	res, err := r.svc.RepairDerivedData(context.Background())
	if err != nil {
		t.Fatalf("RepairDerivedData: %v (%+v)", err, res)
	}
	return res
}

func sameRow(t *testing.T, got, want indexRow) {
	t.Helper()
	got.IndexedAt, want.IndexedAt = time.Time{}, time.Time{}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("index row\n got  %+v\n want %+v", got, want)
	}
}

// AD-4: corrupt one course_search_index row and one cache key, run the job,
// and both match the published version again.
func TestRepairDerivedData_RepairsCorruptedSearchRowAndCacheKey(t *testing.T) {
	r := newRepairEnv(t)
	ctx := context.Background()
	id := r.publish(t, "ad4-primary", "AD4 Primary")
	key := detailKey(id, 1)

	wantRow, ok := r.indexRow(t, id)
	if !ok {
		t.Fatal("publish wrote no index row")
	}
	wantCache := r.cache(t, key)

	// Damage one search row (wrong title, description and vector) and one cache entry.
	if err := r.env.DB.Exec(`UPDATE course_search_index SET title = 'Hijacked', description = 'spam spam',
		search_vector = to_tsvector('english', 'spam') WHERE course_id = ?`, id).Error; err != nil {
		t.Fatal(err)
	}
	if err := r.env.RDB.Set(ctx, key, `{"version":{"id":"not-the-published-version","title":"Hijacked"},"modules":[]}`, time.Hour).Err(); err != nil {
		t.Fatal(err)
	}

	res := r.run(t)
	if res.IndexRewritten != 1 || res.CacheRewritten != 1 || res.IndexAdded != 0 || res.IndexRemoved != 0 || res.CacheEvicted != 0 || res.Errors != 0 {
		t.Fatalf("result = %+v, want one index row and one cache key rewritten", res)
	}

	gotRow, _ := r.indexRow(t, id)
	sameRow(t, gotRow, wantRow)
	if got := r.cache(t, key); string(got) != string(wantCache) {
		t.Fatalf("cache entry not restored to what publish wrote\n got  %s\n want %s", got, wantCache)
	}
	if ttl := r.env.RDB.TTL(ctx, key).Val(); ttl <= 0 || ttl > 24*time.Hour {
		t.Fatalf("restored entry ttl = %v, want within (0, 24h]", ttl)
	}
	// And it is what readers get.
	d, err := r.svc.GetPublishedDetail(ctx, "ad4-primary")
	if err != nil || d.Version.Title != "AD4 Primary" || len(d.Modules) != 1 {
		t.Fatalf("detail after repair: %v %+v", err, d)
	}
	if res, err := r.svc.SearchCourses(ctx, "Hijacked", 10); err != nil || len(res) != 0 {
		t.Fatalf("search still finds the corrupted title: %v %+v", err, res)
	}
}

func TestRepairDerivedData_AddsMissingIndexRowAndCacheEntry(t *testing.T) {
	r := newRepairEnv(t)
	ctx := context.Background()
	id := r.publish(t, "missing-both", "Missing Both")
	want, _ := r.indexRow(t, id)
	wantCache := r.cache(t, detailKey(id, 1))
	r.env.DB.Exec(`DELETE FROM course_search_index WHERE course_id = ?`, id)
	r.env.RDB.Del(ctx, detailKey(id, 1))

	res := r.run(t)
	if res.IndexAdded != 1 || res.IndexRewritten != 0 || res.CacheRewritten != 1 {
		t.Fatalf("result = %+v", res)
	}
	got, ok := r.indexRow(t, id)
	if !ok {
		t.Fatal("index row not added")
	}
	sameRow(t, got, want)
	if b := r.cache(t, detailKey(id, 1)); string(b) != string(wantCache) {
		t.Fatalf("cache not restored: %s", b)
	}
}

// Each indexed field is repaired, including a row that points at another version.
func TestRepairDerivedData_RewritesEveryKindOfIndexDrift(t *testing.T) {
	r := newRepairEnv(t)
	for name, corrupt := range map[string]string{
		"version":    `version_id = gen_random_uuid()`,
		"category":   `category = 'wrong'`,
		"level":      `level = 'wrong'`,
		"tags":       `tags = ARRAY['wrong']`,
		"instructor": `instructor_name = 'Somebody Else'`,
		"vector":     `search_vector = to_tsvector('english', 'x')`,
		"title":      `title = 'x'`,
		"desc":       `description = 'x'`,
	} {
		t.Run(name, func(t *testing.T) {
			id := r.publish(t, "drift-"+name, "Drift "+name)
			want, _ := r.indexRow(t, id)
			if err := r.env.DB.Exec(`UPDATE course_search_index SET `+corrupt+` WHERE course_id = ?`, id).Error; err != nil {
				t.Fatal(err)
			}
			if res := r.run(t); res.IndexRewritten != 1 {
				t.Fatalf("result = %+v, want one rewrite", res)
			}
			got, _ := r.indexRow(t, id)
			sameRow(t, got, want)
		})
	}
}

func TestRepairDerivedData_RemovesIndexRowsOfArchivedAndUnpublishedCourses(t *testing.T) {
	r := newRepairEnv(t)
	ctx := context.Background()
	keep := r.publish(t, "orphan-keep", "Orphan Keep")
	keepRow, _ := r.indexRow(t, keep)

	archived := r.publish(t, "orphan-archived", "Orphan Archived")
	if err := r.svc.ArchiveCourse(ctx, archived, r.instr); err != nil {
		t.Fatal(err)
	}
	draftOnly, draftVersion := coursetest.NewCourse(t, r.svc, r.instr, "orphan-draft", "Orphan Draft")
	if err := r.env.DB.Exec(`INSERT INTO course_search_index (course_id, version_id, title, description, instructor_name, search_vector)
		VALUES (?, ?, 'Orphan Draft', 'd', 'x', to_tsvector('english', 'orphan'))`, draftOnly, draftVersion).Error; err != nil {
		t.Fatal(err)
	}

	res := r.run(t)
	if res.IndexRemoved != 2 || res.IndexRewritten != 0 || res.IndexAdded != 0 {
		t.Fatalf("result = %+v, want two rows removed", res)
	}
	for _, id := range []uuid.UUID{archived, draftOnly} {
		if _, ok := r.indexRow(t, id); ok {
			t.Fatalf("orphan row of %s still there", id)
		}
	}
	got, ok := r.indexRow(t, keep)
	if !ok {
		t.Fatal("the published course's row was removed")
	}
	sameRow(t, got, keepRow)
	// The archived course's cache entry goes with it.
	if n := r.env.RDB.Exists(ctx, detailKey(archived, 1)).Val(); n != 0 {
		t.Fatalf("archived course's cache entry survived")
	}
	if n := r.env.RDB.Exists(ctx, detailKey(keep, 1)).Val(); n != 1 {
		t.Fatalf("published course's cache entry was evicted")
	}
}

// Entries are keyed by version number, so a "stale pointer" is an entry of a
// superseded version next to a missing one for the published version.
func TestRepairDerivedData_StaleVersionCacheEntries(t *testing.T) {
	r := newRepairEnv(t)
	ctx := context.Background()
	id := r.publish(t, "stale-ptr", "Stale V1")
	v2 := startVersion2(t, r.env, id, "Stale V2")
	_ = v2
	authorDraft(t, r.svc, id, r.instr, 3, 1)
	runPublishPipeline(t, r.svc, id, r.instr)
	wantV2 := r.cache(t, detailKey(id, 2))

	// v1's entry is still there (publish never deletes it); the published v2
	// entry is lost; a v3 entry exists for a version that is not promoted.
	r.env.RDB.Set(ctx, detailKey(id, 1), "stale v1", time.Hour)
	r.env.RDB.Del(ctx, detailKey(id, 2))
	r.env.RDB.Set(ctx, detailKey(id, 3), "future v3", time.Hour)

	res := r.run(t)
	if res.CacheRewritten != 1 || res.CacheEvicted != 1 {
		t.Fatalf("result = %+v, want v2 rewritten and v1 evicted", res)
	}
	if n := r.env.RDB.Exists(ctx, detailKey(id, 1)).Val(); n != 0 {
		t.Fatal("the superseded v1 entry was kept")
	}
	if b := r.cache(t, detailKey(id, 2)); string(b) != string(wantV2) {
		t.Fatalf("v2 entry not restored: %s", b)
	}
	if b := r.cache(t, detailKey(id, 3)); string(b) != "future v3" {
		t.Fatalf("an entry of a version not promoted yet was touched: %s", b)
	}
	if d, err := r.svc.GetPublishedDetail(ctx, "stale-ptr"); err != nil || d.Version.Title != "Stale V2" || len(d.Modules) != 3 {
		t.Fatalf("reader after repair: %v %+v", err, d)
	}
	// The index points at v2 as publish wrote it.
	row, _ := r.indexRow(t, id)
	if row.Title != "Stale V2" {
		t.Fatalf("index row = %+v", row)
	}
}

// A cache entry that parses but belongs to different content is rewritten, and
// one without a TTL is given one back.
func TestRepairDerivedData_RewritesDifferentContentAndNoTTLEntries(t *testing.T) {
	r := newRepairEnv(t)
	ctx := context.Background()
	a := r.publish(t, "cache-diff", "Cache Diff")
	b := r.publish(t, "cache-nottl", "Cache No TTL")
	wantA, wantB := r.cache(t, detailKey(a, 1)), r.cache(t, detailKey(b, 1))
	// a: another course's payload (valid JSON, wrong content); b: right payload, persisted.
	r.env.RDB.Set(ctx, detailKey(a, 1), wantB, time.Hour)
	r.env.RDB.Set(ctx, detailKey(b, 1), wantB, 0)

	res := r.run(t)
	if res.CacheRewritten != 2 {
		t.Fatalf("result = %+v, want both rewritten", res)
	}
	if got := r.cache(t, detailKey(a, 1)); string(got) != string(wantA) {
		t.Fatalf("a not restored: %s", got)
	}
	if ttl := r.env.RDB.TTL(ctx, detailKey(b, 1)).Val(); ttl <= 0 {
		t.Fatalf("b still has no ttl: %v", ttl)
	}
}

func TestRepairDerivedData_EvictsCacheOfUnpublishedArchivedAndDeletedCourses(t *testing.T) {
	r := newRepairEnv(t)
	ctx := context.Background()
	draft, _ := coursetest.NewCourse(t, r.svc, r.instr, "evict-draft", "Evict Draft")
	inFlight, inFlightVersion := coursetest.NewCourse(t, r.svc, r.instr, "evict-inflight", "Evict In Flight")
	if err := r.env.DB.Exec(`UPDATE course_versions SET state = 'publishing' WHERE id = ?`, inFlightVersion).Error; err != nil {
		t.Fatal(err)
	}
	gone := uuid.New()
	for _, id := range []uuid.UUID{draft, inFlight, gone} {
		r.env.RDB.Set(ctx, detailKey(id, 1), "x", time.Hour)
	}
	r.env.RDB.Set(ctx, "course:detail:not-a-course-key", "x", time.Hour)

	res := r.run(t)
	if res.CacheEvicted != 2 {
		t.Fatalf("result = %+v, want the draft's and the deleted course's entries evicted", res)
	}
	for _, id := range []uuid.UUID{draft, gone} {
		if r.env.RDB.Exists(ctx, detailKey(id, 1)).Val() != 0 {
			t.Fatalf("entry of %s survived", id)
		}
	}
	if r.env.RDB.Exists(ctx, detailKey(inFlight, 1)).Val() != 1 {
		t.Fatal("the entry an in-flight first publish warmed was evicted")
	}
	if r.env.RDB.Exists(ctx, "course:detail:not-a-course-key").Val() != 1 {
		t.Fatal("a key that is not a course-detail key was touched")
	}
}

func TestRepairDerivedData_IsIdempotentAndIgnoresLiveCounters(t *testing.T) {
	r := newRepairEnv(t)
	ctx := context.Background()
	id := r.publish(t, "idem", "Idempotent")
	other := r.publish(t, "idem-2", "Idempotent Two")

	// Nothing drifted, and an enrollment moved the live counter: nothing to do.
	r.env.DB.Exec(`UPDATE courses SET enrollment_count = 7 WHERE id = ?`, id)
	if res := r.run(t); res.Repaired() != 0 || res.Errors != 0 {
		t.Fatalf("run on a healthy system changed things: %+v", res)
	}

	r.env.DB.Exec(`UPDATE course_search_index SET title = 'x' WHERE course_id = ?`, id)
	r.env.RDB.Set(ctx, detailKey(other, 1), "garbage", time.Hour)
	if res := r.run(t); res.IndexRewritten != 1 || res.CacheRewritten != 1 {
		t.Fatalf("first run = %+v", res)
	}
	rowAfter, _ := r.indexRow(t, id)
	cacheAfter := r.cache(t, detailKey(other, 1))

	res := r.run(t)
	if res.Repaired() != 0 || res.Errors != 0 {
		t.Fatalf("second run repaired %+v, want nothing", res)
	}
	again, _ := r.indexRow(t, id)
	if !again.IndexedAt.Equal(rowAfter.IndexedAt) {
		t.Fatal("second run rewrote a healthy row (indexed_at moved)")
	}
	if string(r.cache(t, detailKey(other, 1))) != string(cacheAfter) {
		t.Fatal("second run rewrote a healthy cache entry")
	}
}

// Two workers ticking together: no error, every drift repaired exactly once.
func TestRepairDerivedData_ConcurrentRuns(t *testing.T) {
	r := newRepairEnv(t)
	var ids []uuid.UUID
	for i := 0; i < 4; i++ {
		id := r.publish(t, fmt.Sprintf("conc-%d", i), fmt.Sprintf("Concurrent %d", i))
		ids = append(ids, id)
		r.env.DB.Exec(`UPDATE course_search_index SET title = 'x' WHERE course_id = ?`, id)
		r.env.RDB.Set(context.Background(), detailKey(id, 1), "garbage", time.Hour)
	}
	const workers = 4
	results := make([]coursesvc.RepairResult, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i], errs[i] = r.svc.RepairDerivedData(context.Background())
		}()
	}
	close(start)
	wg.Wait()

	var rewritten, cache int
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("run %d: %v", i, errs[i])
		}
		rewritten += results[i].IndexRewritten
		cache += results[i].CacheRewritten
	}
	if rewritten != len(ids) || cache != len(ids) {
		t.Fatalf("repaired %d rows and %d cache entries across the runs, want %d of each: %+v", rewritten, cache, len(ids), results)
	}
	for i, id := range ids {
		if row, _ := r.indexRow(t, id); row.Title != fmt.Sprintf("Concurrent %d", i) {
			t.Fatalf("course %d row = %+v", i, row)
		}
	}
}

// A run that finds the advisory lock held does nothing.
func TestRepairDerivedData_SkipsWhileAnotherRunHoldsTheLock(t *testing.T) {
	r := newRepairEnv(t)
	id := r.publish(t, "locked", "Locked")
	r.env.DB.Exec(`UPDATE course_search_index SET title = 'x' WHERE course_id = ?`, id)

	holder := r.env.ServiceDB(t, "course")
	locked, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- holder.Transaction(func(tx *gorm.DB) error {
			if err := tx.Exec(`SELECT pg_advisory_xact_lock(?)`, int64(0x534343525052)).Error; err != nil { // "SCCRPR", repairLockKey
				return err
			}
			close(locked)
			<-release
			return nil
		})
	}()
	<-locked
	res, err := r.svc.RepairDerivedData(context.Background())
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err != nil || !res.Skipped || res.Repaired() != 0 {
		t.Fatalf("run under a held lock: %+v, %v", res, err)
	}
	if row, _ := r.indexRow(t, id); row.Title != "x" {
		t.Fatal("a skipped run changed the row")
	}
	if res := r.run(t); res.IndexRewritten != 1 {
		t.Fatalf("the next run did not repair: %+v", res)
	}
}

// waitForBlockedRepair waits until a RepairDerivedData transaction is queued
// behind the test's lock on the course row.
func waitForBlockedRepair(t *testing.T, admin *gorm.DB) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		if err := admin.Raw(`SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query ILIKE '%FOR SHARE%'`).Scan(&n).Error; err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("the repair never queued behind the course row lock")
}

// A row that is promoted while the run is working is not overwritten with the
// version the run listed: the run waits for the promotion, then sees the new
// published version, whose row and cache entry are already right.
func TestRepairDerivedData_DoesNotClobberARowPromotedDuringTheRun(t *testing.T) {
	r := newRepairEnv(t)
	ctx := context.Background()
	id := r.publish(t, "clobber", "Clobber V1")
	v2 := startVersion2(t, r.env, id, "Clobber V2")
	authorDraft(t, r.svc, id, r.instr, 2, 1)
	if err := r.svc.ComputeMetadata(ctx, v2); err != nil {
		t.Fatal(err)
	}
	outline2, err := r.svc.BuildOutline(ctx, id, v2)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.svc.WarmCache(ctx, outline2); err != nil { // publish warms before it promotes
		t.Fatal(err)
	}
	wantCache2 := r.cache(t, detailKey(id, 2))
	// v1's row is drifted, so the run lists this course for repair.
	r.env.DB.Exec(`UPDATE course_search_index SET title = 'drifted v1' WHERE course_id = ?`, id)

	holder := r.env.ServiceDB(t, "course")
	tx := holder.Begin()
	if err := tx.Exec(`SELECT 1 FROM courses WHERE id = ? FOR UPDATE`, id).Error; err != nil { // PromoteAndPublish's lock
		t.Fatal(err)
	}
	type out struct {
		res coursesvc.RepairResult
		err error
	}
	ch := make(chan out, 1)
	go func() {
		res, err := r.svc.RepairDerivedData(ctx)
		ch <- out{res, err}
	}()
	waitForBlockedRepair(t, r.admin)

	// Promote v2 the way PromoteAndPublish does, then commit.
	if err := tx.Exec(`UPDATE course_versions SET state = 'superseded' WHERE course_id = ? AND state = 'ready'`, id).Error; err != nil {
		t.Fatal(err)
	}
	if err := tx.Exec(`UPDATE course_versions SET state = 'ready', published_at = now() WHERE id = ?`, v2).Error; err != nil {
		t.Fatal(err)
	}
	if err := tx.Exec(`UPDATE courses SET published_version_id = ?, draft_version_id = NULL WHERE id = ?`, v2, id).Error; err != nil {
		t.Fatal(err)
	}
	if err := courserepo.NewRepository(tx).UpsertSearchIndex(ctx, outline2); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit().Error; err != nil {
		t.Fatal(err)
	}

	o := <-ch
	if o.err != nil {
		t.Fatalf("run: %v (%+v)", o.err, o.res)
	}
	if o.res.IndexRewritten != 0 || o.res.IndexAdded != 0 || o.res.CacheRewritten != 0 {
		t.Fatalf("run wrote after the promotion: %+v", o.res)
	}
	row, _ := r.indexRow(t, id)
	if row.VersionID != v2 || row.Title != "Clobber V2" {
		t.Fatalf("index row clobbered with stale data: %+v", row)
	}
	if got := r.cache(t, detailKey(id, 2)); string(got) != string(wantCache2) {
		t.Fatalf("v2 cache entry changed: %s", got)
	}
	if r.env.RDB.Exists(ctx, detailKey(id, 1)).Val() != 0 {
		t.Fatal("the superseded v1 entry was kept")
	}
}

// Cancelling while the run is blocked or between courses stops it with the
// context's error and writes nothing; the next run repairs.
func TestRepairDerivedData_ContextCancellation(t *testing.T) {
	r := newRepairEnv(t)
	id := r.publish(t, "cancel", "Cancel Me")
	r.env.DB.Exec(`UPDATE course_search_index SET title = 'x' WHERE course_id = ?`, id)
	r.env.RDB.Set(context.Background(), detailKey(id, 1), "garbage", time.Hour)

	t.Run("already cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		res, err := r.svc.RepairDerivedData(ctx)
		if !errors.Is(err, context.Canceled) || res.Repaired() != 0 {
			t.Fatalf("got %+v, %v", res, err)
		}
	})

	t.Run("cancelled while waiting for a course lock", func(t *testing.T) {
		holder := r.env.ServiceDB(t, "course")
		tx := holder.Begin()
		defer tx.Rollback()
		if err := tx.Exec(`SELECT 1 FROM courses WHERE id = ? FOR UPDATE`, id).Error; err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		type out struct {
			res coursesvc.RepairResult
			err error
		}
		ch := make(chan out, 1)
		go func() {
			res, err := r.svc.RepairDerivedData(ctx)
			ch <- out{res, err}
		}()
		waitForBlockedRepair(t, r.admin)
		cancel()
		select {
		case o := <-ch:
			if !errors.Is(o.err, context.Canceled) || o.res.Repaired() != 0 {
				t.Fatalf("got %+v, %v", o.res, o.err)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("the run did not stop after cancellation")
		}
		tx.Rollback()
	})

	if row, _ := r.indexRow(t, id); row.Title != "x" {
		t.Fatalf("a cancelled run wrote: %+v", row)
	}
	if res := r.run(t); res.IndexRewritten != 1 || res.CacheRewritten != 1 {
		t.Fatalf("the run after cancellation: %+v", res)
	}
}

// The job never writes the authoritative tables.
func TestRepairDerivedData_NeverChangesAuthoritativeData(t *testing.T) {
	r := newRepairEnv(t)
	id := r.publish(t, "readonly", "Read Only")
	r.publish(t, "readonly-2", "Read Only Two")
	r.env.DB.Exec(`UPDATE course_search_index SET title = 'x' WHERE course_id = ?`, id)
	snapshot := func() string {
		var s string
		err := r.env.DB.Raw(`SELECT
			(SELECT coalesce(md5(string_agg(c::text, '|' ORDER BY id)), '') FROM courses c) ||
			(SELECT coalesce(md5(string_agg(v::text, '|' ORDER BY id)), '') FROM course_versions v) ||
			(SELECT coalesce(md5(string_agg(m::text, '|' ORDER BY id)), '') FROM modules m) ||
			(SELECT coalesce(md5(string_agg(l::text, '|' ORDER BY id)), '') FROM lessons l) ||
			(SELECT count(*)::text FROM flow_results)`).Row().Scan(&s)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := snapshot()
	if res := r.run(t); res.IndexRewritten != 1 {
		t.Fatalf("result = %+v", res)
	}
	if after := snapshot(); after != before {
		t.Fatal("the repair changed courses, versions, modules, lessons or the flow results")
	}
}

// With Redis unreachable the index is still repaired, the cache failures are
// counted and returned (so Asynq retries the tick), and Postgres is untouched.
func TestRepairDerivedData_RedisDownStillRepairsTheIndex(t *testing.T) {
	r := newRepairEnv(t)
	id := r.publish(t, "redis-down", "Redis Down")
	want, _ := r.indexRow(t, id)
	r.env.DB.Exec(`UPDATE course_search_index SET title = 'x' WHERE course_id = ?`, id)

	dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 200 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = dead.Close() })
	svc := coursesvc.NewService(courserepo.NewRepository(r.env.DB), dead, dead, nil, "").WithRunner(flowtest.Runner(r.env.DB))
	res, err := svc.RepairDerivedData(context.Background())
	if err == nil || res.Errors == 0 {
		t.Fatalf("want the Redis failure reported, got %+v, %v", res, err)
	}
	if res.IndexRewritten != 1 {
		t.Fatalf("index not repaired while Redis is down: %+v", res)
	}
	got, _ := r.indexRow(t, id)
	sameRow(t, got, want)
}

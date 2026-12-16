package course

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
)

// Repair of the derived data (ADR-0025's reconciliation gap, closed by ADR-0025's
// amendment). Postgres is authoritative; course_search_index and the Redis
// course-detail entries are derived from it at publish time and nothing else
// ever re-checks them. RepairDerivedData is the scheduled job that does.
//
// It never writes the authoritative tables: only course_search_index, Redis,
// and (to read) courses, course_versions, modules, lessons and
// instructor_mirror.

const (
	// repairLockKey is the pg_try_advisory_xact_lock key that keeps two
	// RepairDerivedData calls (two replicas, an overlapping tick) from running
	// at once. It is database-wide, so it is distinct from analytics'
	// "SCANAL" key.
	repairLockKey int64 = 0x534343525052 // "SCCRPR"

	// repairBatch bounds one pass over each kind of drift found by SQL (index
	// rows to add, rewrite or remove) and the page of published courses whose
	// cache entry is compared. Leftovers wait for the next run.
	repairBatch = 200

	// repairScanKeys bounds how many Redis keys one run examines for evictable
	// course-detail entries; a stored SCAN cursor resumes the walk next run.
	repairScanKeys = 2000
	repairScanPage = 500

	// The two cursors live in Redis so the bounded passes rotate through the
	// whole catalogue across runs. Losing them only restarts a rotation.
	repairCacheCursorKey = "course:repair:cache_cursor"
	repairScanCursorKey  = "course:repair:scan_cursor"

	detailKeyPattern = "course:detail:*"
)

// RepairResult counts what one RepairDerivedData run did.
type RepairResult struct {
	Skipped        bool // another run held the lock; nothing was done
	IndexAdded     int  // published course had no course_search_index row
	IndexRewritten int  // row differed from the published version (or pointed at another version)
	IndexRemoved   int  // row for a course that is unpublished or archived
	CacheChecked   int  // published courses whose cache entry was compared
	CacheRewritten int  // entry missing, unreadable, different from the published version, or without a TTL
	CacheEvicted   int  // entry of a superseded version, or of an archived, unpublished or deleted course
	Errors         int  // per-course or Redis failures; retried by the next run
}

// Repaired is the number of derived documents the run changed.
func (r RepairResult) Repaired() int {
	return r.IndexAdded + r.IndexRewritten + r.IndexRemoved + r.CacheRewritten + r.CacheEvicted
}

// RepairDerivedData compares the search index and the course-detail cache with
// Postgres and fixes every difference it finds, writing exactly what publish
// writes: it builds the same outline (BuildOutline) and writes it with the same
// IndexSearch and WarmCache methods the publish activities use.
//
//   - Search index. A published, unarchived course whose row is missing, or
//     differs from its published version in version_id, title, description,
//     instructor_name, category, level, tags or search_vector, is rewritten.
//     A row for a course with no published version, or an archived one, is
//     deleted. enrollment_count is not compared: nothing keeps it current
//     between publishes, search reads it from courses, and comparing it would
//     rewrite every row on every run (it is refreshed whenever a row is rewritten).
//   - Cache. Entries are keyed by version number (cacheKeyForVersion), so there
//     is no pointer to repair: a reader derives the key from the published
//     version in Postgres. A published course's entry for that version is
//     rewritten when it is missing, unparsable, has no TTL, or its version and
//     modules differ from a fresh build (the course block is not compared: reads
//     overwrite it from the live row, F-20). Entries of an older version, or of
//     an archived, unpublished or deleted course, are evicted. An entry for a
//     version that is not promoted yet is kept (an in-flight publish warms the
//     cache before PromoteAndPublish), as is any entry of a course whose version
//     is `publishing`.
//
// Blue-green: the pointer swap is the only thing that makes a version visible
// (ADR-0010). Each repair runs in its own transaction that takes the course row
// FOR SHARE, which PromoteAndPublish's FOR UPDATE excludes, and re-reads the
// published pointer and the drift after the lock is held. A promotion that
// commits while a run is working is waited for and then seen: the run repairs
// against the new published version, or finds nothing to do, and never writes
// the previous one over the new one. A reader can never see a half-published
// version through this job because it only ever writes the published version's
// own content, and a cache key holds one immutable version.
//
// Concurrency, with another run: pg_try_advisory_xact_lock, held on its own
// pooled connection for the whole run (the repairs use others, so the pool
// must allow at least two). A run that cannot take it returns Skipped; the next
// tick tries again. Idempotent: with nothing drifted a run writes nothing.
//
// A failed course is counted in Errors and the rest of the run goes on; every
// error is returned joined. Cancelling ctx stops the run at the next course.
func (s *Service) RepairDerivedData(ctx context.Context) (RepairResult, error) {
	var res RepairResult
	err := s.repo.DB().WithContext(ctx).Transaction(func(lock *gorm.DB) error {
		var got bool
		if err := lock.Raw(`SELECT pg_try_advisory_xact_lock(?)`, repairLockKey).Scan(&got).Error; err != nil {
			return fmt.Errorf("take repair lock: %w", err)
		}
		if !got {
			res.Skipped = true
			return nil
		}
		return s.repairLocked(ctx, &res)
	})
	return res, err
}

func (s *Service) repairLocked(ctx context.Context, res *RepairResult) error {
	var errs []error
	fail := func(err error) {
		res.Errors++
		errs = append(errs, err)
	}

	orphans, err := s.repo.ListOrphanIndexRows(ctx, repairBatch)
	if err != nil {
		return fmt.Errorf("list orphan index rows: %w", err)
	}
	for _, id := range orphans {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(errs, err)...)
		}
		if err := s.removeOrphanIndexRow(ctx, id, res); err != nil {
			fail(fmt.Errorf("remove index row of course %s: %w", id, err))
		}
	}

	drifted, err := s.repo.ListSearchIndexDrift(ctx, nil, repairBatch)
	if err != nil {
		return errors.Join(append(errs, fmt.Errorf("list drifted index rows: %w", err))...)
	}
	work := map[uuid.UUID]*courseWork{}
	var order []uuid.UUID
	want := func(id uuid.UUID) *courseWork {
		w, ok := work[id]
		if !ok {
			w = &courseWork{}
			work[id] = w
			order = append(order, id)
		}
		return w
	}
	for _, d := range drifted {
		want(d.CourseID).index = true
	}

	var page []uuid.UUID
	if s.rdb != nil {
		page, err = s.cachePage(ctx)
		if err != nil {
			fail(fmt.Errorf("select courses whose cache to compare: %w", err))
		}
		for _, id := range page {
			want(id).cache = true
		}
	}

	for _, id := range order {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(errs, err)...)
		}
		if err := s.repairCourse(ctx, id, *work[id], res); err != nil {
			fail(fmt.Errorf("repair course %s: %w", id, err))
		}
	}
	if s.rdb != nil && len(page) > 0 {
		s.saveCacheCursor(ctx, page)
	}

	if s.rdb != nil {
		if err := s.evictStaleCache(ctx, res); err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return errors.Join(append(errs, cerr)...)
			}
			fail(fmt.Errorf("evict stale cache entries: %w", err))
		}
	}
	return errors.Join(errs...)
}

// courseWork is what one course is a candidate for in this run.
type courseWork struct{ index, cache bool }

// repairCourse rebuilds one published course's derived data, in one transaction
// under a FOR SHARE lock on the course row, and counts the changes in res only
// once the transaction has committed.
func (s *Service) repairCourse(ctx context.Context, id uuid.UUID, w courseWork, res *RepairResult) error {
	var d RepairResult
	var cacheErr error // a Redis failure must not undo the index repair made in the same transaction
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		d, cacheErr = RepairResult{}, nil
		// ts is s reading through tx, so BuildOutline, IndexSearch and
		// WarmCache see this transaction's snapshot after the lock.
		ts := *s
		ts.repo = s.repo.WithTx(tx)

		c, err := ts.repo.GetCourseForShare(ctx, id)
		if errors.Is(err, courserepo.ErrNotFound) {
			return nil // deleted since it was listed
		}
		if err != nil {
			return err
		}
		if c.PublishedVersionID == nil || c.ArchivedAt != nil {
			return nil // unpublished or archived since it was listed: removals are removeOrphanIndexRow's
		}
		var drift []courserepo.IndexDrift
		if w.index {
			if drift, err = ts.repo.ListSearchIndexDrift(ctx, &id, 1); err != nil {
				return err
			}
		}
		if len(drift) == 0 && !w.cache {
			return nil // already repaired by a publish or an earlier run
		}
		outline, err := ts.BuildOutline(ctx, id, *c.PublishedVersionID)
		if err != nil {
			return err
		}
		if len(drift) > 0 {
			if err := ts.IndexSearch(ctx, outline); err != nil {
				return err
			}
			if drift[0].Missing {
				d.IndexAdded++
			} else {
				d.IndexRewritten++
			}
			slog.WarnContext(ctx, "search index repaired",
				slog.String("course_id", id.String()), slog.String("version_id", outline.VersionID.String()), slog.Bool("was_missing", drift[0].Missing))
		}
		if w.cache && s.rdb != nil {
			d.CacheChecked++
			stale, why, err := s.cacheStale(ctx, outline)
			if err == nil && stale {
				if err = ts.WarmCache(ctx, outline); err == nil {
					d.CacheRewritten++
					slog.WarnContext(ctx, "course cache entry repaired",
						slog.String("course_id", id.String()), slog.Int("version_number", outline.VersionNumber), slog.String("reason", why))
				}
			}
			cacheErr = err
		}
		return nil
	})
	if err != nil {
		return err
	}
	res.IndexAdded += d.IndexAdded
	res.IndexRewritten += d.IndexRewritten
	res.CacheChecked += d.CacheChecked
	res.CacheRewritten += d.CacheRewritten
	return cacheErr
}

// cacheStale reports whether the entry WarmCache would write for o is missing
// or differs from what is in Redis, and why.
func (s *Service) cacheStale(ctx context.Context, o *publishflow.PublishOutline) (bool, string, error) {
	key, want := cacheKeyForVersion(o.CourseID, o.VersionNumber), o.DetailJSON
	got, err := s.rdb.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return true, "missing", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("read cache key %s: %w", key, err)
	}
	if !sameDetail(got, want) {
		return true, "differs from the published version", nil
	}
	ttl, err := s.rdb.TTL(ctx, key).Result()
	if err != nil {
		return false, "", fmt.Errorf("read ttl of %s: %w", key, err)
	}
	if ttl == -1 { // exists, no expiry: it would never age out
		return true, "no ttl", nil
	}
	return false, "", nil
}

// sameDetail compares two cached detail payloads by what a reader serves from
// them: the version and its modules and lessons. The course block is skipped:
// GetPublishedDetail replaces it with the live row on every read (F-20) and it
// carries enrollment_count, which moves on every enrollment.
func sameDetail(a, b []byte) bool {
	var x, y apiv1.CourseDetailResponse
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	x.Course, y.Course = apiv1.CourseResponse{}, apiv1.CourseResponse{}
	return reflect.DeepEqual(x, y)
}

// removeOrphanIndexRow deletes the index row of a course that is not published
// or is archived, after re-checking that under the course row lock: a first
// publish may be between IndexSearch and PromoteAndPublish, and PromoteAndPublish
// re-writes the row inside its own transaction either way.
func (s *Service) removeOrphanIndexRow(ctx context.Context, id uuid.UUID, res *RepairResult) error {
	removed := false
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		r := s.repo.WithTx(tx)
		c, err := r.GetCourseForShare(ctx, id)
		if errors.Is(err, courserepo.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if c.PublishedVersionID != nil && c.ArchivedAt == nil {
			return nil // published meanwhile
		}
		n, err := r.DeleteSearchIndexRow(ctx, id)
		removed = n > 0
		return err
	})
	if err == nil && removed {
		res.IndexRemoved++
		slog.WarnContext(ctx, "search index row removed", slog.String("course_id", id.String()))
	}
	return err
}

// cachePage returns the next page of published, unarchived courses whose cache
// entry to compare, resuming after the cursor of the previous run.
func (s *Service) cachePage(ctx context.Context) ([]uuid.UUID, error) {
	after := uuid.Nil
	if raw, err := s.rdb.Get(ctx, repairCacheCursorKey).Result(); err == nil {
		if id, err := uuid.Parse(raw); err == nil {
			after = id
		}
	} else if !errors.Is(err, redis.Nil) {
		return nil, err
	}
	return s.repo.ListPublishedCourseIDsAfter(ctx, after, repairBatch)
}

// saveCacheCursor stores where the next run resumes; a short page means the
// rotation is complete and the next run starts over.
func (s *Service) saveCacheCursor(ctx context.Context, page []uuid.UUID) {
	if ctx.Err() != nil {
		return
	}
	if len(page) < repairBatch {
		_ = s.rdb.Del(ctx, repairCacheCursorKey).Err()
		return
	}
	_ = s.rdb.Set(ctx, repairCacheCursorKey, page[len(page)-1].String(), 0).Err() // best-effort: losing it restarts the rotation
}

// evictStaleCache walks a bounded slice of the course-detail keyspace and
// deletes the entries no reader will ask for again (see RepairDerivedData).
func (s *Service) evictStaleCache(ctx context.Context, res *RepairResult) error {
	cursor := uint64(0)
	if raw, err := s.rdb.Get(ctx, repairScanCursorKey).Result(); err == nil {
		cursor, _ = strconv.ParseUint(raw, 10, 64)
	}
	var errs []error
	for examined := 0; examined < repairScanKeys; {
		keys, next, err := s.rdb.Scan(ctx, cursor, detailKeyPattern, repairScanPage).Result()
		if err != nil {
			return errors.Join(append(errs, err)...)
		}
		for _, key := range keys {
			examined++
			if err := ctx.Err(); err != nil {
				return err
			}
			evict, err := s.shouldEvict(ctx, key)
			if err != nil {
				errs = append(errs, fmt.Errorf("check %s: %w", key, err))
				res.Errors++
				continue
			}
			if !evict {
				continue
			}
			if err := s.rdb.Del(ctx, key).Err(); err != nil {
				errs = append(errs, fmt.Errorf("evict %s: %w", key, err))
				res.Errors++
				continue
			}
			res.CacheEvicted++
			slog.WarnContext(ctx, "course cache entry evicted", slog.String("key", key))
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	if cursor == 0 {
		_ = s.rdb.Del(ctx, repairScanCursorKey).Err()
	} else {
		_ = s.rdb.Set(ctx, repairScanCursorKey, strconv.FormatUint(cursor, 10), 0).Err()
	}
	return errors.Join(errs...)
}

// shouldEvict decides one course-detail key. A key that does not parse as
// course:detail:{uuid}:v{n} is left alone.
func (s *Service) shouldEvict(ctx context.Context, key string) (bool, error) {
	courseID, n, ok := parseDetailKey(key)
	if !ok {
		return false, nil
	}
	st, err := s.repo.CacheKeyState(ctx, courseID, n)
	if err != nil {
		return false, err
	}
	return evictable(st, n), nil
}

// evictable: a deleted or archived course's entries go; for an unpublished
// course only the one an in-flight first publish warmed stays; for a published
// course everything older than the published version goes, and the published
// version's own and any newer (not promoted yet, or from a failed publish that
// ages out by TTL) stay.
func evictable(st courserepo.CacheKeyState, keyVersion int) bool {
	switch {
	case !st.Known, st.Archived:
		return true
	case st.PublishedNumber == 0:
		return !st.KeyPublishing
	default:
		return keyVersion < st.PublishedNumber
	}
}

// parseDetailKey is the inverse of cacheKeyForVersion.
func parseDetailKey(key string) (uuid.UUID, int, bool) {
	rest, ok := strings.CutPrefix(key, "course:detail:")
	if !ok {
		return uuid.Nil, 0, false
	}
	i := strings.LastIndex(rest, ":v")
	if i < 0 {
		return uuid.Nil, 0, false
	}
	id, err := uuid.Parse(rest[:i])
	if err != nil {
		return uuid.Nil, 0, false
	}
	n, err := strconv.Atoi(rest[i+2:])
	if err != nil || n < 1 || cacheKeyForVersion(id, n) != key {
		return uuid.Nil, 0, false
	}
	return id, n, true
}

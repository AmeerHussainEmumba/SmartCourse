//go:build integration

package stats_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/consumers/aggregator"
	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/domain"
	analyticsjobs "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/jobs"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// What this file checks: the edges of the dashboard service on a real
// database and cache. An answer is served from the cache within its TTL; a
// cache that is down is skipped (the figure is still counted); Popular clamps
// its limit and slices the one cached top list; a database that fails is a 503
// on every route, never zeros; a caller that leaves gets a 503 while the
// refill goes on; Issues adds the dead-letter summary, and its failure is a
// 503. The scheduled tombstone prune removes only old tombstones.

type failedSource struct {
	sum *domain.FailedEventsSummary
	err error
}

func (f failedSource) SummarizeFailedEvents(context.Context) (*domain.FailedEventsSummary, error) {
	return f.sum, f.err
}

func TestService_Edges(t *testing.T) {
	te := testenv.Setup(t)
	db := te.ServiceDB(t, "analytics")
	e := env{db: db, svc: statssvc.NewService(db, te.RDB), t: t}
	ctx := context.Background()
	require.NoError(t, te.RDB.FlushDB(ctx).Err())

	inst := uuid.New()
	courses := make([]uuid.UUID, 12)
	seq := int64(1)
	for i := range courses {
		courses[i] = uuid.New()
		e.deliver(seq, "course.course_published", map[string]any{"course_id": courses[i], "instructor_id": inst})
		seq++
		// course i has i+1 enrollments, so the order is known.
		for range i + 1 {
			e.deliver(seq, "enrollment.student_enrolled", map[string]any{"enrollment_id": uuid.New(), "student_id": uuid.New(), "course_id": courses[i], "enrolled_at": time.Now()})
			seq++
		}
	}

	t.Run("popular clamps and slices one top list", func(t *testing.T) {
		def, err := e.svc.Popular(ctx, 0)
		require.NoError(t, err)
		require.Len(t, def, statssvc.DefaultPopular, "no limit is the default")
		require.Equal(t, courses[11], def[0].CourseID, "most enrollments first")
		require.EqualValues(t, 12, def[0].Enrollments)
		three, err := e.svc.Popular(ctx, 3)
		require.NoError(t, err)
		require.Equal(t, def[:3], three)
		all, err := e.svc.Popular(ctx, 500)
		require.NoError(t, err)
		require.Len(t, all, 12, "a limit over the maximum is the maximum; only 12 courses exist")
	})

	t.Run("an answer is cached for its TTL", func(t *testing.T) {
		p1, err := e.svc.Platform(ctx)
		require.NoError(t, err)
		ttl, err := te.RDB.TTL(ctx, "analytics:platform").Result()
		require.NoError(t, err)
		require.Greater(t, ttl, time.Duration(0))
		require.LessOrEqual(t, ttl, statssvc.TTL)
		// A change is not seen while the cached answer lives.
		e.deliver(seq, "course.course_archived", map[string]any{"course_id": courses[0]})
		seq++
		p2, err := e.svc.Platform(ctx)
		require.NoError(t, err)
		require.Equal(t, p1, p2)
		// A corrupt cached value is ignored and recounted.
		require.NoError(t, te.RDB.Set(ctx, "analytics:platform", "{not json", time.Minute).Err())
		p3, err := e.svc.Platform(ctx)
		require.NoError(t, err)
		require.Equal(t, p1.PublishedCourses-1, p3.PublishedCourses)
	})

	t.Run("a cache that is down is skipped", func(t *testing.T) {
		dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1})
		t.Cleanup(func() { _ = dead.Close() })
		svc := statssvc.NewService(db, dead)
		st, err := svc.Course(ctx, courses[2])
		require.NoError(t, err)
		require.EqualValues(t, 3, st.Enrollments)
	})

	t.Run("a caller that leaves gets a 503", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		_, err := statssvc.NewService(db, nil).Course(cctx, uuid.New())
		requireUnavailable(t, err)
	})

	t.Run("issues adds the dead-letter summary", func(t *testing.T) {
		sum := &domain.FailedEventsSummary{Total: 3, Unresolved: 2}
		out, err := statssvc.NewService(db, nil).WithFailedEvents(failedSource{sum: sum}).Issues(ctx, time.Now().Add(-time.Hour), time.Now())
		require.NoError(t, err)
		require.Equal(t, sum, out.FailedEvents)
		require.NotNil(t, out.Failures)

		_, err = statssvc.NewService(db, nil).WithFailedEvents(failedSource{err: errors.New("mongo down")}).Issues(ctx, time.Now().Add(-time.Hour), time.Now())
		requireUnavailable(t, err)

		_, err = statssvc.NewService(db, nil).Issues(ctx, time.Now(), time.Now().Add(-time.Hour))
		var ae *apperrors.AppError
		require.ErrorAs(t, err, &ae)
		require.Equal(t, 400, ae.HTTPStatus, "from after to")
	})

	t.Run("a database that fails is a 503 everywhere", func(t *testing.T) {
		broken := te.ServiceDB(t, "analytics")
		sqlDB, err := broken.DB()
		require.NoError(t, err)
		require.NoError(t, sqlDB.Close())
		svc := statssvc.NewService(broken, nil)
		_, err = svc.Platform(ctx)
		requireUnavailable(t, err)
		_, err = svc.Popular(ctx, 5)
		requireUnavailable(t, err)
		_, err = svc.Course(ctx, courses[1])
		requireUnavailable(t, err)
		_, err = svc.Daily(ctx, courses[1], time.Now().Add(-time.Hour), time.Now())
		requireUnavailable(t, err)
		_, err = svc.Issues(ctx, time.Now().Add(-time.Hour), time.Now())
		requireUnavailable(t, err)
		requireUnavailable(t, svc.MayRead(ctx, auth.Identity{UserID: inst, Role: "instructor"}, courses[1]))
		// An admin's read looks the course up too (unknown is 404), so it fails as well.
		requireUnavailable(t, svc.MayRead(ctx, auth.Identity{UserID: uuid.New(), Role: "admin"}, courses[1]))

		// The consumer returns the error (the event is retried), whatever the
		// event: no write is half applied and reported as done.
		c := uuid.New()
		for typ, p := range map[string]map[string]any{
			"resync.course_state":         {"course_id": c, "status": "live"},
			"course.course_deleted":       {"course_id": c},
			"enrollment.student_enrolled": {"course_id": c, "enrollment_id": uuid.New(), "student_id": uuid.New()},
			"identity.user_activated":     {"user_id": uuid.New(), "role": "student", "status": "active"},
		} {
			raw, _ := json.Marshal(p)
			err := aggregator.Handlers()[0].Handle(ctx, broken, eventing.DecodedEvent{Seq: 1, EventID: uuid.New(), EventType: typ, Payload: raw, OccurredAt: time.Now()})
			require.Error(t, err, typ)
		}
	})

	t.Run("the prune job removes only old tombstones", func(t *testing.T) {
		old, recent := courses[3], courses[4]
		e.deliver(seq, "course.course_deleted", map[string]any{"course_id": old})
		e.deliver(seq+1, "course.course_deleted", map[string]any{"course_id": recent})
		require.NoError(t, db.Exec(`UPDATE course_mirror SET updated_at = now() - interval '91 days' WHERE course_id = ?`, old).Error)
		js, err := analyticsjobs.Build(db, &config.Config{Jobs: config.JobsConfig{PruneInterval: time.Hour}})
		require.NoError(t, err)
		require.Len(t, js, 1)
		require.NoError(t, js[0].Run(ctx))
		var left []uuid.UUID
		require.NoError(t, db.Raw(`SELECT course_id FROM course_mirror WHERE status = 'deleted'`).Scan(&left).Error)
		require.Equal(t, []uuid.UUID{recent}, left)
		require.NoError(t, js[0].Run(ctx), "nothing left to prune is not an error")
	})
}

// requireUnavailable checks err is the 503 temporarily_unavailable answer
// (a wrapped copy of apperrors.ErrUnavailable, so errors.Is does not match).
func requireUnavailable(t *testing.T, err error) {
	t.Helper()
	ae, ok := apperrors.As(err)
	require.True(t, ok, "not an AppError: %v", err)
	require.Equal(t, apperrors.ErrUnavailable.Code, ae.Code)
	require.Equal(t, 503, ae.HTTPStatus)
}

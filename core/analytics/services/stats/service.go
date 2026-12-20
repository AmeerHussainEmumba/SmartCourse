// Package stats answers the dashboards: every figure is counted from the
// mirrors when asked and cached for 10 seconds in the cache Redis; one
// request per process refills an expired answer (singleflight). A database
// error is a 503, never zeros.
package stats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/domain"
	statsrepo "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/repository/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// TTL is how long an answer is cached.
const TTL = 10 * time.Second

// Limits of the inputs.
const (
	DefaultPopular = 10
	MaxPopular     = 50
	MaxDailyRange  = 366 * 24 * time.Hour
	failuresShown  = 100
)

// FailedEvents summarizes the dead-letter store (MongoDB); nil when it is not
// configured.
type FailedEvents interface {
	SummarizeFailedEvents(ctx context.Context) (*domain.FailedEventsSummary, error)
}

// Service answers the dashboards.
type Service struct {
	repo   *statsrepo.Repository
	cache  *redis.Client
	failed FailedEvents
	group  singleflight.Group
}

// NewService returns the service on db; cache may be nil.
func NewService(db *gorm.DB, cache *redis.Client) *Service {
	return &Service{repo: statsrepo.New(db), cache: cache}
}

// WithFailedEvents sets the dead-letter summary source.
func (s *Service) WithFailedEvents(f FailedEvents) *Service {
	s.failed = f
	return s
}

// cached returns key's cached answer, or computes it once (per process) and
// caches it.
func cached[T any](ctx context.Context, s *Service, key string, compute func(context.Context) (T, error)) (T, error) {
	var out T
	if s.cache != nil {
		if b, err := s.cache.Get(ctx, key).Bytes(); err == nil && json.Unmarshal(b, &out) == nil {
			return out, nil
		} else if err != nil && !errors.Is(err, redis.Nil) {
			slog.WarnContext(ctx, "analytics cache unavailable", slog.Any("error", err))
		}
	}
	// The refill runs on its own context (one caller leaving does not fail
	// the others), and each caller waits only as long as its own request.
	ch := s.group.DoChan(key, func() (any, error) {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), computeTimeout)
		defer cancel()
		got, err := compute(cctx)
		if err != nil {
			return nil, err
		}
		if s.cache != nil {
			if b, err := json.Marshal(got); err == nil {
				_ = s.cache.Set(cctx, key, b, TTL).Err()
			}
		}
		return got, nil
	})
	select {
	case <-ctx.Done():
		return out, apperrors.ErrUnavailable.Wrap(ctx.Err())
	case r := <-ch:
		if r.Err != nil {
			return out, apperrors.ErrUnavailable.Wrap(r.Err)
		}
		return r.Val.(T), nil
	}
}

// computeTimeout bounds one refill.
const computeTimeout = 10 * time.Second

// Platform is GET /analytics/platform.
func (s *Service) Platform(ctx context.Context) (domain.Platform, error) {
	return cached(ctx, s, "analytics:platform", s.repo.Platform)
}

// Popular is GET /analytics/popular-courses.
func (s *Service) Popular(ctx context.Context, limit int) ([]domain.PopularCourse, error) {
	if limit <= 0 {
		limit = DefaultPopular
	}
	if limit > MaxPopular {
		limit = MaxPopular
	}
	// One top list is cached and sliced, whatever limit is asked.
	top, err := cached(ctx, s, "analytics:popular", func(c context.Context) ([]domain.PopularCourse, error) { return s.repo.Popular(c, MaxPopular) })
	if len(top) > limit {
		top = top[:limit]
	}
	return top, err
}

// MayRead reports whether the caller may read a course's figures: an admin,
// or the instructor who owns the course. Anyone else, and a course that is
// unknown, deleted or never published (for an admin too), is a 404.
func (s *Service) MayRead(ctx context.Context, who auth.Identity, courseID uuid.UUID) error {
	owner, found, err := s.repo.Owner(ctx, courseID)
	if err != nil {
		return apperrors.ErrUnavailable.Wrap(err)
	}
	if !found {
		return apperrors.ErrNotFound
	}
	if who.Role == "admin" {
		return nil
	}
	if who.Role != "instructor" || owner == nil || *owner != who.UserID {
		return apperrors.ErrNotFound
	}
	return nil
}

// Course is GET /analytics/courses/{id}.
func (s *Service) Course(ctx context.Context, courseID uuid.UUID) (domain.CourseStats, error) {
	return cached(ctx, s, "analytics:course:"+courseID.String(), func(c context.Context) (domain.CourseStats, error) { return s.repo.Course(c, courseID) })
}

// Daily is GET /analytics/courses/{id}/daily-enrollments over [from, to).
func (s *Service) Daily(ctx context.Context, courseID uuid.UUID, from, to time.Time) ([]domain.DailyCount, error) {
	if !to.After(from) || to.Sub(from) > MaxDailyRange {
		return nil, apperrors.New(http.StatusBadRequest, "validation_failed", "from must be before to, at most 366 days apart")
	}
	key := fmt.Sprintf("analytics:daily:%s:%d:%d", courseID, from.Unix(), to.Unix())
	return cached(ctx, s, key, func(c context.Context) ([]domain.DailyCount, error) { return s.repo.Daily(c, courseID, from, to) })
}

// Issues is GET /analytics/issues: failed workflows with their step and
// reason, and the dead-letter counts.
type Issues struct {
	Failures      []domain.WorkflowFailure    `json:"workflow_failures"`
	FailuresCount map[string]int64            `json:"workflow_failures_by_workflow"`
	FailedEvents  *domain.FailedEventsSummary `json:"failed_events"`
}

// Issues reads the failures between from and to; the dead-letter part is nil
// when no store is configured (a store that cannot answer is a 503).
func (s *Service) Issues(ctx context.Context, from, to time.Time) (Issues, error) {
	if !to.After(from) || to.Sub(from) > MaxDailyRange {
		return Issues{}, apperrors.New(http.StatusBadRequest, "validation_failed", "from must be before to, at most 366 days apart")
	}
	list, counts, err := s.repo.Failures(ctx, from, to, failuresShown)
	if err != nil {
		return Issues{}, apperrors.ErrUnavailable.Wrap(err)
	}
	out := Issues{Failures: list, FailuresCount: counts}
	if s.failed != nil {
		fe, err := s.failed.SummarizeFailedEvents(ctx)
		if err != nil {
			return Issues{}, apperrors.ErrUnavailable.Wrap(err)
		}
		out.FailedEvents = fe
	}
	return out, nil
}

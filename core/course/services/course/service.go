package course

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"
	temporalclient "go.temporal.io/sdk/client"

	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// isUniqueViolation duplicates identity's helper of the same name —
// intentionally: a 3-line Postgres-error check isn't worth a shared
// platform package, and each module staying self-contained is the point
// (RFC §4.4).
func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

var slugPattern = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// publishClaimStaleAfter is how long a `publishing` claim is trusted before
// another Publish may reclaim it. The workflow's activities are capped at 30s
// each with at most 5 attempts, so a live publish finishes in minutes; this
// only matters when the process that took the claim died before the workflow
// ran to completion.
const publishClaimStaleAfter = 15 * time.Minute

var (
	errSlugFormat      = apperrors.New(400, "invalid_slug", "Slug must be lowercase letters, numbers, and hyphens only.")
	errCourseArchived  = apperrors.New(409, "course_archived", "This course is archived and cannot be published.")
	errNoDraft         = apperrors.New(409, "no_draft", "This course has no draft version to edit.")
	errDraftExists     = apperrors.New(409, "draft_exists", "This course already has a draft version; edit it instead of starting another.")
	errNotPublished    = apperrors.New(409, "not_published", "This course has no published version to start a new draft from.")
	errArchivedDraft   = apperrors.New(409, "course_archived", "This course is archived; a new draft cannot be started.")
	errPublishRunning  = apperrors.New(409, "publish_in_progress", "A publish is already running for this course. Poll GET /courses/{id}/publish-status for the result.")
	errContentTooLarge = apperrors.New(400, "content_too_large", "Lesson content exceeds the maximum allowed size.")
)

// cacheTTL bounds how long a warmed course-detail entry lives in Redis.
// Deliberately NOT tied to explicit invalidation (ADR-0025): each entry's
// key is already scoped to one specific version number, so a republish
// simply starts writing under a new key — the old key is never read again
// and just needs to eventually expire rather than be hunted down and
// deleted. A day is long enough to matter for a popular course's detail
// reads, short enough that a key nobody explicitly cleans up doesn't
// accumulate forever.
const cacheTTL = 24 * time.Hour

func cacheKeyForVersion(courseID uuid.UUID, versionNumber int) string {
	return fmt.Sprintf("course:detail:%s:v%d", courseID, versionNumber)
}

type Service struct {
	repo      *courserepo.Repository
	rdb       *redis.Client
	temporal  temporalclient.Client
	taskQueue string
	// courseQueue is the task queue of the course flows the service starts and
	// waits for (archive): not the publish queue.
	courseQueue string
	assets      AssetStore // nil until WithAssetStore; see assets.go
	runner      eventflow.Runner
	authRDB     *redis.Client // the auth Redis (token versions), required
}

// temporal and taskQueue are nil/empty-safe for callers that never publish
// (tools/seed's read paths, most of this package's own tests) — only
// Service.Publish dereferences temporal, and only when actually called.
// RDB is the auth Redis the routes use for the fresh-privilege check.
func (s *Service) RDB() *redis.Client { return s.authRDB }

// NewService returns a Service. rdb is the cache Redis (course detail) and
// authRDB the auth Redis (token versions) the fresh-privilege check reads. The
// auth client is required, with no fallback to the cache client: a cache Redis
// holds no token versions, so the check would wave a demoted user through.
func NewService(repo *courserepo.Repository, rdb, authRDB *redis.Client, temporal temporalclient.Client, taskQueue string) *Service {
	return &Service{repo: repo, rdb: rdb, authRDB: authRDB, temporal: temporal, taskQueue: taskQueue}
}

// WithRunner sets how the service starts the flows it waits on (ArchiveCourse);
// the default is a eventflow.TemporalRunner on the service's Temporal client and
// queue. Returns s for chaining.
func (s *Service) WithRunner(r eventflow.Runner) *Service {
	s.runner = r
	return s
}

func (s *Service) flows() eventflow.Runner {
	if s.runner != nil {
		return s.runner
	}
	if s.temporal == nil {
		return unavailableRunner{}
	}
	return eventflow.TemporalRunner{Client: s.temporal, Queue: s.flowQueue()}
}

// WithCourseQueue sets the task queue of the course flows (archive) the service
// runs through flows(). The publish workflow keeps using taskQueue: the two queues
// are served by different workers, and a workflow started on a queue that does not
// register it never runs, so its caller times out with a 503.
func (s *Service) WithCourseQueue(queue string) *Service {
	s.courseQueue = queue
	return s
}

func (s *Service) flowQueue() string {
	if s.courseQueue != "" {
		return s.courseQueue
	}
	return s.taskQueue
}

func ptrStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// dbError maps Postgres data errors that bad input can still provoke
// (22021 invalid byte sequence, 22003 numeric out of range, 23514 check
// violation) to a 400 instead of a 500.
func dbError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "22021", "22003", "23514":
			return apperrors.ErrValidation.Wrap(err)
		}
	}
	return apperrors.ErrInternal.Wrap(err)
}

// unavailableRunner answers every flow with 503: a Service built without a Temporal
// client or a runner (a read-only tool) cannot start workflows.
type unavailableRunner struct{}

func (unavailableRunner) Run(context.Context, string, string, any) (json.RawMessage, error) {
	return nil, apperrors.ErrUnavailable
}

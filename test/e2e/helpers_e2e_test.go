//go:build e2e

package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// decodeAccessToken reads access_token from a login or refresh response.
func decodeAccessToken(t *testing.T, raw []byte) string {
	t.Helper()
	var r struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(raw, &r); err != nil || r.AccessToken == "" {
		t.Fatalf("no access_token in %s (err %v)", raw, err)
	}
	return r.AccessToken
}

// countEvent is how many of the records are the event with this id (a retry
// topic or a source topic can hold copies of one event).
func countEvent(recs []harness.KRecord, eventID string) int {
	n := 0
	for _, r := range recs {
		if r.EventID() == eventID {
			n++
		}
	}
	return n
}

func keysOf[V any](m map[string]V) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func abs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

func redisZ(score float64, member string) redis.Z { return redis.Z{Score: score, Member: member} }

// maintenanceJobs are the scheduler entry names (libs/jobs Type* and the
// services' own job types). identity:cleanup-signups and
// identity:restart-activations tick every minute (JOBS_PENDING_USERS_INTERVAL);
// the rest are hourly or slower.
var maintenanceJobs = []string{
	"identity:cleanup-signups", "identity:restart-activations",
	"analytics:prune_tombstones", "notification:prune_deliveries",
	"maintenance:idempotency-prune", "maintenance:flow-results-prune",
}

// completedTicks counts, per maintenance job type, the scheduler ticks that
// Asynq ran to completion and still retains (a finished tick is kept for five
// minutes so a late replica cannot enqueue it again): the proof that a cron
// tick enqueued the task and a server ran it. Each service namespaces its
// queues ("course:low", "analytics:low", ...): entries are in
// `asynq:{<ns>:low}:completed`, each task's message in the hash
// `asynq:{<ns>:low}:t:<id>`.
func completedTicks(t testing.TB, s *harness.Stack) map[string]int {
	t.Helper()
	ctx := context.Background()
	rdb := s.Env.RDB
	out := map[string]int{}
	for _, ns := range []string{"identity", "course", "analytics", "notification"} {
		q := "asynq:{" + ns + ":low}:"
		ids, err := rdb.ZRange(ctx, q+"completed", 0, -1).Result()
		if err != nil {
			t.Fatalf("read the completed set of the %s low queue: %v", ns, err)
		}
		for _, id := range ids {
			msg, err := rdb.HGet(ctx, q+"t:"+id, "msg").Result()
			if err != nil {
				continue // pruned between the two reads
			}
			for _, job := range maintenanceJobs {
				if strings.Contains(msg, job) {
					out[job]++
				}
			}
		}
	}
	return out
}

// enrollmentStatusSQL is an enrollment's status in the course schema, which
// stores only the dates (migrations/course/000001: at most one end date).
const enrollmentStatusSQL = `CASE WHEN withdrawn_at IS NOT NULL THEN 'withdrawn' WHEN completed_at IS NOT NULL THEN 'completed' ELSE 'active' END`

// activeEnrollments counts a course's active enrollments, the seats taken (the
// course schema stores no counter).
func activeEnrollments(t testing.TB, s *harness.Stack, courseID uuid.UUID) int64 {
	t.Helper()
	return s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ? AND completed_at IS NULL AND withdrawn_at IS NULL`, courseID)
}

// courseBody is a POST /courses body with a unique title (the server makes
// the slug from it); the request also needs an Idempotency-Key header.
func courseBody(titlePrefix string) map[string]any {
	return map[string]any{"title": titlePrefix + " " + uuid.NewString()[:12], "description": "e2e", "level": "beginner",
		"category_id": harness.EngineeringCategory}
}

// enrollKey is an Idempotency-Key header, which POST /enrollments requires.
func enrollKey() map[string]string { return map[string]string{"Idempotency-Key": uuid.NewString()} }

// containsID reports whether ids holds the uuid written as s.
func containsID(ids []uuid.UUID, s string) bool {
	for _, id := range ids {
		if id.String() == s {
			return true
		}
	}
	return false
}

// poisonCompletion is a progress.course_completed that analytics-aggregator
// fails on every attempt, for a reason the test can remove (see
// producePoisonCompletion).
type poisonCompletion struct {
	EventID    string
	Enrollment uuid.UUID // the ghost enrollment the event is about
	Student    uuid.UUID
	constraint string
}

// producePoisonCompletion produces a well-formed progress.course_completed
// (every id present, so no consumer refuses it for its payload) about a ghost
// enrollment of courseID, keyed by key (a real enrollment, so it shares that
// enrollment's partition), with an event_seq above any real one.
//
// The redesigned analytics-aggregator keeps no foreign keys and accepts a
// completion it has never seen (ApplyEnrollment upserts), and its only
// payload checks (a missing course or enrollment id,
// core/analytics/consumers/aggregator/consumer.go) are failures no replay can
// cure. So the cause is put in the database instead: a NOT VALID CHECK
// constraint, added as the database owner, that rejects exactly the ghost
// enrollment's row. Every attempt of the consumer's transaction fails with a
// check violation until the budget is spent and the event is parked; every
// other enrollment is unaffected. Fix drops the constraint (as repairing bad
// schema or data would), and a replay then applies the event once.
//
// Only analytics-aggregator fails on it: the notification dispatcher queues
// a mail for the (unknown) student and the audit-archiver archives it.
func producePoisonCompletion(t *testing.T, s *harness.Stack, producer *harness.EventProducer, key, courseID uuid.UUID) *poisonCompletion {
	t.Helper()
	p := &poisonCompletion{Enrollment: uuid.New(), Student: uuid.New()}
	p.constraint = "e2e_poison_" + strings.ReplaceAll(p.Enrollment.String(), "-", "")[:12]
	// DDL takes no bind parameters; both values are generated here.
	if err := s.DB().Exec(fmt.Sprintf(`ALTER TABLE analytics.enrollment_mirror ADD CONSTRAINT %s CHECK (enrollment_id <> '%s'::uuid) NOT VALID`,
		p.constraint, p.Enrollment)).Error; err != nil {
		t.Fatalf("add the poison constraint: %v", err)
	}
	t.Cleanup(func() {
		_ = s.DB().Exec(`ALTER TABLE analytics.enrollment_mirror DROP CONSTRAINT IF EXISTS ` + p.constraint).Error
	})
	payload := fmt.Sprintf(`{"enrollment_id":%q,"student_id":%q,"course_id":%q,"course_title":"Poison","completed_at":%q}`,
		p.Enrollment, p.Student, courseID, time.Now().UTC().Format(time.RFC3339))
	p.EventID = producer.Produce(t, "progress.course_completed", key, payload, 1<<40)
	return p
}

// Fix removes the cause of the failure: the constraint is dropped, so the
// next delivery (a replay) writes the ghost enrollment's mirror row.
func (p *poisonCompletion) Fix(t *testing.T, s *harness.Stack) {
	t.Helper()
	if err := s.DB().Exec(`ALTER TABLE analytics.enrollment_mirror DROP CONSTRAINT ` + p.constraint).Error; err != nil {
		t.Fatalf("fix the cause of the poison event (drop %s): %v", p.constraint, err)
	}
}

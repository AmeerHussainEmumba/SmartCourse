//go:build integration

package check_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/consumers/aggregator"
	checkrepo "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/repository/check"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// Analytics' side of the stats check: the figures it compares, the rows it
// hands the owner, the deletes, and the resync events that repair it.
func TestCheckSideAndResyncEvents(t *testing.T) {
	te := testenv.Setup(t)
	db := te.ServiceDB(t, "analytics")
	ctx := context.Background()
	deliver := func(seq int64, typ string, p map[string]any) {
		raw, _ := json.Marshal(p)
		require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
			return aggregator.Handlers()[0].Handle(ctx, tx, eventing.DecodedEvent{Seq: seq, EventID: uuid.New(), EventType: typ, Payload: raw, OccurredAt: time.Now()})
		}))
	}
	c, inst := uuid.New(), uuid.New()
	deliver(1, "course.course_published", map[string]any{"course_id": c, "instructor_id": inst})
	e1, e2 := uuid.New(), uuid.New()
	deliver(2, "enrollment.student_enrolled", map[string]any{"enrollment_id": e1, "student_id": uuid.New(), "course_id": c, "enrolled_at": time.Now()})
	deliver(3, "enrollment.student_enrolled", map[string]any{"enrollment_id": e2, "student_id": uuid.New(), "course_id": c, "enrolled_at": time.Now()})
	repo := checkrepo.New(db)

	page, err := repo.CoursePage(ctx, nil, 10)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.EqualValues(t, 2, page[0].Active)
	counts, err := repo.CourseCounts(ctx, []uuid.UUID{c, uuid.New()})
	require.NoError(t, err)
	require.Equal(t, "live", counts[0].Status)
	require.Equal(t, "missing", counts[1].Status)
	rows, err := repo.Rows(ctx, c, nil, 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)

	// Resync: an older event loses, a newer one overwrites; a course state
	// archives; the owner lacks e2, so it is deleted.
	deliver(4, "resync.enrollment_state", map[string]any{"enrollment_id": e1, "course_id": c, "student_id": uuid.New(), "status": "completed", "enrolled_at": time.Now(), "completed_at": time.Now()})
	deliver(1, "resync.enrollment_state", map[string]any{"enrollment_id": e1, "course_id": c, "student_id": uuid.New(), "status": "withdrawn", "enrolled_at": time.Now()})
	deliver(5, "resync.course_state", map[string]any{"course_id": c, "instructor_id": inst, "status": "archived"})
	n, err := repo.DeleteRows(ctx, c, []uuid.UUID{e2})
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	counts, err = repo.CourseCounts(ctx, []uuid.UUID{c})
	require.NoError(t, err)
	require.Equal(t, "archived", counts[0].Status)
	require.EqualValues(t, 1, counts[0].Completed)
	require.Zero(t, counts[0].Active)

	u := uuid.New()
	deliver(10, "resync.user_state", map[string]any{"user_id": u, "role": "student", "status": "active"})
	users, err := repo.UserCounts(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, users["student/active"])

	// A course the owner deleted: the resync state makes it a tombstone and
	// removes its rows.
	deliver(6, "resync.course_state", map[string]any{"course_id": c, "status": "deleted"})
	counts, err = repo.CourseCounts(ctx, []uuid.UUID{c})
	require.NoError(t, err)
	require.Equal(t, "deleted", counts[0].Status)
	require.Zero(t, counts[0].Completed)
}

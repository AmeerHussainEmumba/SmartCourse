//go:build integration

package stats_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/eventstest"
)

func TestCountsAndRepair(t *testing.T) {
	e := coursetest.Setup(t)
	ctx := context.Background()
	svc := statssvc.NewService(e.DB)
	c, _ := coursetest.Course(t, e.DB, uuid.New(), "Go")
	draft, _ := coursetest.Course(t, e.DB, uuid.New(), "Draft only")
	coursetest.GoLive(t, e.DB, c.ID)
	a := coursetest.Enroll(t, e.DB, c.ID, uuid.New())
	b := coursetest.Enroll(t, e.DB, c.ID, uuid.New())
	w := coursetest.Enroll(t, e.DB, c.ID, uuid.New())
	require.NoError(t, e.DB.Exec(`UPDATE enrollments SET withdrawn_at = now() WHERE id = ?`, w).Error)

	ids, err := svc.CourseIDs(ctx, statsflow.PageInput{Limit: 10})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{c.ID}, ids.IDs, "only published courses")
	counts, err := svc.Counts(ctx, statsflow.IDsInput{IDs: []uuid.UUID{c.ID, draft.ID, uuid.New()}})
	require.NoError(t, err)
	require.Equal(t, statsflow.CourseCount{CourseID: c.ID, Status: "live", Active: 2, Withdrawn: 1}, counts.Courses[0])
	require.Equal(t, "deleted", counts.Courses[1].Status, "never published")
	require.Equal(t, "deleted", counts.Courses[2].Status, "unknown")

	// Analytics has a wrong status for a, lacks b and w, and has an extra row.
	extra := uuid.New()
	in := statsflow.RepairInput{CourseID: c.ID, AnalyticsStatus: "archived", Last: true, Rows: []statsflow.Row{
		{EnrollmentID: a, Status: "completed"}, {EnrollmentID: extra, Status: "active"},
	}}
	res, evs, err := svc.Repair(ctx, step.Flow{Key: "r/1", WorkflowID: "stats-check", Step: "repair"}, in)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{extra}, res.Missing)
	require.Equal(t, 3, res.Resent, "a (wrong status), b and w (missing)")
	require.Len(t, evs, 4, "the course state and three enrollments")
	require.Equal(t, statssvc.EventCourseState, evs[0].EventType)
	for _, ev := range evs {
		// Every payload carries every contract field (completed_at null for
		// an active or withdrawn enrollment).
		require.NoError(t, eventstest.Check(ev.EventType, ev.Payload), ev.EventType)
		require.Positive(t, ev.Seq)
	}
	// A matching page re-sends nothing.
	in2 := statsflow.RepairInput{CourseID: c.ID, AnalyticsStatus: "live", Last: true, Rows: []statsflow.Row{
		{EnrollmentID: a, Status: "active"}, {EnrollmentID: b, Status: "active"}, {EnrollmentID: w, Status: "withdrawn"},
	}}
	res, evs, err = svc.Repair(ctx, step.Flow{Key: "r/2", WorkflowID: "stats-check", Step: "repair"}, in2)
	require.NoError(t, err)
	require.Zero(t, res.Resent)
	require.Empty(t, evs)
	require.Empty(t, res.Missing)

	// A course the owner deleted: its state (no instructor) fits the contract.
	gone := uuid.New()
	_, evs, err = svc.Repair(ctx, step.Flow{Key: "r/3", WorkflowID: "stats-check", Step: "repair"},
		statsflow.RepairInput{CourseID: gone, AnalyticsStatus: "live", Last: true})
	require.NoError(t, err)
	require.Len(t, evs, 1)
	require.Contains(t, string(evs[0].Payload), `"status":"deleted"`)
	require.NoError(t, eventstest.Check(evs[0].EventType, evs[0].Payload))
}

// The repair's paging: with Last false the owner reads only up to analytics'
// last row (upto); a full page of owner rows stops the step there (Through),
// and analytics' rows past it are not reported missing.
func TestRepairPaging(t *testing.T) {
	e := coursetest.Setup(t)
	ctx := context.Background()
	svc := statssvc.NewService(e.DB)
	c, _ := coursetest.Course(t, e.DB, uuid.New(), "Go")
	coursetest.GoLive(t, e.DB, c.ID)
	require.NoError(t, e.DB.Exec(`INSERT INTO enrollments (id, student_id, course_id)
		SELECT gen_random_uuid(), gen_random_uuid(), ? FROM generate_series(1, ?)`, c.ID, statsflow.Page+1).Error)
	var ids []uuid.UUID
	require.NoError(t, e.DB.Raw(`SELECT id FROM enrollments WHERE course_id = ? ORDER BY id`, c.ID).Scan(&ids).Error)
	require.Len(t, ids, statsflow.Page+1)

	// upto: analytics' page ends at ids[1] and is not the last; the owner's
	// rows after it are not this step's.
	res, evs, err := svc.Repair(ctx, step.Flow{Key: "p/1", WorkflowID: "stats-check", Step: "repair"}, statsflow.RepairInput{
		CourseID: c.ID, AnalyticsStatus: "live", Rows: []statsflow.Row{{EnrollmentID: ids[1], Status: "active"}},
	})
	require.NoError(t, err)
	require.Nil(t, res.Through)
	require.Equal(t, 1, res.Resent, "only ids[0], missing before analytics' last row")
	require.Len(t, evs, 1)
	require.Equal(t, ids[0], evs[0].AggregateID)

	// Through: analytics has nothing up to the end; the owner reads a full
	// page and stops at its last row. An analytics row past it is not
	// reported missing by this step.
	past := uuid.MustParse("ffffffff-ffff-4fff-bfff-ffffffffffff")
	res, evs, err = svc.Repair(ctx, step.Flow{Key: "p/2", WorkflowID: "stats-check", Step: "repair"}, statsflow.RepairInput{
		CourseID: c.ID, AnalyticsStatus: "live", Last: true, Rows: []statsflow.Row{{EnrollmentID: past, Status: "active"}},
	})
	require.NoError(t, err)
	require.NotNil(t, res.Through)
	require.Equal(t, ids[statsflow.Page-1], *res.Through)
	require.Equal(t, statsflow.Page, res.Resent)
	require.Len(t, evs, statsflow.Page)
	require.Empty(t, res.Missing, "past Through is the next step's")

	// The next step, from Through, covers the last row and reports the extra.
	res, _, err = svc.Repair(ctx, step.Flow{Key: "p/3", WorkflowID: "stats-check", Step: "repair"}, statsflow.RepairInput{
		CourseID: c.ID, AnalyticsStatus: "live", After: res.Through, Last: true, Rows: []statsflow.Row{{EnrollmentID: past, Status: "active"}},
	})
	require.NoError(t, err)
	require.Nil(t, res.Through)
	require.Equal(t, 1, res.Resent)
	require.Equal(t, []uuid.UUID{past}, res.Missing)
}

// The 07:00 run reads user_directory as salted digests, by id range or ids.
func TestDirectoryDigests(t *testing.T) {
	e := coursetest.Setup(t)
	ctx := context.Background()
	svc := statssvc.NewService(e.DB)
	a := uuid.MustParse("01937000-0000-7000-8000-000000000001")
	b := uuid.MustParse("01937000-0000-7000-8000-000000000002")
	c := uuid.MustParse("01937000-0000-7000-8000-000000000003")
	for _, id := range []uuid.UUID{a, b, c} {
		coursetest.Name(t, e.DB, id, "Name "+id.String()[len(id.String())-1:])
	}
	page, err := svc.DirectoryDigests(ctx, statsflow.DigestInput{Salt: "s", Limit: 2})
	require.NoError(t, err)
	require.Len(t, page.Rows, 2)
	require.Equal(t, statsflow.Digest{UserID: a, Hash: statsflow.DirectoryDigest("s", a, "Name 1")}, page.Rows[0])
	require.Equal(t, b, *page.Next)
	page, err = svc.DirectoryDigests(ctx, statsflow.DigestInput{Salt: "s", After: &a, Upto: &b, Limit: 10})
	require.NoError(t, err)
	require.Len(t, page.Rows, 1)
	require.Equal(t, b, page.Rows[0].UserID)
	require.Nil(t, page.Next)
	page, err = svc.DirectoryDigests(ctx, statsflow.DigestInput{Salt: "t", IDs: []uuid.UUID{c, uuid.New()}})
	require.NoError(t, err)
	require.Equal(t, []statsflow.Digest{{UserID: c, Hash: statsflow.DirectoryDigest("t", c, "Name 3")}}, page.Rows)
	require.NotEqual(t, statsflow.DirectoryDigest("s", c, "Name 3"), page.Rows[0].Hash, "the salt changes the digest")
}

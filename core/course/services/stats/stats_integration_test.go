//go:build integration

package stats_test

import (
	"context"
	"strings"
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
		// completed_at is only sent for a completed enrollment (the codec
		// accepts a missing field; the strict check wants every one).
		if ev.EventType == statssvc.EventCourseState || strings.Contains(string(ev.Payload), "completed_at") {
			require.NoError(t, eventstest.Check(ev.EventType, ev.Payload), ev.EventType)
		}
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

	n, err := svc.DirectoryCount(ctx)
	require.NoError(t, err)
	require.Zero(t, n.Total)
}

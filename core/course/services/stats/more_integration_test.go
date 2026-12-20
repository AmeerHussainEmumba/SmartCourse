//go:build integration

// What this file checks, beyond TestCountsAndRepair: paging of the published
// course ids, the page cap on Counts, the archived and deleted course states a
// repair reports, the completed_at of a completed enrollment, a repair of a
// course with more than a page of enrollments (the step stops at Through and
// does not call rows past it missing), and that any failed database call of a
// repair writes nothing.
package stats_test

import (
	"context"
	"errors"
	"sort"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/eventstest"
)

func liveCourse(t *testing.T, e coursetest.Env, title string) uuid.UUID {
	c, _ := coursetest.Course(t, e.DB, uuid.New(), title)
	coursetest.GoLive(t, e.DB, c.ID)
	return c.ID
}

func TestCourseIDs_PagesInIDOrder(t *testing.T) {
	e := coursetest.Setup(t)
	ctx := context.Background()
	svc := statssvc.NewService(e.DB)
	want := []uuid.UUID{liveCourse(t, e, "A"), liveCourse(t, e, "B"), liveCourse(t, e, "C")}
	sort.Slice(want, func(i, j int) bool { return want[i].String() < want[j].String() })

	var got []uuid.UUID
	var after *uuid.UUID
	for range 4 {
		page, err := svc.CourseIDs(ctx, statsflow.PageInput{After: after, Limit: 2})
		require.NoError(t, err)
		got = append(got, page.IDs...)
		if page.Next == nil {
			break
		}
		require.Equal(t, page.IDs[len(page.IDs)-1], *page.Next)
		after = page.Next
	}
	require.Equal(t, want, got)

	// A limit out of range is the page size.
	all, err := svc.CourseIDs(ctx, statsflow.PageInput{Limit: -1})
	require.NoError(t, err)
	require.Len(t, all.IDs, 3)
	require.Nil(t, all.Next)
}

func TestCounts_ArchivedAndCappedAtAPage(t *testing.T) {
	e := coursetest.Setup(t)
	svc := statssvc.NewService(e.DB)
	id := liveCourse(t, e, "A")
	require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, id).Error)
	ids := []uuid.UUID{id}
	for range statsflow.Page {
		ids = append(ids, uuid.New())
	}
	counts, err := svc.Counts(context.Background(), statsflow.IDsInput{IDs: ids})
	require.NoError(t, err)
	require.Len(t, counts.Courses, statsflow.Page, "at most a page is read")
	require.Equal(t, "archived", counts.Courses[0].Status)
}

func TestRepair_CourseStatesAndACompletedEnrollment(t *testing.T) {
	e := coursetest.Setup(t)
	ctx := context.Background()
	svc := statssvc.NewService(e.DB)

	// An archived course with a completed enrollment analytics lacks.
	id := liveCourse(t, e, "A")
	done := coursetest.Enroll(t, e.DB, id, uuid.New())
	require.NoError(t, e.DB.Exec(`UPDATE enrollments SET completed_at = now() WHERE id = ?`, done).Error)
	require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, id).Error)
	res, evs, err := svc.Repair(ctx, step.Flow{Key: "a/1", WorkflowID: "w", Step: "repair"}, statsflow.RepairInput{CourseID: id, AnalyticsStatus: "live", Last: true})
	require.NoError(t, err)
	require.Equal(t, 1, res.Resent)
	require.Len(t, evs, 2)
	require.Contains(t, string(evs[0].Payload), `"status":"archived"`)
	require.Contains(t, string(evs[1].Payload), `"status":"completed"`)
	require.Contains(t, string(evs[1].Payload), `"completed_at"`)
	for _, ev := range evs {
		require.NoError(t, eventstest.Check(ev.EventType, ev.Payload), ev.EventType)
	}

	// A course that does not exist is "deleted": no instructor, no rows read,
	// every row analytics has is missing.
	gone := uuid.New()
	row := uuid.New()
	res, evs, err = svc.Repair(ctx, step.Flow{Key: "a/2", WorkflowID: "w", Step: "repair"}, statsflow.RepairInput{
		CourseID: gone, AnalyticsStatus: "live", Rows: []statsflow.Row{{EnrollmentID: row, Status: "active"}},
	})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{row}, res.Missing)
	require.Len(t, evs, 1)
	require.Contains(t, string(evs[0].Payload), `"status":"deleted"`)
	require.Contains(t, string(evs[0].Payload), `"instructor_id":null`, "every contract field is present")

	// A later page (After set) does not describe the course again.
	_, evs, err = svc.Repair(ctx, step.Flow{Key: "a/3", WorkflowID: "w", Step: "repair"}, statsflow.RepairInput{
		CourseID: gone, AnalyticsStatus: "live", After: &row,
	})
	require.NoError(t, err)
	require.Empty(t, evs)
}

// More than a page of owner rows: the step reads one page, reports how far it
// got, and a row of analytics past that point is not called missing.
func TestRepair_StopsAfterAPageOfOwnerRows(t *testing.T) {
	e := coursetest.Setup(t)
	svc := statssvc.NewService(e.DB)
	id := liveCourse(t, e, "Big")
	require.NoError(t, e.DB.Exec(`INSERT INTO enrollments (id, student_id, course_id)
		SELECT gen_random_uuid(), gen_random_uuid(), ? FROM generate_series(1, ?)`, id, statsflow.Page+5).Error)
	var last uuid.UUID
	require.NoError(t, e.DB.Raw(`SELECT id FROM enrollments WHERE course_id = ? ORDER BY id OFFSET ? LIMIT 1`, id, statsflow.Page-1).Row().Scan(&last))
	past := uuid.MustParse("ffffffff-ffff-4fff-bfff-ffffffffffff")
	before := uuid.MustParse("00000000-0000-4000-8000-000000000000")

	res, evs, err := svc.Repair(context.Background(), step.Flow{Key: "b/1", WorkflowID: "w", Step: "repair"}, statsflow.RepairInput{
		CourseID: id, AnalyticsStatus: "live", Last: true,
		Rows: []statsflow.Row{{EnrollmentID: before, Status: "active"}, {EnrollmentID: past, Status: "active"}},
	})
	require.NoError(t, err)
	require.NotNil(t, res.Through)
	require.Equal(t, last, *res.Through)
	require.Equal(t, statsflow.Page, res.Resent)
	require.Len(t, evs, statsflow.Page)
	require.Equal(t, []uuid.UUID{before}, res.Missing, "a row past Through is left for the next step")

	// Not the last page: the owner reads only up to analytics' last row.
	res, _, err = svc.Repair(context.Background(), step.Flow{Key: "b/2", WorkflowID: "w", Step: "repair"}, statsflow.RepairInput{
		CourseID: id, AnalyticsStatus: "live", After: &last,
		Rows: []statsflow.Row{{EnrollmentID: past, Status: "active"}},
	})
	require.NoError(t, err)
	require.Nil(t, res.Through)
	require.Equal(t, 5, res.Resent, "the five rows after the first page")
	require.Equal(t, []uuid.UUID{past}, res.Missing, "analytics' row the owner does not have")
}

func TestRepair_AFailedCallWritesNothing(t *testing.T) {
	e := coursetest.Setup(t)
	id := liveCourse(t, e, "A")
	coursetest.Enroll(t, e.DB, id, uuid.New())
	fdb, faults := coursetest.Faulty(t, e.DB)
	svc := statssvc.NewService(fdb)
	in := statsflow.RepairInput{CourseID: id, AnalyticsStatus: "archived", Last: true}
	f := step.Flow{Key: "f/1", WorkflowID: "w", Step: "repair"}

	before := coursetest.Snapshot(t, e.DB, "flow_results")
	err, runs := faults.Sweep(t, func() error {
		_, _, err := svc.Repair(context.Background(), f, in)
		return err
	}, func(n int, err error) {
		require.Truef(t, errors.Is(err, coursetest.ErrInjected) || errors.Is(err, context.Canceled), "call %d: %v", n, err)
		require.Equal(t, before, coursetest.Snapshot(t, e.DB, "flow_results"))
	})
	require.NoError(t, err)
	require.Greater(t, runs, 5)

	// The reads return the failure too.
	sweepRead := func(op func() error) {
		err, runs := faults.Sweep(t, op, func(n int, err error) { require.Errorf(t, err, "call %d", n) })
		require.NoError(t, err)
		require.Positive(t, runs)
	}
	sweepRead(func() error { _, err := svc.CourseIDs(context.Background(), statsflow.PageInput{Limit: 5}); return err })
	sweepRead(func() error {
		_, err := svc.Counts(context.Background(), statsflow.IDsInput{IDs: []uuid.UUID{id}})
		return err
	})
	sweepRead(func() error {
		_, err := svc.DirectoryDigests(context.Background(), statsflow.DigestInput{Salt: "s", Limit: 5})
		return err
	})
}

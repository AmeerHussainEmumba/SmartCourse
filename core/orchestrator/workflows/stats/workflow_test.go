package stats_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	statswf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// world is the two sides the stubs answer from. fixAfter makes analytics
// catch up after that many reads of a course (lag).
type world struct {
	mu        sync.Mutex
	analytics map[uuid.UUID]statsflow.CourseCount
	owner     map[uuid.UUID]statsflow.CourseCount
	fixAfter  int
	reads     int
	calls     []string
	userDiff  bool
	// dirDiff makes course's user_directory total differ from identity's.
	dirDiff   bool
	published int
	// throughOnce: the owner's first repair page stops early (Repaired.Through).
	throughOnce bool
	rowsAfter   []*uuid.UUID
	// resendPages is how many full pages identity has (default 1).
	resendPages int
	resends     int
	// failRepair makes the repair of these courses fail for good.
	failRepair map[uuid.UUID]bool
}

func out(t *testing.T, v any) eventflow.Outcome {
	o, err := eventflow.NewOutcome(v, nil)
	require.NoError(t, err)
	return o
}

func (w *world) note(name string) { w.mu.Lock(); w.calls = append(w.calls, name); w.mu.Unlock() }

func run(t *testing.T, w *world, start time.Time) (statswf.Result, *testsuite.TestWorkflowEnvironment) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetStartTime(start)
	statswf.Register(env)
	reg := func(name string, fn any) { env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name}) }
	list := func(m map[uuid.UUID]statsflow.CourseCount) []statsflow.CourseCount {
		var l []statsflow.CourseCount
		for _, c := range m {
			l = append(l, c)
		}
		return l
	}
	reg(statsflow.ActivityAnalyticsCoursePage, func(context.Context, statsflow.PageInput) (eventflow.Outcome, error) {
		w.note("analytics-page")
		return out(t, statsflow.Counts{Courses: list(w.analytics)}), nil
	})
	reg(statsflow.ActivityAnalyticsCourseCounts, func(_ context.Context, in statsflow.IDsInput) (eventflow.Outcome, error) {
		w.note("analytics-counts")
		w.mu.Lock()
		w.reads++
		if w.fixAfter > 0 && w.reads > w.fixAfter {
			for id, c := range w.owner {
				w.analytics[id] = c
			}
		}
		w.mu.Unlock()
		var l []statsflow.CourseCount
		for _, id := range in.IDs {
			c, ok := w.analytics[id]
			if !ok {
				c = statsflow.CourseCount{CourseID: id, Status: "missing"}
			}
			l = append(l, c)
		}
		return out(t, statsflow.Counts{Courses: l}), nil
	})
	reg(statsflow.ActivityCourseIDs, func(context.Context, statsflow.PageInput) (eventflow.Outcome, error) {
		var ids []uuid.UUID
		for id := range w.owner {
			ids = append(ids, id)
		}
		return out(t, statsflow.IDs{IDs: ids}), nil
	})
	reg(statsflow.ActivityCourseCounts, func(_ context.Context, in statsflow.IDsInput) (eventflow.Outcome, error) {
		var l []statsflow.CourseCount
		for _, id := range in.IDs {
			c, ok := w.owner[id]
			if !ok {
				c = statsflow.CourseCount{CourseID: id, Status: "deleted"}
			}
			l = append(l, c)
		}
		return out(t, statsflow.Counts{Courses: l}), nil
	})
	reg(statsflow.ActivityAnalyticsRows, func(_ context.Context, in statsflow.RowsInput) (eventflow.Outcome, error) {
		w.note("analytics-rows")
		w.mu.Lock()
		w.rowsAfter = append(w.rowsAfter, in.After)
		w.mu.Unlock()
		return out(t, statsflow.Rows{Rows: []statsflow.Row{{EnrollmentID: uuid.New(), Status: "active"}}}), nil
	})
	reg(statsflow.ActivityCourseRepair, func(_ context.Context, in statsflow.RepairInput) (eventflow.Outcome, error) {
		w.note("repair")
		if w.failRepair[in.CourseID] {
			return eventflow.Outcome{}, temporal.NewNonRetryableApplicationError("broken", eventflow.AppErrorType, nil)
		}
		rep := statsflow.Repaired{Resent: 1, Missing: []uuid.UUID{in.Rows[0].EnrollmentID}}
		w.mu.Lock()
		if w.throughOnce {
			w.throughOnce = false
			stop := uuid.MustParse("01937000-0000-7000-8000-0000000000ff")
			rep.Through = &stop
		}
		w.mu.Unlock()
		o := out(t, rep)
		o.Events = []eventflow.EventInput{{EventID: uuid.New(), EventType: "resync.enrollment_state", Payload: json.RawMessage(`{}`)}}
		return o, nil
	})
	reg(statsflow.ActivityAnalyticsDelete, func(context.Context, statsflow.DeleteInput) (eventflow.Outcome, error) {
		w.note("delete")
		return out(t, statsflow.Total{Total: 1}), nil
	})
	users := func(n int64) eventflow.Outcome {
		return out(t, statsflow.UserCounts{Counts: map[string]int64{"student/active": n}, Total: n})
	}
	reg(statsflow.ActivityAnalyticsUsers, func(context.Context) (eventflow.Outcome, error) {
		w.note("analytics-users")
		if w.userDiff {
			return users(1), nil
		}
		return users(2), nil
	})
	reg(statsflow.ActivityIdentityUsers, func(context.Context) (eventflow.Outcome, error) { return users(2), nil })
	reg(statsflow.ActivityCourseDirectory, func(context.Context) (eventflow.Outcome, error) {
		w.note("directory")
		if w.dirDiff {
			return out(t, statsflow.Total{Total: 1}), nil
		}
		return out(t, statsflow.Total{Total: 2}), nil
	})
	reg(statsflow.ActivityRecipients, func(context.Context) (eventflow.Outcome, error) {
		w.note("recipients")
		return out(t, statsflow.Total{Total: 2}), nil
	})
	reg(statsflow.ActivityIdentityResend, func(context.Context, statsflow.ResendInput) (eventflow.Outcome, error) {
		w.note("resend")
		w.mu.Lock()
		w.resends++
		n := w.resends
		w.mu.Unlock()
		page := statsflow.Resent{Resent: 2}
		if n < max(w.resendPages, 1) {
			next := uuid.New()
			page.Next = &next
		}
		return out(t, page), nil
	})
	env.RegisterActivityWithOptions(func(eventflow.EventInput) error { w.mu.Lock(); w.published++; w.mu.Unlock(); return nil },
		activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.ExecuteWorkflow(statswf.StatsCheckWorkflow)
	require.NoError(t, env.GetWorkflowError())
	var res statswf.Result
	require.NoError(t, env.GetWorkflowResult(&res))
	return res, env
}

var evening = time.Date(2026, 12, 18, 14, 0, 0, 0, time.UTC) // 19:00 in Karachi
var morning = time.Date(2026, 12, 18, 2, 0, 0, 0, time.UTC)  // 07:00 in Karachi

func course(active int64) statsflow.CourseCount {
	return statsflow.CourseCount{CourseID: uuid.MustParse("01937000-0000-7000-8000-000000000001"), Status: "live", Active: active}
}

func TestStatsCheck_NothingDiffers(t *testing.T) {
	c := course(3)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}}
	res, _ := run(t, w, evening)
	require.Zero(t, res.Differed)
	require.True(t, res.UsersChecked, "analytics' user counts are checked on every run")
	require.False(t, res.CopiesChecked, "user_directory and recipients are checked at 07:00 only")
	require.Contains(t, w.calls, "analytics-users")
	require.NotContains(t, w.calls, "directory")
	require.NotContains(t, w.calls, "recipients")
	require.NotContains(t, w.calls, "repair")
}

// Flow 21: analytics' user counts are compared at 19:00 too, and a difference
// at both checks re-sends every user.
func TestStatsCheck_EveningRunChecksAnalyticsUsers(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, userDiff: true}
	res, _ := run(t, w, evening)
	require.True(t, res.UsersChecked)
	require.False(t, res.CopiesChecked)
	require.True(t, res.UsersRepaired)
	require.Contains(t, w.calls, "resend")
	require.NotContains(t, w.calls, "directory")
	require.NotContains(t, w.calls, "recipients")
}

// At 19:00 a user_directory difference is not looked at; at 07:00 it is, and
// it re-sends every user.
func TestStatsCheck_DirectoryDifferenceOnlyAtMorningRun(t *testing.T) {
	c := course(1)
	fresh := func() *world {
		return &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, dirDiff: true}
	}
	w := fresh()
	res, _ := run(t, w, evening)
	require.False(t, res.UsersRepaired)
	require.NotContains(t, w.calls, "resend")

	w = fresh()
	res, _ = run(t, w, morning)
	require.True(t, res.CopiesChecked)
	require.True(t, res.UsersRepaired)
	require.Contains(t, w.calls, "directory")
	require.Contains(t, w.calls, "recipients")
}

func TestStatsCheck_LagIsNotRepaired(t *testing.T) {
	c := course(3)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: course(2)}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, fixAfter: 1}
	res, _ := run(t, w, evening)
	require.Equal(t, 1, res.Differed)
	require.Zero(t, res.Repaired, "caught up by the recheck")
	require.NotContains(t, w.calls, "repair")
}

func TestStatsCheck_DifferenceAtBothChecksIsRepaired(t *testing.T) {
	c := course(3)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: course(2)}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}}
	res, _ := run(t, w, evening)
	require.Equal(t, 1, res.Repaired)
	require.Contains(t, w.calls, "repair")
	require.Contains(t, w.calls, "delete")
	require.Equal(t, 1, w.published, "the repair's event is published")
}

func TestStatsCheck_MorningRunChecksAndResendsUsers(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, userDiff: true}
	res, _ := run(t, w, morning)
	require.True(t, res.UsersChecked)
	require.True(t, res.CopiesChecked)
	require.True(t, res.UsersRepaired)
	require.Contains(t, w.calls, "resend")
}

// The owner stopped at a full page: the next page starts after its last row,
// not after analytics' page, and analytics' rows are read again from there.
func TestStatsCheck_RepairResumesWhereTheOwnerStopped(t *testing.T) {
	c := course(3)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: course(2)}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, throughOnce: true}
	res, _ := run(t, w, evening)
	require.Equal(t, 1, res.Repaired)
	require.Len(t, w.rowsAfter, 2)
	require.Nil(t, w.rowsAfter[0])
	require.Equal(t, "01937000-0000-7000-8000-0000000000ff", w.rowsAfter[1].String())
}

// A resend longer than PagesPerRun pages continues as new and still covers
// every page.
func TestStatsCheck_ResendContinuesAsNew(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, userDiff: true, resendPages: statswf.PagesPerRun*2 + 1}
	res, _ := run(t, w, morning)
	require.True(t, res.UsersRepaired)
	require.Equal(t, statswf.PagesPerRun*2+1, w.resends)
}

// One course's failed repair is counted and does not stop the others.
func TestStatsCheck_AFailedRepairDoesNotStopTheRest(t *testing.T) {
	a, b := course(3), course(5)
	b.CourseID = uuid.MustParse("01937000-0000-7000-8000-000000000002")
	stale := func(c statsflow.CourseCount) statsflow.CourseCount { c.Active--; return c }
	w := &world{
		analytics:  map[uuid.UUID]statsflow.CourseCount{a.CourseID: stale(a), b.CourseID: stale(b)},
		owner:      map[uuid.UUID]statsflow.CourseCount{a.CourseID: a, b.CourseID: b},
		failRepair: map[uuid.UUID]bool{a.CourseID: true},
	}
	res, _ := run(t, w, evening)
	require.Equal(t, 1, res.Repaired)
	require.Equal(t, 1, res.RepairsFailed)
}

// A course only the owner has is found on the owner's side.
func TestStatsCheck_ACourseAnalyticsLacksIsFound(t *testing.T) {
	c := course(2)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}}
	res, _ := run(t, w, evening)
	require.Equal(t, 1, res.Differed)
	require.Equal(t, 1, res.Repaired)
}

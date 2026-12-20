package stats_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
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
	// failUsers makes analytics' user counts fail for good (a failed run).
	failUsers bool
	published int
	// throughOnce: the owner's first repair page stops early (Repaired.Through).
	throughOnce bool
	rowsAfter   []*uuid.UUID
	// resendPages is how many full pages identity has (default 1).
	resendPages int
	resends     int
	// resentIDs are the users re-sent one by one.
	resentIDs []uuid.UUID
	// failRepair makes the repair of these courses fail for good.
	failRepair map[uuid.UUID]bool
	// repaired lists the courses whose repair ran.
	repaired []uuid.UUID
	// users is identity's digests of each user; dir and rcpt are the copies'
	// (the stubs store digests, so the salt plays no part). copiesFixAfter
	// makes the copies catch up with identity after that many page reads of
	// identity (lag).
	users          map[uuid.UUID]statsflow.UserDigest
	dir, rcpt      map[uuid.UUID]string
	copiesFixAfter int
	identityReads  int
	// identityAfters and copyUptos record the page bounds asked.
	identityAfters []*uuid.UUID
	copyUptos      []*uuid.UUID
}

// healthy is a world of n users whose copies match identity.
func healthyUsers(w *world, n int) []uuid.UUID {
	w.users, w.dir, w.rcpt = map[uuid.UUID]statsflow.UserDigest{}, map[uuid.UUID]string{}, map[uuid.UUID]string{}
	ids := make([]uuid.UUID, n)
	for i := range ids {
		ids[i] = uuid.MustParse(fmt.Sprintf("01937000-0000-7000-8000-%012x", i+1))
		d := statsflow.UserDigest{UserID: ids[i], Directory: "d" + ids[i].String(), Recipient: "r" + ids[i].String()}
		w.users[ids[i]], w.dir[ids[i]], w.rcpt[ids[i]] = d, d.Directory, d.Recipient
	}
	return ids
}

func sortedIDs[V any](m map[uuid.UUID]V) []uuid.UUID {
	ids := make([]uuid.UUID, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })
	return ids
}

func out(t *testing.T, v any) eventflow.Outcome {
	o, err := eventflow.NewOutcome(v, nil)
	require.NoError(t, err)
	return o
}

func (w *world) note(name string) { w.mu.Lock(); w.calls = append(w.calls, name); w.mu.Unlock() }

func run(t *testing.T, w *world, start time.Time) (statswf.Result, *testsuite.TestWorkflowEnvironment) {
	env := setup(t, w, start, nil)
	env.ExecuteWorkflow(statswf.StatsCheckWorkflow)
	require.NoError(t, env.GetWorkflowError())
	var res statswf.Result
	require.NoError(t, env.GetWorkflowResult(&res))
	return res, env
}

func setup(t *testing.T, w *world, start time.Time, logger log.Logger) *testsuite.TestWorkflowEnvironment {
	var suite testsuite.WorkflowTestSuite
	if logger != nil {
		suite.SetLogger(logger)
	}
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
		w.mu.Lock()
		if in.After == nil {
			w.repaired = append(w.repaired, in.CourseID)
		}
		w.mu.Unlock()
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
		if w.failUsers {
			return eventflow.Outcome{}, temporal.NewNonRetryableApplicationError("broken", eventflow.AppErrorType, nil)
		}
		if w.userDiff {
			return users(1), nil
		}
		return users(2), nil
	})
	reg(statsflow.ActivityIdentityUsers, func(context.Context) (eventflow.Outcome, error) { return users(2), nil })
	reg(statsflow.ActivityIdentityDigests, func(_ context.Context, in statsflow.DigestInput) (eventflow.Outcome, error) {
		w.note("identity-digests")
		w.mu.Lock()
		defer w.mu.Unlock()
		w.identityReads++
		w.identityAfters = append(w.identityAfters, in.After)
		if w.copiesFixAfter > 0 && w.identityReads > w.copiesFixAfter {
			w.dir, w.rcpt = map[uuid.UUID]string{}, map[uuid.UUID]string{}
			for id, d := range w.users {
				w.dir[id], w.rcpt[id] = d.Directory, d.Recipient
			}
		}
		var page statsflow.UserDigests
		if len(in.IDs) > 0 {
			for _, id := range in.IDs {
				if d, ok := w.users[id]; ok {
					page.Users = append(page.Users, d)
				}
			}
			return out(t, page), nil
		}
		for _, id := range sortedIDs(w.users) {
			if in.After != nil && id.String() <= in.After.String() {
				continue
			}
			page.Users = append(page.Users, w.users[id])
			if len(page.Users) == in.Limit {
				next := id
				page.Next = &next
				break
			}
		}
		return out(t, page), nil
	})
	copyStub := func(name string, m func() map[uuid.UUID]string) func(context.Context, statsflow.DigestInput) (eventflow.Outcome, error) {
		return func(_ context.Context, in statsflow.DigestInput) (eventflow.Outcome, error) {
			w.note(name)
			w.mu.Lock()
			defer w.mu.Unlock()
			rows := m()
			var page statsflow.Digests
			if len(in.IDs) > 0 {
				for _, id := range in.IDs {
					if h, ok := rows[id]; ok {
						page.Rows = append(page.Rows, statsflow.Digest{UserID: id, Hash: h})
					}
				}
				return out(t, page), nil
			}
			if name == "directory" {
				w.copyUptos = append(w.copyUptos, in.Upto)
			}
			for _, id := range sortedIDs(rows) {
				if (in.After != nil && id.String() <= in.After.String()) || (in.Upto != nil && id.String() > in.Upto.String()) {
					continue
				}
				page.Rows = append(page.Rows, statsflow.Digest{UserID: id, Hash: rows[id]})
				if len(page.Rows) == in.Limit {
					next := id
					page.Next = &next
					break
				}
			}
			return out(t, page), nil
		}
	}
	reg(statsflow.ActivityCourseDirectory, copyStub("directory", func() map[uuid.UUID]string { return w.dir }))
	reg(statsflow.ActivityRecipients, copyStub("recipients", func() map[uuid.UUID]string { return w.rcpt }))
	reg(statsflow.ActivityIdentityResend, func(_ context.Context, in statsflow.ResendInput) (eventflow.Outcome, error) {
		w.note("resend")
		w.mu.Lock()
		defer w.mu.Unlock()
		if len(in.IDs) > 0 {
			n := 0
			for _, id := range in.IDs {
				w.resentIDs = append(w.resentIDs, id)
				if _, ok := w.users[id]; ok {
					n++
				}
			}
			return out(t, statsflow.Resent{Resent: n}), nil
		}
		w.resends++
		page := statsflow.Resent{Resent: 2}
		if w.resends < max(w.resendPages, 1) {
			next := uuid.New()
			page.Next = &next
		}
		return out(t, page), nil
	})
	env.RegisterActivityWithOptions(func(eventflow.EventInput) error { w.mu.Lock(); w.published++; w.mu.Unlock(); return nil },
		activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	return env
}

// recorder keeps the workflow's error logs.
type recorder struct {
	mu     sync.Mutex
	errors [][]any
}

func (r *recorder) Debug(string, ...any) {}
func (r *recorder) Info(string, ...any)  {}
func (r *recorder) Warn(string, ...any)  {}

func (r *recorder) Error(msg string, keyvals ...any) {
	r.mu.Lock()
	r.errors = append(r.errors, append([]any{msg}, keyvals...))
	r.mu.Unlock()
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

// At 19:00 a user_directory difference is not looked at; at 07:00 it is,
// row by row, and only that user is re-sent (P10).
func TestStatsCheck_DirectoryDifferenceOnlyAtMorningRun(t *testing.T) {
	c := course(1)
	var wrong uuid.UUID
	fresh := func() *world {
		w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}}
		ids := healthyUsers(w, 3)
		wrong = ids[1]
		w.dir[wrong] = "an old name"
		return w
	}
	w := fresh()
	res, _ := run(t, w, evening)
	require.False(t, res.UsersRepaired)
	require.NotContains(t, w.calls, "resend")
	require.NotContains(t, w.calls, "directory")

	w = fresh()
	res, _ = run(t, w, morning)
	require.True(t, res.CopiesChecked)
	require.True(t, res.UsersRepaired)
	require.False(t, res.UsersResentAll)
	require.Equal(t, 1, res.CopyRowsDiffered)
	require.Equal(t, []uuid.UUID{wrong}, w.resentIDs, "only the differing user is re-sent")
	require.Zero(t, w.resends, "no full resend")
}

// A suspend the recipients copy lost leaves the total unchanged; the row
// compare finds it (the status is in the digest).
func TestStatsCheck_LostSuspendInRecipientsIsFound(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}}
	ids := healthyUsers(w, 4)
	w.rcpt[ids[2]] = "still active"
	res, _ := run(t, w, morning)
	require.True(t, res.UsersRepaired)
	require.Equal(t, []uuid.UUID{ids[2]}, w.resentIDs)
}

// A deleted user's directory row is compared by presence only (the copy keeps
// the name it had); a missing row still differs.
func TestStatsCheck_DeletedUserDirectoryByPresence(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}}
	ids := healthyUsers(w, 3)
	d := w.users[ids[0]]
	d.Directory = ""
	w.users[ids[0]] = d
	w.dir[ids[0]] = "the name at deletion"
	delete(w.dir, ids[1])
	res, _ := run(t, w, morning)
	require.True(t, res.UsersRepaired)
	require.Equal(t, []uuid.UUID{ids[1]}, w.resentIDs)
}

// A copy row identity has no user for differs; its resend sends nothing and
// is logged, and the next run does not re-send everyone.
func TestStatsCheck_ExtraCopyRowIsNotAFullResend(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}}
	healthyUsers(w, 2)
	extra := uuid.MustParse("01937000-0000-7000-8000-0000000fffff")
	w.rcpt[extra] = "someone"
	res, _ := run(t, w, morning)
	require.Equal(t, []uuid.UUID{extra}, w.resentIDs)
	require.False(t, res.UsersResentAll)
	require.Zero(t, w.resends)
}

// Copies that catch up by the recheck are lag: nothing is re-sent.
func TestStatsCheck_CopyLagIsNotRepaired(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, copiesFixAfter: 1}
	ids := healthyUsers(w, 2)
	delete(w.rcpt, ids[0])
	res, _ := run(t, w, morning)
	require.Equal(t, 1, res.CopyRowsDiffered)
	require.False(t, res.UsersRepaired)
	require.NotContains(t, w.calls, "resend")
}

// Users are compared a page at a time: the copies are read up to identity's
// last id of the page, and to the end on the last page.
func TestStatsCheck_CopyComparePages(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}}
	ids := healthyUsers(w, 2*statsflow.Page+5)
	wrong := ids[2*statsflow.Page+1]
	w.dir[wrong] = "x"
	res, _ := run(t, w, morning)
	require.Equal(t, []uuid.UUID{wrong}, w.resentIDs)
	require.Equal(t, 1, res.UsersResent)
	// first check: three pages; recheck: one page of ids.
	require.Len(t, w.identityAfters, 4)
	require.Nil(t, w.identityAfters[0])
	require.Equal(t, ids[statsflow.Page-1], *w.identityAfters[1])
	require.Equal(t, []*uuid.UUID{&ids[statsflow.Page-1], &ids[2*statsflow.Page-1], nil}, w.copyUptos)
}

// More than MaxUserRepairs differing users re-send everyone.
func TestStatsCheck_MassCopyDifferenceResendsEveryone(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}}
	healthyUsers(w, statsflow.MaxUserRepairs+1)
	w.rcpt = map[uuid.UUID]string{}
	res, _ := run(t, w, morning)
	require.True(t, res.UsersResentAll)
	require.Empty(t, w.resentIDs)
	require.Equal(t, 1, w.resends)
}

// More than MaxRepairs differing courses: MaxRepairs are repaired, and the
// share rotates from one run to the next.
func TestStatsCheck_MaxRepairsRotates(t *testing.T) {
	fresh := func() *world {
		w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{}, owner: map[uuid.UUID]statsflow.CourseCount{}}
		for i := 0; i < statsflow.MaxRepairs+1; i++ {
			c := statsflow.CourseCount{CourseID: uuid.MustParse(fmt.Sprintf("01937000-0000-7000-8000-%012x", i+1)), Status: "live", Active: 2}
			w.owner[c.CourseID] = c
			c.Active = 1
			w.analytics[c.CourseID] = c
		}
		return w
	}
	skipped := func(w *world) uuid.UUID {
		done := map[uuid.UUID]bool{}
		for _, id := range w.repaired {
			done[id] = true
		}
		for id := range w.owner {
			if !done[id] {
				return id
			}
		}
		return uuid.Nil
	}
	w1 := fresh()
	res, _ := run(t, w1, evening)
	require.Equal(t, statsflow.MaxRepairs, res.Repaired)
	require.Equal(t, 1, res.RepairsSkipped)
	w2 := fresh()
	_, _ = run(t, w2, evening.Add(12*time.Hour))
	require.NotEqual(t, skipped(w1), skipped(w2), "the next run skips a different course")
}

// A failed run is logged as an alert.
func TestStatsCheck_FailedRunAlerts(t *testing.T) {
	c := course(1)
	w := &world{analytics: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, owner: map[uuid.UUID]statsflow.CourseCount{c.CourseID: c}, failUsers: true}
	rec := &recorder{}
	env := setup(t, w, evening, rec)
	env.ExecuteWorkflow(statswf.StatsCheckWorkflow)
	require.Error(t, env.GetWorkflowError())
	rec.mu.Lock()
	defer rec.mu.Unlock()
	found := false
	for _, e := range rec.errors {
		for i := 1; i+1 < len(e); i += 2 {
			if e[i] == "alert" && e[i+1] == true {
				found = true
			}
		}
	}
	require.True(t, found, "the failed run is logged with alert=true: %v", rec.errors)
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

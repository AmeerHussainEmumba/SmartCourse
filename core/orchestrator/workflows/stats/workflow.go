// Package stats is the twice-daily stats check (sequence doc, flow 21): a
// Temporal schedule starts StatsCheckWorkflow at 07:00 and 19:00
// Asia/Karachi (skipping a run while the last is still going). It compares
// analytics' figures with the owners', waits 5 minutes, rechecks only what
// differed, and repairs what differs at both checks row by row: the owner
// re-sends the rows analytics has wrong as full-state resync events, and
// analytics deletes rows the owner does not have. Every run also compares
// analytics' user counts with identity's (every user is re-sent when they
// differ at both checks); the 07:00 run adds course's user_directory and
// notification's recipients, compared with identity row by row (P10): only
// the users whose rows differ at both checks are re-sent.
package stats

import (
	"encoding/json"
	"sort"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Registry is what Register needs of a worker.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers the workflow by its contract name.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(StatsCheckWorkflow, workflow.RegisterOptions{Name: statsflow.WorkflowName})
	r.RegisterWorkflowWithOptions(ComparePageWorkflow, workflow.RegisterOptions{Name: ComparePageName})
	r.RegisterWorkflowWithOptions(RepairCourseWorkflow, workflow.RegisterOptions{Name: RepairCourseName})
	r.RegisterWorkflowWithOptions(ResendUsersWorkflow, workflow.RegisterOptions{Name: ResendUsersName})
	r.RegisterWorkflowWithOptions(CompareUsersPageWorkflow, workflow.RegisterOptions{Name: CompareUsersPageName})
}

// The run's children. Each page of the compare, each course's repair and the
// user resend run in child workflows (the repair and the resend continuing as
// new every PagesPerRun pages), so the run's own history holds only their small
// results: one resync event costs three history events and a page's figures
// some hundred kilobytes, and a single history would hit Temporal's limits
// (51,200 events, 50 MB) near 17,000 events or a few tens of thousands of
// courses.
const (
	ComparePageName  = "StatsComparePageWorkflow"
	RepairCourseName = "StatsRepairCourseWorkflow"
	ResendUsersName  = "StatsResendUsersWorkflow"
	// CompareUsersPageName compares a page of identity's users with the
	// user_directory and recipients copies (the 07:00 run).
	CompareUsersPageName = "StatsCompareUsersPageWorkflow"
	// PagesPerRun is how many pages of events a repair or resend publishes
	// before it continues as new (5 x 1,000 events is about 15,000 history
	// events).
	PagesPerRun = 5
)

// child runs a child workflow with a deterministic id under the run's.
func child(ctx workflow.Context, suffix, name string, in, out any) error {
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID + "/" + suffix,
	})
	return workflow.ExecuteChildWorkflow(cctx, name, in).Get(ctx, out)
}

func opts(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute, MaximumAttempts: 10,
			NonRetryableErrorTypes: []string{eventflow.AppErrorType},
		},
	})
}

func run(ctx workflow.Context, name string, in, out any) error {
	var o eventflow.Outcome
	var err error
	if in == nil {
		err = workflow.ExecuteActivity(ctx, name).Get(ctx, &o)
	} else {
		err = workflow.ExecuteActivity(ctx, name, in).Get(ctx, &o)
	}
	if err != nil {
		return err
	}
	if out != nil && len(o.Result) > 0 {
		if err := json.Unmarshal(o.Result, out); err != nil {
			return err
		}
	}
	for _, ev := range o.All() {
		if err := eventflow.Publish(ctx, ev); err != nil {
			return err
		}
	}
	return nil
}

// Result is the run's summary.
type Result struct {
	Differed     int  `json:"differed"`
	Repaired     int  `json:"repaired"`
	UsersChecked bool `json:"users_checked"`
	// CopiesChecked: the 07:00 run also compared course's user_directory and
	// notification's recipients with identity row by row (flow 21, P10).
	CopiesChecked bool `json:"copies_checked"`
	// UsersRepaired: users were re-sent, every user (UsersResentAll) or only
	// those whose copy rows differed at both checks (UsersResent of them).
	UsersRepaired  bool `json:"users_repaired"`
	UsersResentAll bool `json:"users_resent_all"`
	UsersResent    int  `json:"users_resent"`
	// CopyRowsDiffered is how many users' copy rows differed at the first
	// check (MaxUserRepairs+1 means more than MaxUserRepairs).
	CopyRowsDiffered int `json:"copy_rows_differed"`
	RepairsSkipped   int `json:"repairs_skipped"`
	RepairsFailed    int `json:"repairs_failed"`
}

// StatsCheckWorkflow is one run of the check. A failed run is logged as an
// alert: the schedule starts the next one regardless, so nothing else would
// tell anyone.
func StatsCheckWorkflow(ctx workflow.Context) (res Result, err error) {
	defer func() {
		if err != nil {
			workflow.GetLogger(ctx).Error("the stats check run failed; the next scheduled run tries again", "alert", true, "error", err)
		}
	}()
	return statsCheck(ctx)
}

func statsCheck(ctx workflow.Context) (Result, error) {
	ctx = opts(ctx)
	var res Result
	// Analytics' user counts are checked on every run; the user_directory and
	// recipients copies only at 07:00 (flow 21).
	res.UsersChecked = true
	res.CopiesChecked = morningRun(ctx)
	// The digests' salt: the run's id, so a digest means nothing outside it.
	salt := workflow.GetInfo(ctx).WorkflowExecution.ID

	differ, err := compareAll(ctx)
	if err != nil {
		return res, err
	}
	usersDiffer, err := analyticsUsersDiffer(ctx)
	if err != nil {
		return res, err
	}
	var copyIDs []uuid.UUID
	copyAll := false
	if res.CopiesChecked {
		if copyIDs, copyAll, err = compareCopies(ctx, salt, "users-1", nil); err != nil {
			return res, err
		}
		res.CopyRowsDiffered = len(copyIDs)
		if copyAll {
			res.CopyRowsDiffered = statsflow.MaxUserRepairs + 1
		}
	}
	res.Differed = len(differ)
	if len(differ) == 0 && !usersDiffer && len(copyIDs) == 0 && !copyAll {
		return res, nil
	}
	if err := workflow.Sleep(ctx, statsflow.RecheckAfter); err != nil {
		return res, err
	}
	still, err := compareIDs(ctx, differ)
	if err != nil {
		return res, err
	}
	if len(still) > statsflow.MaxRepairs {
		res.RepairsSkipped = len(still) - statsflow.MaxRepairs
		workflow.GetLogger(ctx).Error("too many courses differ at both checks; repairing a rotating share", "alert", true, "differ", len(still), "repaired", statsflow.MaxRepairs)
		still = rotate(still, workflow.GetInfo(ctx).WorkflowStartTime)
	}
	for _, c := range still {
		if err := child(ctx, "repair-"+c.CourseID.String(), RepairCourseName, RepairArgs{Course: c}, nil); err != nil {
			// One course's failure does not starve the others or the users.
			workflow.GetLogger(ctx).Error("a course repair failed; the next run tries again", "alert", true, "course_id", c.CourseID, "error", err)
			res.RepairsFailed++
			continue
		}
		res.Repaired++
	}
	resendAll := false
	if usersDiffer {
		if resendAll, err = analyticsUsersDiffer(ctx); err != nil {
			return res, err
		}
	}
	var resend []uuid.UUID
	if !resendAll && (copyAll || len(copyIDs) > 0) {
		// Recheck only the users that differed (all of them again when too
		// many did: a mass difference re-sends everyone).
		var again []uuid.UUID
		if again, copyAll, err = compareCopies(ctx, salt, "users-2", copyIDs); err != nil {
			return res, err
		}
		if copyAll {
			workflow.GetLogger(ctx).Error("too many users' copy rows differ at both checks; re-sending every user", "alert", true, "max", statsflow.MaxUserRepairs)
			resendAll = true
		}
		resend = again
	}
	switch {
	case resendAll:
		if err := child(ctx, "resend-users", ResendUsersName, ResendArgs{}, nil); err != nil {
			return res, err
		}
		res.UsersRepaired, res.UsersResentAll = true, true
	case len(resend) > 0:
		if err := child(ctx, "resend-users", ResendUsersName, ResendArgs{IDs: resend}, nil); err != nil {
			return res, err
		}
		res.UsersRepaired, res.UsersResent = true, len(resend)
	}
	return res, nil
}

// rotate picks MaxRepairs of the courses, starting at a different place each
// run (by the run's half-day), so courses that never converge cannot take
// every run's slots.
func rotate(still []statsflow.CourseCount, start time.Time) []statsflow.CourseCount {
	off := int(start.Unix()/(12*3600)) * statsflow.MaxRepairs % len(still)
	rotated := make([]statsflow.CourseCount, 0, statsflow.MaxRepairs)
	for i := 0; i < statsflow.MaxRepairs; i++ {
		rotated = append(rotated, still[(off+i)%len(still)])
	}
	return rotated
}

// morningRun reports whether this is the 07:00 run (the schedule's start time
// in Asia/Karachi is before noon).
func morningRun(ctx workflow.Context) bool {
	loc, err := time.LoadLocation(statsflow.ScheduleZone)
	if err != nil {
		loc = time.FixedZone("PKT", 5*3600)
	}
	return workflow.GetInfo(ctx).WorkflowStartTime.In(loc).Hour() < 12
}

// compareAll reads every course on both sides, analytics first, and returns
// the courses whose figures or status differ. Each page is compared in a
// child workflow that returns only the differing courses.
func compareAll(ctx workflow.Context) ([]statsflow.CourseCount, error) {
	differ := map[uuid.UUID]statsflow.CourseCount{}
	for _, side := range []string{SideAnalytics, SideOwner} {
		var after *uuid.UUID
		for n := 0; ; n++ {
			var page ComparedPage
			if err := child(ctx, "compare-"+side+"-"+strconv.Itoa(n), ComparePageName, ComparePageArgs{Side: side, After: after}, &page); err != nil {
				return nil, err
			}
			for _, c := range page.Differ {
				differ[c.CourseID] = c
			}
			if page.Next == nil {
				break
			}
			after = page.Next
		}
	}
	return sorted(differ), nil
}

// The two sides compareAll pages through: analytics' courses (compared with
// the owner's figures), then the owner's course ids (only those analytics
// reports missing are compared; the rest were compared on analytics' side).
const (
	SideAnalytics = "analytics"
	SideOwner     = "owner"
)

// ComparePageArgs is one page of the compare.
type ComparePageArgs struct {
	Side  string     `json:"side"`
	After *uuid.UUID `json:"after,omitempty"`
}

// ComparedPage is a compared page: the differing courses and the next cursor.
type ComparedPage struct {
	Differ []statsflow.CourseCount `json:"differ"`
	Next   *uuid.UUID              `json:"next,omitempty"`
}

// ComparePageWorkflow compares one page of courses, analytics read first.
func ComparePageWorkflow(ctx workflow.Context, in ComparePageArgs) (ComparedPage, error) {
	ctx = opts(ctx)
	differ := map[uuid.UUID]statsflow.CourseCount{}
	var out ComparedPage
	switch in.Side {
	case SideAnalytics:
		var page statsflow.Counts
		if err := run(ctx, statsflow.ActivityAnalyticsCoursePage, statsflow.PageInput{After: in.After, Limit: statsflow.Page}, &page); err != nil {
			return out, err
		}
		if err := diffWithOwner(ctx, page.Courses, differ); err != nil {
			return out, err
		}
		out.Next = page.Next
	default:
		var ids statsflow.IDs
		if err := run(ctx, statsflow.ActivityCourseIDs, statsflow.PageInput{After: in.After, Limit: statsflow.Page}, &ids); err != nil {
			return out, err
		}
		if len(ids.IDs) > 0 {
			var theirs statsflow.Counts
			if err := run(ctx, statsflow.ActivityAnalyticsCourseCounts, statsflow.IDsInput{IDs: ids.IDs}, &theirs); err != nil {
				return out, err
			}
			missing := make([]statsflow.CourseCount, 0)
			for _, c := range theirs.Courses {
				if c.Status == "missing" {
					missing = append(missing, c)
				}
			}
			if err := diffWithOwner(ctx, missing, differ); err != nil {
				return out, err
			}
		}
		out.Next = ids.Next
	}
	out.Differ = sorted(differ)
	return out, nil
}

func sorted(m map[uuid.UUID]statsflow.CourseCount) []statsflow.CourseCount {
	out := make([]statsflow.CourseCount, 0, len(m))
	for _, c := range m {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CourseID.String() < out[j].CourseID.String() })
	return out
}

// diffWithOwner reads the owner's figures of analytics' courses and records
// those that differ (with analytics' side, for the repair).
func diffWithOwner(ctx workflow.Context, theirs []statsflow.CourseCount, differ map[uuid.UUID]statsflow.CourseCount) error {
	if len(theirs) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(theirs))
	for i, c := range theirs {
		ids[i] = c.CourseID
	}
	var mine statsflow.Counts
	if err := run(ctx, statsflow.ActivityCourseCounts, statsflow.IDsInput{IDs: ids}, &mine); err != nil {
		return err
	}
	owner := map[uuid.UUID]statsflow.CourseCount{}
	for _, c := range mine.Courses {
		owner[c.CourseID] = c
	}
	for _, c := range theirs {
		o := owner[c.CourseID]
		if c.Status == "missing" && o.Status == "deleted" {
			continue // neither side has it
		}
		if statsflow.Differs(c, o) {
			differ[c.CourseID] = c
		}
	}
	return nil
}

// compareIDs rechecks only the given courses, analytics first.
func compareIDs(ctx workflow.Context, list []statsflow.CourseCount) ([]statsflow.CourseCount, error) {
	differ := map[uuid.UUID]statsflow.CourseCount{}
	for start := 0; start < len(list); start += statsflow.Page {
		end := min(start+statsflow.Page, len(list))
		ids := make([]uuid.UUID, 0, end-start)
		for _, c := range list[start:end] {
			ids = append(ids, c.CourseID)
		}
		var theirs statsflow.Counts
		if err := run(ctx, statsflow.ActivityAnalyticsCourseCounts, statsflow.IDsInput{IDs: ids}, &theirs); err != nil {
			return nil, err
		}
		if err := diffWithOwner(ctx, theirs.Courses, differ); err != nil {
			return nil, err
		}
	}
	return sorted(differ), nil
}

// RepairArgs is a course's repair, from After on.
type RepairArgs struct {
	Course statsflow.CourseCount `json:"course"`
	After  *uuid.UUID            `json:"after,omitempty"`
}

// RepairCourseWorkflow pages analytics' rows of the course and has the owner
// re-send what differs; rows the owner does not have are deleted from
// analytics. It continues as new every PagesPerRun pages.
func RepairCourseWorkflow(ctx workflow.Context, in RepairArgs) error {
	ctx = opts(ctx)
	after := in.After
	for n := 0; ; n++ {
		if n == PagesPerRun {
			return workflow.NewContinueAsNewError(ctx, RepairCourseName, RepairArgs{Course: in.Course, After: after})
		}
		var rows statsflow.Rows
		if err := run(ctx, statsflow.ActivityAnalyticsRows, statsflow.RowsInput{CourseID: in.Course.CourseID, After: after, Limit: statsflow.Page}, &rows); err != nil {
			return err
		}
		var rep statsflow.Repaired
		if err := run(ctx, statsflow.ActivityCourseRepair, statsflow.RepairInput{
			CourseID: in.Course.CourseID, AnalyticsStatus: in.Course.Status, After: after, Rows: rows.Rows, Last: rows.Next == nil,
		}, &rep); err != nil {
			return err
		}
		if len(rep.Missing) > 0 {
			if err := run(ctx, statsflow.ActivityAnalyticsDelete, statsflow.DeleteInput{CourseID: in.Course.CourseID, IDs: rep.Missing}, nil); err != nil {
				return err
			}
		}
		switch {
		case rep.Through != nil: // the owner stopped at a full page
			after = rep.Through
		case rows.Next == nil:
			return nil
		default:
			after = rows.Next
		}
	}
}

// analyticsUsersDiffer compares analytics' user counts (by role and status)
// with identity's, analytics read first.
func analyticsUsersDiffer(ctx workflow.Context) (bool, error) {
	var theirs statsflow.UserCounts
	if err := run(ctx, statsflow.ActivityAnalyticsUsers, nil, &theirs); err != nil {
		return false, err
	}
	var mine statsflow.UserCounts
	if err := run(ctx, statsflow.ActivityIdentityUsers, nil, &mine); err != nil {
		return false, err
	}
	if theirs.Total != mine.Total {
		return true, nil
	}
	for k, n := range mine.Counts {
		if theirs.Counts[k] != n {
			return true, nil
		}
	}
	return false, nil
}

// compareCopies compares course's user_directory and notification's
// recipients with identity row by row, a page at a time in child workflows
// (prefix names them). With ids it rechecks only those users. It returns the
// users whose rows differ, sorted, or all=true when more than MaxUserRepairs
// do (the ids are then not kept).
func compareCopies(ctx workflow.Context, salt, prefix string, ids []uuid.UUID) (differ []uuid.UUID, all bool, err error) {
	differ = []uuid.UUID{}
	add := func(page ComparedUsers) bool {
		differ = append(differ, page.Differ...)
		return len(differ) > statsflow.MaxUserRepairs
	}
	if len(ids) > 0 {
		for n, start := 0, 0; start < len(ids); n, start = n+1, start+statsflow.Page {
			var page ComparedUsers
			in := CompareUsersArgs{Salt: salt, IDs: ids[start:min(start+statsflow.Page, len(ids))]}
			if err := child(ctx, prefix+"-"+strconv.Itoa(n), CompareUsersPageName, in, &page); err != nil {
				return nil, false, err
			}
			if add(page) {
				return nil, true, nil
			}
		}
		return sortIDs(differ), false, nil
	}
	var after *uuid.UUID
	for n := 0; ; n++ {
		var page ComparedUsers
		if err := child(ctx, prefix+"-"+strconv.Itoa(n), CompareUsersPageName, CompareUsersArgs{Salt: salt, After: after}, &page); err != nil {
			return nil, false, err
		}
		if add(page) {
			return nil, true, nil
		}
		if page.Next == nil {
			return sortIDs(differ), false, nil
		}
		after = page.Next
	}
}

func sortIDs(ids []uuid.UUID) []uuid.UUID {
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })
	return ids
}

// CompareUsersArgs is one page of the copies' compare: identity's users after
// After, or the users IDs (a recheck).
type CompareUsersArgs struct {
	Salt  string      `json:"salt"`
	After *uuid.UUID  `json:"after,omitempty"`
	IDs   []uuid.UUID `json:"ids,omitempty"`
}

// ComparedUsers is a compared page: the users whose copy rows differ, and
// the next cursor.
type ComparedUsers struct {
	Differ []uuid.UUID `json:"differ"`
	Next   *uuid.UUID  `json:"next,omitempty"`
}

// CompareUsersPageWorkflow compares a page of identity's users with the
// user_directory and recipients rows of the same id range (or the same ids).
// A user differs when a copy lacks the row, holds a different digest (the
// directory's name; the recipient's email, name and status), or holds a row
// identity has no user for. Only digests salted with the run's id cross the
// workflow, never an email or a name. The copies are read after identity:
// identity's last id bounds the page, and an event applied in between shows as
// a difference the recheck clears.
func CompareUsersPageWorkflow(ctx workflow.Context, in CompareUsersArgs) (ComparedUsers, error) {
	ctx = opts(ctx)
	var out ComparedUsers
	var mine statsflow.UserDigests
	if err := run(ctx, statsflow.ActivityIdentityDigests, statsflow.DigestInput{Salt: in.Salt, After: in.After, IDs: in.IDs, Limit: statsflow.Page}, &mine); err != nil {
		return out, err
	}
	// The copies' rows of the same range: after After up to identity's last
	// id, or to the end on the last page (rows past every user are extras).
	in2 := statsflow.DigestInput{Salt: in.Salt, After: in.After, IDs: in.IDs, Limit: statsflow.Page}
	if len(in.IDs) == 0 && mine.Next != nil {
		in2.Upto = mine.Next
	}
	dir, err := copyDigests(ctx, statsflow.ActivityCourseDirectory, in2)
	if err != nil {
		return out, err
	}
	rcpt, err := copyDigests(ctx, statsflow.ActivityRecipients, in2)
	if err != nil {
		return out, err
	}
	differ := map[uuid.UUID]bool{}
	known := map[uuid.UUID]bool{}
	for _, u := range mine.Users {
		known[u.UserID] = true
		d, ok := dir[u.UserID]
		if !ok || (u.Directory != "" && d != u.Directory) {
			differ[u.UserID] = true
		}
		if r, ok := rcpt[u.UserID]; !ok || r != u.Recipient {
			differ[u.UserID] = true
		}
	}
	extra := 0
	for _, m := range []map[uuid.UUID]string{dir, rcpt} {
		for id := range m {
			if !known[id] && !differ[id] {
				differ[id] = true
				extra++
			}
		}
	}
	if extra > 0 {
		// A copy row of a user identity does not have (or has as pending):
		// a recheck clears one that was in flight; a resend of it sends
		// nothing, so one left after the recheck is logged there.
		workflow.GetLogger(ctx).Warn("copy rows without a user in identity", "count", extra)
	}
	out.Differ = make([]uuid.UUID, 0, len(differ))
	for id := range differ {
		out.Differ = append(out.Differ, id)
	}
	sortIDs(out.Differ)
	out.Next = mine.Next
	return out, nil
}

// copyDigests reads every digest of a copy in the asked range (or ids), a
// page at a time.
func copyDigests(ctx workflow.Context, activity string, in statsflow.DigestInput) (map[uuid.UUID]string, error) {
	out := map[uuid.UUID]string{}
	for {
		var page statsflow.Digests
		if err := run(ctx, activity, in, &page); err != nil {
			return nil, err
		}
		for _, d := range page.Rows {
			out[d.UserID] = d.Hash
		}
		if page.Next == nil || len(in.IDs) > 0 || (in.Upto != nil && *page.Next == *in.Upto) {
			return out, nil
		}
		in.After = page.Next
	}
}

// ResendArgs is the user resend: every user from After on, or only the users
// IDs (at most MaxUserRepairs).
type ResendArgs struct {
	After *uuid.UUID  `json:"after,omitempty"`
	IDs   []uuid.UUID `json:"ids,omitempty"`
}

// ResendUsersWorkflow re-sends every user, a page at a time, continuing as
// new every PagesPerRun pages; with IDs it re-sends only those users.
func ResendUsersWorkflow(ctx workflow.Context, in ResendArgs) error {
	ctx = opts(ctx)
	if len(in.IDs) > 0 {
		resent := 0
		for start := 0; start < len(in.IDs); start += statsflow.Page {
			var page statsflow.Resent
			ids := in.IDs[start:min(start+statsflow.Page, len(in.IDs))]
			if err := run(ctx, statsflow.ActivityIdentityResend, statsflow.ResendInput{IDs: ids, Limit: len(ids)}, &page); err != nil {
				return err
			}
			resent += page.Resent
		}
		if resent < len(in.IDs) {
			workflow.GetLogger(ctx).Error("copy rows without a user in identity at both checks; not repaired", "alert", true, "count", len(in.IDs)-resent)
		}
		return nil
	}
	after := in.After
	for n := 0; ; n++ {
		if n == PagesPerRun {
			return workflow.NewContinueAsNewError(ctx, ResendUsersName, ResendArgs{After: after})
		}
		var page statsflow.Resent
		if err := run(ctx, statsflow.ActivityIdentityResend, statsflow.ResendInput{After: after, Limit: statsflow.Page}, &page); err != nil {
			return err
		}
		if page.Next == nil {
			return nil
		}
		after = page.Next
	}
}

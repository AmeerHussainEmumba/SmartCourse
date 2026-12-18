// Package stats is the twice-daily stats check (sequence doc, flow 21): a
// Temporal schedule starts StatsCheckWorkflow at 07:00 and 19:00
// Asia/Karachi (skipping a run while the last is still going). It compares
// analytics' figures with the owners', waits 5 minutes, rechecks only what
// differed, and repairs what differs at both checks row by row: the owner
// re-sends the rows analytics has wrong as full-state resync events, and
// analytics deletes rows the owner does not have. Every run also compares
// analytics' user counts with identity's; the 07:00 run adds course's
// user_directory and notification's recipients. Every user is re-sent when
// the users differ at both checks.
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
	// notification's recipients (flow 21).
	CopiesChecked  bool `json:"copies_checked"`
	UsersRepaired  bool `json:"users_repaired"`
	RepairsSkipped int  `json:"repairs_skipped"`
	RepairsFailed  int  `json:"repairs_failed"`
}

// StatsCheckWorkflow is one run of the check.
func StatsCheckWorkflow(ctx workflow.Context) (Result, error) {
	ctx = opts(ctx)
	var res Result
	// Analytics' user counts are checked on every run; the user_directory and
	// recipients copies only at 07:00 (flow 21).
	res.UsersChecked = true
	res.CopiesChecked = morningRun(ctx)

	differ, err := compareAll(ctx)
	if err != nil {
		return res, err
	}
	usersDiffer, err := usersDiffer2(ctx, res.CopiesChecked)
	if err != nil {
		return res, err
	}
	res.Differed = len(differ)
	if len(differ) == 0 && !usersDiffer {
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
		workflow.GetLogger(ctx).Error("too many courses differ at both checks; repairing a rotating share", "differ", len(still), "repaired", statsflow.MaxRepairs)
		// Start at a different place each run (by the run's half-day), so
		// courses that never converge cannot take every run's slots.
		off := int(workflow.GetInfo(ctx).WorkflowStartTime.Unix()/(12*3600)) * statsflow.MaxRepairs % len(still)
		rotated := make([]statsflow.CourseCount, 0, statsflow.MaxRepairs)
		for i := 0; i < statsflow.MaxRepairs; i++ {
			rotated = append(rotated, still[(off+i)%len(still)])
		}
		still = rotated
	}
	for _, c := range still {
		if err := child(ctx, "repair-"+c.CourseID.String(), RepairCourseName, RepairArgs{Course: c}, nil); err != nil {
			// One course's failure does not starve the others or the users.
			workflow.GetLogger(ctx).Error("a course repair failed; the next run tries again", "course_id", c.CourseID, "error", err)
			res.RepairsFailed++
			continue
		}
		res.Repaired++
	}
	if usersDiffer {
		again, err := usersDiffer2(ctx, res.CopiesChecked)
		if err != nil {
			return res, err
		}
		if again {
			if err := child(ctx, "resend-users", ResendUsersName, ResendArgs{}, nil); err != nil {
				return res, err
			}
			res.UsersRepaired = true
		}
	}
	return res, nil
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

// usersDiffer2 compares the user copies with identity, the copies read first:
// analytics by role and status always, and with copies also course's
// user_directory and notification's recipients by total (the 07:00 run).
func usersDiffer2(ctx workflow.Context, copies bool) (bool, error) {
	var theirs statsflow.UserCounts
	if err := run(ctx, statsflow.ActivityAnalyticsUsers, nil, &theirs); err != nil {
		return false, err
	}
	var dirTotal, rcptTotal statsflow.Total
	if copies {
		if err := run(ctx, statsflow.ActivityCourseDirectory, nil, &dirTotal); err != nil {
			return false, err
		}
		if err := run(ctx, statsflow.ActivityRecipients, nil, &rcptTotal); err != nil {
			return false, err
		}
	}
	var mine statsflow.UserCounts
	if err := run(ctx, statsflow.ActivityIdentityUsers, nil, &mine); err != nil {
		return false, err
	}
	if theirs.Total != mine.Total {
		return true, nil
	}
	if copies && (dirTotal.Total != mine.Total || rcptTotal.Total != mine.Total) {
		return true, nil
	}
	for k, n := range mine.Counts {
		if theirs.Counts[k] != n {
			return true, nil
		}
	}
	return false, nil
}

// ResendArgs is the user resend, from After on.
type ResendArgs struct {
	After *uuid.UUID `json:"after,omitempty"`
}

// ResendUsersWorkflow re-sends every user, a page at a time, continuing as
// new every PagesPerRun pages.
func ResendUsersWorkflow(ctx workflow.Context, in ResendArgs) error {
	ctx = opts(ctx)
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

// Package stats is the twice-daily stats check (sequence doc, flow 21): a
// Temporal schedule starts StatsCheckWorkflow at 07:00 and 19:00
// Asia/Karachi (skipping a run while the last is still going). It compares
// analytics' figures with the owners', waits 5 minutes, rechecks only what
// differed, and repairs what differs at both checks row by row: the owner
// re-sends the rows analytics has wrong as full-state resync events, and
// analytics deletes rows the owner does not have. The 07:00 run also compares
// the user copies (analytics, course's user_directory, notification's
// recipients) with identity, and re-sends every user when they differ twice.
package stats

import (
	"encoding/json"
	"sort"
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
	Differed       int  `json:"differed"`
	Repaired       int  `json:"repaired"`
	UsersChecked   bool `json:"users_checked"`
	UsersRepaired  bool `json:"users_repaired"`
	RepairsSkipped int  `json:"repairs_skipped"`
}

// StatsCheckWorkflow is one run of the check.
func StatsCheckWorkflow(ctx workflow.Context) (Result, error) {
	ctx = opts(ctx)
	var res Result
	res.UsersChecked = morningRun(ctx)

	differ, err := compareAll(ctx)
	if err != nil {
		return res, err
	}
	usersDiffer := false
	if res.UsersChecked {
		if usersDiffer, err = usersDiffer2(ctx); err != nil {
			return res, err
		}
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
		workflow.GetLogger(ctx).Error("too many courses differ at both checks; repairing the first ones only", "differ", len(still), "repaired", statsflow.MaxRepairs)
		still = still[:statsflow.MaxRepairs]
	}
	for _, c := range still {
		if err := repairCourse(ctx, c); err != nil {
			return res, err
		}
		res.Repaired++
	}
	if usersDiffer {
		again, err := usersDiffer2(ctx)
		if err != nil {
			return res, err
		}
		if again {
			if err := resendUsers(ctx); err != nil {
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
// the courses whose figures or status differ.
func compareAll(ctx workflow.Context) ([]statsflow.CourseCount, error) {
	differ := map[uuid.UUID]statsflow.CourseCount{}
	// Analytics' courses, then the owner's figures of the same ids.
	var after *uuid.UUID
	for {
		var page statsflow.Counts
		if err := run(ctx, statsflow.ActivityAnalyticsCoursePage, statsflow.PageInput{After: after, Limit: statsflow.Page}, &page); err != nil {
			return nil, err
		}
		if err := diffWithOwner(ctx, page.Courses, differ); err != nil {
			return nil, err
		}
		if page.Next == nil {
			break
		}
		after = page.Next
	}
	// The owner's courses analytics may not have: ids first, then analytics'
	// figures, then the owner's.
	after = nil
	for {
		var ids statsflow.IDs
		if err := run(ctx, statsflow.ActivityCourseIDs, statsflow.PageInput{After: after, Limit: statsflow.Page}, &ids); err != nil {
			return nil, err
		}
		if len(ids.IDs) > 0 {
			var theirs statsflow.Counts
			if err := run(ctx, statsflow.ActivityAnalyticsCourseCounts, statsflow.IDsInput{IDs: ids.IDs}, &theirs); err != nil {
				return nil, err
			}
			if err := diffWithOwner(ctx, theirs.Courses, differ); err != nil {
				return nil, err
			}
		}
		if ids.Next == nil {
			break
		}
		after = ids.Next
	}
	return sorted(differ), nil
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

// repairCourse pages analytics' rows of the course and has the owner re-send
// what differs; rows the owner does not have are deleted from analytics.
func repairCourse(ctx workflow.Context, c statsflow.CourseCount) error {
	var after *uuid.UUID
	for {
		var rows statsflow.Rows
		if err := run(ctx, statsflow.ActivityAnalyticsRows, statsflow.RowsInput{CourseID: c.CourseID, After: after, Limit: statsflow.Page}, &rows); err != nil {
			return err
		}
		var rep statsflow.Repaired
		if err := run(ctx, statsflow.ActivityCourseRepair, statsflow.RepairInput{
			CourseID: c.CourseID, AnalyticsStatus: c.Status, After: after, Rows: rows.Rows, Last: rows.Next == nil,
		}, &rep); err != nil {
			return err
		}
		if len(rep.Missing) > 0 {
			if err := run(ctx, statsflow.ActivityAnalyticsDelete, statsflow.DeleteInput{CourseID: c.CourseID, IDs: rep.Missing}, nil); err != nil {
				return err
			}
		}
		if rows.Next == nil {
			return nil
		}
		after = rows.Next
	}
}

// usersDiffer2 compares the user copies with identity: analytics by role and
// status, course's user_directory and notification's recipients by total.
func usersDiffer2(ctx workflow.Context) (bool, error) {
	var theirs, dir, rcpt statsflow.UserCounts
	var dirTotal, rcptTotal statsflow.Total
	if err := run(ctx, statsflow.ActivityAnalyticsUsers, nil, &theirs); err != nil {
		return false, err
	}
	if err := run(ctx, statsflow.ActivityCourseDirectory, nil, &dirTotal); err != nil {
		return false, err
	}
	if err := run(ctx, statsflow.ActivityRecipients, nil, &rcptTotal); err != nil {
		return false, err
	}
	_, _ = dir, rcpt
	var mine statsflow.UserCounts
	if err := run(ctx, statsflow.ActivityIdentityUsers, nil, &mine); err != nil {
		return false, err
	}
	if dirTotal.Total != mine.Total || rcptTotal.Total != mine.Total || theirs.Total != mine.Total {
		return true, nil
	}
	for k, n := range mine.Counts {
		if theirs.Counts[k] != n {
			return true, nil
		}
	}
	return false, nil
}

// resendUsers re-sends every user, a page at a time.
func resendUsers(ctx workflow.Context) error {
	var after *uuid.UUID
	for {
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

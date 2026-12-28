package main

import (
	"testing"

	enumspb "go.temporal.io/api/enums/v1"
	temporalclient "go.temporal.io/sdk/client"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
)

// The schedule runs the check on the course queue at 07:00 and 19:00 Karachi
// time, skips while a run is going, and bounds each run so a stuck one cannot
// make every later run skip.
func TestScheduleOptions(t *testing.T) {
	o := scheduleOptions("course-q")
	a, ok := o.Action.(*temporalclient.ScheduleWorkflowAction)
	if !ok || a.TaskQueue != "course-q" || a.Workflow != statsflow.WorkflowName || a.WorkflowRunTimeout != StatsRunTimeout || StatsRunTimeout <= 0 {
		t.Fatalf("action = %+v", o.Action)
	}
	if o.ID != statsflow.ScheduleID || o.Spec.TimeZoneName != "Asia/Karachi" || len(o.Spec.CronExpressions) != 1 || o.Spec.CronExpressions[0] != "0 7,19 * * *" {
		t.Fatalf("spec = %+v", o.Spec)
	}
	if o.Overlap != enumspb.SCHEDULE_OVERLAP_POLICY_SKIP {
		t.Fatalf("overlap = %v", o.Overlap)
	}
}

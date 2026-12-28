package identity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

// The course side parks itself when a course stays held for its whole retry
// budget (holdAttempts tries, one a minute: about an hour). Rather than fail,
// or retry without end, it writes a failed_events record ("workflow:" +
// CourseStepsWorkflowName, its input as the payload) and an audit_log entry,
// then ends. An admin finds both (GET /api/v1/admin/failed-events,
// GET /api/v1/admin/audit-log) and replays the record
// (POST /api/v1/admin/failed-events/{event_id}/replay), which starts the
// course side again with the same input. A replay of an older change stops at
// its first step (the course side keeps the newest seq), so it never undoes a
// newer one.

// ActivityParkCourseSteps is the activity that parks the course side.
const ActivityParkCourseSteps = "ParkCourseSteps"

// ActionCourseStepsParked is the audit_log action of a parked course side.
const ActionCourseStepsParked = "course_steps_parked"

// holdAttempts bounds the tries of a step that waits for held courses (one a
// minute): the claims of an archive and the unarchive of a promotion.
const holdAttempts = 60

// ParkCourseStepsInput is what the park activity records: the course side's
// input as it stands (the change, its kind and the pass it was on), the task
// queue it runs on, the tries made, how many courses were still held and why
// it stopped.
type ParkCourseStepsInput struct {
	Steps     CourseStepsInput
	TaskQueue string
	Attempts  int
	Held      int
	Reason    string
}

// ParkStore is the part of *mongostore.Store the park activity uses.
type ParkStore interface {
	ParkFailedEvent(ctx context.Context, in mongostore.ParkInput) (*mongostore.FailedEvent, error)
	AppendAuditOnce(ctx context.Context, a mongostore.AuditEntry) (bool, error)
}

// Parker runs the park activity. A nil Store (MONGO_URI unset) refuses the
// activity without retry, so the run fails visibly (CourseStepsIncomplete)
// instead of parking nowhere.
type Parker struct {
	Store ParkStore
}

// errParked ends a pass that parked the course side.
var errParked = errors.New("the course side was parked")

// ParkKey names the parked work: the user's course side and the role change
// it was working for. A replay that parks again updates the same record.
func ParkKey(in CourseStepsInput) string {
	return CourseStepsWorkflowID(in.UserID) + "/" + in.RoleChangeWorkflow
}

// Park writes the audit_log entry (once per run), then parks the record. An
// error (MongoDB down) is retried by Temporal like any step; the course side
// ends only once the record is parked.
func (p *Parker) Park(ctx context.Context, in ParkCourseStepsInput) error {
	if p == nil || p.Store == nil {
		return temporal.NewNonRetryableApplicationError("MONGO_URI is not set: the course side cannot be parked", "CourseStepsIncomplete", nil)
	}
	payload, err := json.Marshal(in.Steps)
	if err != nil {
		return temporal.NewNonRetryableApplicationError("encode the course side's input", "CourseStepsIncomplete", err)
	}
	key := ParkKey(in.Steps)
	rec := mongostore.WorkflowParkInput(CourseStepsWorkflowName, key, in.TaskQueue, "user", in.Steps.UserID.String(),
		payload, in.Steps.Seq, in.Attempts, in.Reason)
	rec.OccurredAt = time.Now().UTC()
	info := activity.GetInfo(ctx)
	// One parking per run and change, as the audit entry: a retry of this
	// activity whose first try parked counts nothing twice.
	parkID := info.WorkflowExecution.ID + "/" + info.WorkflowExecution.RunID + "/" + key
	rec.ParkID = parkID
	after := map[string]any{
		"failed_event_id":      rec.EventID,
		"consumer":             rec.Consumer,
		"kind":                 in.Steps.Kind,
		"role_change_workflow": in.Steps.RoleChangeWorkflow,
		"seq":                  in.Steps.Seq,
		"courses_held":         in.Held,
		"attempts":             in.Attempts,
		"reason":               in.Reason,
	}
	if _, err := p.Store.AppendAuditOnce(ctx, mongostore.AuditEntry{
		// One entry per park, whatever the activity's retries: a run that
		// parks one change, then a newer signalled change, writes two.
		EventID:      ActionCourseStepsParked + "/" + parkID,
		ActorID:      "system",
		ActorRole:    "system",
		Action:       ActionCourseStepsParked,
		ResourceType: "user",
		ResourceID:   in.Steps.UserID.String(),
		After:        after,
		At:           rec.OccurredAt,
	}); err != nil {
		return fmt.Errorf("park course side: audit entry: %w", err)
	}
	if _, err := p.Store.ParkFailedEvent(ctx, rec); err != nil {
		return fmt.Errorf("park course side: failed event: %w", err)
	}
	return nil
}

// parkReason says, for the record and the audit entry, what is left undone.
func parkReason(in *CourseStepsInput, held int) string {
	if in.Kind == kindPromoted {
		return fmt.Sprintf("%d course(s) archived by the demotion are still archived: another run held them for every try of an hour (replay to unarchive them)", held)
	}
	who := in.Kind // demoted
	if in.Kind == kindSuspended {
		who = in.Status // suspended or deleted
	}
	return fmt.Sprintf("%d live course(s) of the %s user are still live: another run held them for every try of an hour (replay to archive them)", held, who)
}

// park runs the park activity for the course side's current change, then
// returns errParked.
func park(ctx, actx workflow.Context, st *courseSteps, held int) error {
	in := ParkCourseStepsInput{
		Steps: *st.in, TaskQueue: workflow.GetInfo(ctx).TaskQueueName,
		Attempts: holdAttempts, Held: held, Reason: parkReason(st.in, held),
	}
	if err := parkSteps(ctx, actx, in); err != nil {
		return err
	}
	return errParked
}

// parkSteps runs the park activity for in: the course side's run when its
// courses stay held, or a role change that could not start its course side.
func parkSteps(ctx, actx workflow.Context, in ParkCourseStepsInput) error {
	workflow.GetLogger(ctx).Error("course side parked", "alert", true, "user_id", in.Steps.UserID.String(), "kind", in.Steps.Kind, "held", in.Held, "reason", in.Reason)
	return workflow.ExecuteActivity(actx, ActivityParkCourseSteps, in).Get(ctx, nil)
}

package identity

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"

	"go.temporal.io/sdk/workflow"

	courseflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	identityflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Registry is the part of a Temporal worker Register needs.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers every workflow of this package under its contract name.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(ActivateUserWorkflow, workflow.RegisterOptions{Name: identityflow.ActivateWorkflowName})
	r.RegisterWorkflowWithOptions(ChangeRoleWorkflow, workflow.RegisterOptions{Name: identityflow.RoleChangeWorkflowName})
	r.RegisterWorkflowWithOptions(BootstrapAdminWorkflow, workflow.RegisterOptions{Name: identityflow.BootstrapAdminWorkflowName})
	r.RegisterWorkflowWithOptions(CourseStepsWorkflow, workflow.RegisterOptions{Name: CourseStepsWorkflowName})
}

// ActivateUserWorkflow completes a registration: when the emailed link is
// clicked, the API saves the password hash and name on the pending user in its
// own transaction and starts this workflow with the user id alone (the password
// never passes through Temporal). ActivateUser moves the user to active and
// returns identity.user_activated, which is handed to a detached publish. If
// the start fails, the pending-user sweeper starts it again.
func ActivateUserWorkflow(ctx workflow.Context, in identityflow.ActivateInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, identityflow.ActivityActivateUser, in)
}

// ChangeRoleWorkflow runs the ChangeRole step, the deciding step: identity
// re-reads the acting admin's authorization entry (in.ActorID), then locks the
// admins and the user, deletes the user's authorization entry (confirmed by
// the standby), commits the new role and status and describes
// identity.user_role_changed. No entry is written: the next request rebuilds it
// under the lock (sequence doc, flow 3). The course side then runs in the
// detached CourseStepsWorkflow (courseSide says when): a suspension or
// deletion withdraws the user's enrollments and archives their live courses;
// a demotion (an active instructor whose role changes to another) archives
// their live courses, marked archived by the demotion; becoming an active
// instructor again unarchives those (DR-036).
func ChangeRoleWorkflow(ctx workflow.Context, in identityflow.RoleChangeInput) (json.RawMessage, error) {
	// eventflow.Change, kept open to read the event's seq (same commands).
	out, err := eventflow.RunStep(ctx, identityflow.ActivityChangeRole, in)
	if err != nil {
		return nil, err
	}
	// The role is committed. What follows runs on a context a cancellation
	// does not stop, and never fails the workflow: a retry of the request finds
	// the same state and would do nothing, so a failure here is either logged
	// (the event's handoff) or parked for an admin's replay (the course side).
	ctx, _ = workflow.NewDisconnectedContext(ctx)
	for attempt := 1; ; attempt++ {
		err := eventflow.HandOffOutcomes(ctx, out)
		if err == nil {
			break
		}
		if attempt == courseStepsStartAttempts {
			// The course side still runs; the event has no replay (DR-040).
			workflow.GetLogger(ctx).Error("user_role_changed not handed off after the role committed", "alert", true, "error", err)
			break
		}
		if err := workflow.Sleep(ctx, time.Duration(attempt)*courseStepsStartBackoff); err != nil {
			return nil, err
		}
	}
	raw := out.Result
	var res identityflow.RoleChanged
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, err
	}
	if !res.Changed {
		return raw, nil
	}
	kind := courseSide(res)
	if kind == kindNone {
		return raw, nil
	}
	stepsID := CourseStepsWorkflowID(in.TargetUserID)
	change := CourseStepsChange{Kind: kind, Status: res.Status, Role: res.Role, RoleChangeWorkflow: workflow.GetInfo(ctx).WorkflowExecution.ID}
	if out.Event != nil {
		change.Seq = out.Event.Seq
	}
	// The course side runs in a detached child (one per user), so the admin's
	// request is answered once the role is committed, not after every batch.
	// When one is already running (an earlier suspension, perhaps told to stop
	// by a reactivation since), this change is signalled to it and it starts
	// its passes again for the newest change; when it closed between the start
	// and the signal, the start is tried again. Either way the latest change
	// gets a course-side run, whose first step records its seq on the course
	// side: a role change that starts its child late (its workflow stalled)
	// finds a newer change recorded and stops instead of undoing it.
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        stepsID,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
	})
	steps := CourseStepsInput{UserID: in.TargetUserID, Kind: kind, Status: res.Status, Role: res.Role, RoleChangeWorkflow: change.RoleChangeWorkflow, Seq: change.Seq}
	var last error
	for attempt := 1; attempt <= courseStepsStartAttempts; attempt++ {
		err := workflow.ExecuteChildWorkflow(cctx, CourseStepsWorkflowName, steps).GetChildWorkflowExecution().Get(ctx, nil)
		if err == nil {
			return raw, nil
		}
		if alreadyStarted(err) {
			if last = signalCourseSteps(ctx, stepsID, change); last == nil {
				return raw, nil
			}
			// The run closed between the start and the signal: start again now.
			workflow.GetLogger(ctx).Info("course steps closed before the signal; starting them again", "error", last)
			continue
		}
		last = err
		workflow.GetLogger(ctx).Error("course steps not started; trying again", "attempt", attempt, "error", err)
		if err := workflow.Sleep(ctx, time.Duration(attempt)*courseStepsStartBackoff); err != nil {
			return nil, err
		}
	}
	// Every round failed: park the course side (failed_events and audit_log)
	// for an admin's replay, which starts it with this input.
	pin := ParkCourseStepsInput{
		Steps: steps, TaskQueue: workflow.GetInfo(ctx).TaskQueueName, Attempts: courseStepsStartAttempts,
		Reason: "the course side of the role change could not be started or told of it: " + last.Error() + " (replay to run it)",
	}
	if err := parkSteps(ctx, workflow.WithActivityOptions(ctx, courseStepsActivityOptions()), pin); err != nil {
		return nil, err
	}
	return raw, nil
}

// courseStepsStartBackoff is the wait before another start of the course
// side, times the attempt.
const courseStepsStartBackoff = 5 * time.Second

// The kinds of course-side work a role change asks for (CourseStepsInput.Kind),
// decided once from the committed change by courseSide.
const (
	kindNone        = ""            // nothing (a change between active non-instructor roles)
	kindSuspended   = "suspended"   // suspended or deleted: withdraw, archive the live courses
	kindDemoted     = "demoted"     // an instructor made another role while active: archive, marked demoted
	kindPromoted    = "promoted"    // an active instructor again: unarchive what a demotion archived
	kindReactivated = "reactivated" // reactivated as a non-instructor: record the change, stop older work
)

// courseSide decides what a committed role change asks of the course side:
//   - suspended or deleted: kindSuspended;
//   - active instructor, unless they already were one (a promotion back, or a
//     reactivation): kindPromoted;
//   - active, not an instructor, and an instructor before: kindDemoted;
//   - any other reactivation: kindReactivated (a running course side stops;
//     the change is recorded so a late older one stops too);
//   - anything else: nothing.
func courseSide(res identityflow.RoleChanged) string {
	switch {
	case res.Status == "suspended" || res.Status == "deleted":
		return kindSuspended
	case res.Status != "active":
		return kindNone
	case res.Role == "instructor" && (res.PreviousRole != "instructor" || res.PreviousStatus != "active"):
		return kindPromoted
	case res.Role != "instructor" && res.PreviousRole == "instructor":
		return kindDemoted
	case res.PreviousStatus != "" && res.PreviousStatus != "active":
		return kindReactivated
	}
	return kindNone
}

// alreadyStarted reports a child start refused because a run with its id is
// open: the server's error, or the one Temporal's test environment returns.
func alreadyStarted(err error) bool {
	var child *temporal.ChildWorkflowExecutionAlreadyStartedError
	var svc *serviceerror.WorkflowExecutionAlreadyStarted
	return errors.As(err, &child) || errors.As(err, &svc)
}

// courseStepsStartAttempts bounds the start-or-signal rounds of a role
// change: a failed signal means a course-side run closed in between, which a
// new start then finds closed; a failed start is tried again after a wait.
// After the last round the course side is parked.
const courseStepsStartAttempts = 5

// signalCourseSteps sends change to the user's running course-side run (a
// variable so a test can make it fail as a run that closed first does).
var signalCourseSteps = func(ctx workflow.Context, stepsID string, change CourseStepsChange) error {
	return workflow.SignalExternalWorkflow(ctx, stepsID, "", CourseStepsSignal, change).Get(ctx, nil)
}

// CourseStepsSignal tells a running course side of a newer role change of its
// user (CourseStepsChange).
const CourseStepsSignal = "role-changed"

// CourseStepsChange is a role change told to a running course side: its kind
// of course work, the new status and role, the user's event seq of the change
// (identity's event_seq, which orders the changes whatever order their signals
// arrive in) and the role change's workflow id (which names the system
// archives it starts and the course_unarchived events).
type CourseStepsChange struct {
	Kind               string
	Status             string
	Role               string
	Seq                int64
	RoleChangeWorkflow string
}

// CourseStepsWorkflowID names the course side of a user's role changes: one
// per user, so a later change reaches the running one.
func CourseStepsWorkflowID(userID uuid.UUID) string {
	return identityflow.CourseStepsWorkflowID(userID)
}

// CourseStepsWorkflowName is the course side of a role change that suspends,
// deletes, demotes or (re)promotes a user.
const CourseStepsWorkflowName = identityflow.CourseStepsWorkflowName

// CourseTaskQueue is the queue the system archives start on (the course
// workers'); the worker sets it at start-up from its configuration.
var CourseTaskQueue = "course-flows"

// CourseStepsInput is the course side's input. Kind is the course work of the
// change (courseSide); Seq is the user's event seq of the change Status and
// Role come from; Pass counts the passes done (a second pass catches an enroll
// or a first publish that raced the first).
type CourseStepsInput struct {
	UserID             uuid.UUID
	Kind               string
	Status             string
	Role               string
	RoleChangeWorkflow string
	Seq                int64
	Pass               int
}

// secondPassAfter is the wait before the second pass: longer than any step
// that read the user's entry before the suspension could still be running.
const secondPassAfter = 2 * time.Minute

// CourseStepsWorkflow brings the user's courses and enrollments in line with
// their newest role change (its Kind):
//   - suspended or deleted: withdraws the user's active enrollments in batches
//     (freeing their seats; events published here, in order), then claims
//     their live courses and starts a system archive of each (the role change
//     was the deciding step, so the archive skips the instructor check); two
//     passes;
//   - demoted (an active instructor made another role): claims their live
//     courses and starts a system archive of each that marks it archived by
//     the demotion; two passes, enrollments untouched;
//   - promoted (an active instructor again): unarchives the courses a demotion
//     archived, once (a course the demotion's archive still holds after
//     archiving it is tried again every minute, up to an hour);
//   - reactivated (as a non-instructor): one step that records the change.
//
// Every course step first records the change's seq as the user's newest on
// the course side and stops when a newer one is recorded, so a course side
// started late for an older change does nothing.
//
// Every step is retried without limit. A course another run holds is tried
// again every minute for an hour (holdAttempts); after that the course side
// parks itself (park.go: a failed_events record and an audit_log entry for an
// admin to replay) and ends without failing. Before every step, and before it ends,
// it reads the role changes signalled to it (CourseStepsSignal) and keeps the
// newest by seq; a newer change starts the passes again for it (reason and
// archive names from it). So suspend, reactivate, suspend never leaves the
// last suspension without a course side, a deletion after a suspension
// withdraws what is left as user_deleted, and demote, promote, demote ends with
// the courses archived again.
func CourseStepsWorkflow(ctx workflow.Context, in CourseStepsInput) error {
	actx := workflow.WithActivityOptions(ctx, courseStepsActivityOptions())
	st := &courseSteps{in: &in, signals: workflow.GetSignalChannel(ctx, CourseStepsSignal)}
	for {
		err := st.passes(ctx, actx)
		switch {
		case errors.Is(err, errNewerChange):
			continue
		case err == nil, errors.Is(err, errParked), errors.Is(err, errStopped):
			// Done, parked for an admin's replay, or stopped by a step (the
			// user's state or a newer change recorded on the course side): a
			// change signalled meanwhile still runs.
			if st.newer() {
				continue
			}
			return nil
		case temporal.IsCanceledError(err):
			return err
		default:
			// A failed step (or a continue-as-new) still leaves a change
			// signalled meanwhile its run.
			if st.newer() {
				continue
			}
			return err
		}
	}
}

// courseStepsActivityOptions are the course steps' and the park's: retried
// without limit, a rejection not at all.
func courseStepsActivityOptions() workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute,
			NonRetryableErrorTypes: []string{eventflow.AppErrorType},
		},
	}
}

// errNewerChange stops a pass when a newer role change was signalled.
var errNewerChange = errors.New("a newer role change was signalled")

// errStopped ends the passes when a step reports Stopped: the user is no
// longer in the state the change asks for, or a newer change is recorded on
// the course side. A second pass would stop the same way, two minutes later.
var errStopped = errors.New("a course step stopped the passes")

// courseSteps is the course side's state: its input, updated by signals.
type courseSteps struct {
	in      *CourseStepsInput
	signals workflow.ReceiveChannel
}

// newer reads every pending signal and keeps the newest change by seq; when
// it is newer than the current one, it becomes the input, the passes start
// again from the first, and newer reports true.
func (st *courseSteps) newer() bool {
	changed := false
	var c CourseStepsChange
	for st.signals.ReceiveAsync(&c) {
		if c.Seq <= st.in.Seq {
			continue
		}
		st.in.Kind, st.in.Status, st.in.Role, st.in.Seq, st.in.RoleChangeWorkflow, st.in.Pass = c.Kind, c.Status, c.Role, c.Seq, c.RoleChangeWorkflow, 0
		changed = true
	}
	return changed
}

// check is newer as an error, for a pass to stop on.
func (st *courseSteps) check() error {
	if st.newer() {
		return errNewerChange
	}
	return nil
}

// passes runs the passes from in.Pass on: two for an archive (suspension or
// demotion), one for an unarchive or a reactivation.
func (st *courseSteps) passes(ctx, actx workflow.Context) error {
	for ; st.in.Pass < 2; st.in.Pass++ {
		if st.in.Pass == 1 {
			if st.in.Kind == kindPromoted || st.in.Kind == kindReactivated {
				return nil
			}
			if err := workflow.Sleep(ctx, secondPassAfter); err != nil {
				return err
			}
		}
		if err := st.check(); err != nil {
			return err
		}
		var err error
		switch st.in.Kind {
		case kindSuspended:
			err = coursePass(ctx, actx, st)
		case kindDemoted:
			err = claimArchives(ctx, actx, st)
		case kindPromoted:
			err = unarchivePass(ctx, actx, st)
		default:
			err = recordChange(ctx, actx, st)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// coursePass withdraws the user's enrollments, then claims and archives any
// live course they own (whatever their role). A step that finds the user
// active again ends the passes (errStopped); a newer change signalled between
// steps stops it with errNewerChange.
func coursePass(ctx, actx workflow.Context, st *courseSteps) error {
	if err := withdrawAll(ctx, actx, st); err != nil {
		return err
	}
	return claimArchives(ctx, actx, st)
}

// withdrawAll withdraws the user's enrollments in batches, each batch's
// events handed to one detached publish, in order.
func withdrawAll(ctx, actx workflow.Context, st *courseSteps) error {
	in := st.in
	for {
		reason := courseflow.ReasonSuspended
		if in.Status == "deleted" {
			reason = courseflow.ReasonUserDeleted
		}
		var out eventflow.Outcome
		if err := workflow.ExecuteActivity(actx, courseflow.ActivityWithdrawStudent, courseflow.StudentBatchInput{StudentID: in.UserID, Reason: reason, Seq: in.Seq}).Get(ctx, &out); err != nil {
			return err
		}
		// The batch's events go, in order, to one detached publish.
		if err := eventflow.HandOffAll(ctx, out.All()); err != nil {
			return err
		}
		var b courseflow.Batch
		if len(out.Result) > 0 {
			if err := json.Unmarshal(out.Result, &b); err != nil {
				return err
			}
		}
		if b.Stopped {
			return errStopped
		}
		if err := st.check(); err != nil {
			return err
		}
		if !b.More {
			return nil
		}
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, CourseStepsWorkflow, *in)
		}
	}
}

// claimArchives claims the user's live courses and starts their system
// archives (marked archived by the demotion when the change is one); a course
// another run holds (the instructor's own archive or delete, which may yet be
// refused) is claimed again a minute later, up to an hour; a course still
// held then parks the course side for an admin's replay (park), so no live
// course of a suspended or demoted instructor stays unnoticed.
func claimArchives(ctx, actx workflow.Context, st *courseSteps) error {
	in := st.in
	demoted := in.Kind == kindDemoted
	held := 0
	for attempt := 0; attempt < holdAttempts; attempt++ {
		if err := st.check(); err != nil {
			return err
		}
		var out eventflow.Outcome
		if err := workflow.ExecuteActivity(actx, courseflow.ActivityClaimInstructorArchives,
			courseflow.ClaimArchivesInput{InstructorID: in.UserID, RoleChangeWorkflow: in.RoleChangeWorkflow, Demoted: demoted, Seq: in.Seq}).Get(ctx, &out); err != nil {
			return err
		}
		var claimed courseflow.ClaimedArchives
		if len(out.Result) > 0 {
			if err := json.Unmarshal(out.Result, &claimed); err != nil {
				return err
			}
		}
		if claimed.Stopped {
			return errStopped
		}
		startArchives(ctx, claimed.Courses)
		if claimed.Waiting == 0 {
			return nil
		}
		held = claimed.Waiting
		if err := workflow.Sleep(ctx, time.Minute); err != nil {
			return err
		}
	}
	if in.Kind == kindSuspended && in.Pass == 0 {
		// The hour of claims outlasted the wait for the second pass: withdraw
		// once more (an enroll that raced the first withdrawals) before
		// parking, since no second pass runs after a park.
		if err := withdrawAll(ctx, actx, st); err != nil {
			return err
		}
	}
	return park(ctx, actx, st, held)
}

// unarchivePass unarchives the courses a demotion archived (their
// course_unarchived events published here, in order). A course the
// demotion's archive (after archiving it) or a delete still holds is tried
// again a minute later, up to an hour; a course still held then parks the
// course side for an admin's replay (park). A step that finds the user not an
// active instructor, or a newer change recorded, stops the pass; a newer
// change signalled in between stops it with errNewerChange.
func unarchivePass(ctx, actx workflow.Context, st *courseSteps) error {
	held := 0
	for attempt := 0; attempt < holdAttempts; attempt++ {
		if attempt > 0 {
			if err := workflow.Sleep(ctx, time.Minute); err != nil {
				return err
			}
			if err := st.check(); err != nil {
				return err
			}
		}
		var out eventflow.Outcome
		if err := workflow.ExecuteActivity(actx, courseflow.ActivityUnarchiveDemoted,
			courseflow.UnarchiveDemotedInput{InstructorID: st.in.UserID, RoleChangeWorkflow: st.in.RoleChangeWorkflow, Seq: st.in.Seq}).Get(ctx, &out); err != nil {
			return err
		}
		if err := eventflow.HandOffAll(ctx, out.All()); err != nil {
			return err
		}
		var res courseflow.UnarchivedDemoted
		if len(out.Result) > 0 {
			if err := json.Unmarshal(out.Result, &res); err != nil {
				return err
			}
		}
		if res.Stopped {
			return errStopped
		}
		if res.Waiting == 0 {
			return nil
		}
		held = res.Waiting
	}
	return park(ctx, actx, st, held)
}

// recordChange records a reactivation (as a non-instructor) as the user's
// newest role change on the course side: a course side of an older change
// that starts late then stops at its first step.
func recordChange(ctx, actx workflow.Context, st *courseSteps) error {
	return workflow.ExecuteActivity(actx, courseflow.ActivityRecordRoleChange,
		courseflow.RoleChangeSeqInput{UserID: st.in.UserID, Seq: st.in.Seq}).Get(ctx, nil)
}

// startArchives starts a system archive of each claimed course on the course
// queue, detached. The input is read from the run's id (a demotion's archive
// marks the course archived by the demotion), as the restart job reads it.
func startArchives(ctx workflow.Context, courses []courseflow.ClaimedArchive) {
	for _, c := range courses {
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: c.WorkflowID, TaskQueue: CourseTaskQueue, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
		})
		_, in, ok := courseflow.InputFromWorkflowID(c.CourseID, c.WorkflowID)
		if !ok {
			in = courseflow.LifecycleInput{CourseID: c.CourseID, BySystem: true}
		}
		f := workflow.ExecuteChildWorkflow(cctx, courseflow.ArchiveWorkflowName, in)
		if err := f.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
			// The claim stays; course-worker's restart job starts the archive.
			workflow.GetLogger(ctx).Error("system archive not started", "course_id", c.CourseID.String(), "error", err)
		}
	}
}

// BootstrapAdminWorkflow activates the first admin (identity.user_activated) and
// makes them an admin with the usual role-change step
// (identity.user_role_changed). The identity-admin CLI saved the user, pending
// and with the password it was given. Both events go to one detached publish,
// in that order: a consumer never sees the role change of a user it has not
// yet seen activated. If the promotion fails after the activation committed,
// user_activated is still handed off before the workflow returns the error.
func BootstrapAdminWorkflow(ctx workflow.Context, in identityflow.BootstrapInput) (json.RawMessage, error) {
	// Both inputs are the user id alone, so the bootstrap input converts directly.
	activated, err := eventflow.RunStep(ctx, identityflow.ActivityActivateUser, identityflow.ActivateInput(in))
	if err != nil {
		return nil, err
	}
	promoted, err := eventflow.RunStep(ctx, identityflow.ActivityChangeRole, identityflow.RoleChangeInput{TargetUserID: in.UserID, Role: "admin", Status: "active"})
	if err != nil {
		// The activation is committed even though the promotion was refused
		// (an active admin already exists) or the workflow was cancelled: its
		// event still goes out, on a context a cancellation does not stop.
		dctx, _ := workflow.NewDisconnectedContext(ctx)
		if hErr := eventflow.HandOffOutcomes(dctx, activated); hErr != nil {
			workflow.GetLogger(ctx).Error("hand off user_activated after the promotion failed", "error", hErr)
		}
		return nil, err
	}
	if err := eventflow.HandOffOutcomes(ctx, activated, promoted); err != nil {
		return nil, err
	}
	return promoted.Result, nil
}

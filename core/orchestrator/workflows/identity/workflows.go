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
	if err := eventflow.HandOffOutcomes(ctx, out); err != nil {
		return nil, err
	}
	raw := out.Result
	var res identityflow.RoleChanged
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, err
	}
	if !res.Changed {
		return raw, nil
	}
	stepsID := CourseStepsWorkflowID(in.TargetUserID)
	change := CourseStepsChange{Status: res.Status, Role: res.Role, RoleChangeWorkflow: workflow.GetInfo(ctx).WorkflowExecution.ID}
	if out.Event != nil {
		change.Seq = out.Event.Seq
	}
	switch courseSide(res) {
	case courseSideNone:
		return raw, nil
	case courseSideSignal:
		// Reactivated, and neither an instructor nor demoted from one: tell
		// the course side of an earlier suspension, so it stops withdrawing
		// and archiving for an active user. Nothing running is nothing to
		// stop.
		if err := signalCourseSteps(ctx, stepsID, change); err != nil {
			workflow.GetLogger(ctx).Debug("no course steps to stop", "error", err)
		}
		return raw, nil
	}
	// The course side runs in a detached child (one per user), so the admin's
	// request is answered once the role is committed, not after every batch.
	// When one is already running (an earlier suspension, perhaps told to stop
	// by a reactivation since), this change is signalled to it and it starts
	// its passes again for the newest change; when it closed between the start
	// and the signal, the start is tried again. Either way the latest change
	// gets a course-side run.
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        stepsID,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
	})
	steps := CourseStepsInput{UserID: in.TargetUserID, Status: res.Status, Role: res.Role, RoleChangeWorkflow: change.RoleChangeWorkflow, Seq: change.Seq}
	for attempt := 1; ; attempt++ {
		err := workflow.ExecuteChildWorkflow(cctx, CourseStepsWorkflowName, steps).GetChildWorkflowExecution().Get(ctx, nil)
		if err == nil {
			return raw, nil
		}
		if !alreadyStarted(err) {
			return nil, err
		}
		serr := signalCourseSteps(ctx, stepsID, change)
		if serr == nil {
			return raw, nil
		}
		if attempt == courseStepsStartAttempts {
			return nil, serr
		}
		workflow.GetLogger(ctx).Info("course steps closed before the signal; starting them again", "error", serr)
	}
}

// What a role change asks of the course side.
const (
	courseSideNone   = iota // nothing (a change between active non-instructor roles)
	courseSideSignal        // tell a running course side (a reactivation); start none
	courseSideStart         // start one, or tell the running one
)

// courseSide decides what a committed role change asks of the course side:
//   - suspended or deleted: start (withdraw, archive the live courses);
//   - active instructor, unless they already were one (a promotion back, or a
//     reactivation): start (unarchive what a demotion archived);
//   - active, not an instructor, and an instructor before: start (a demotion:
//     archive the live courses);
//   - any other reactivation: signal a running one (it then stops);
//   - anything else: nothing.
func courseSide(res identityflow.RoleChanged) int {
	switch {
	case res.Status == "suspended" || res.Status == "deleted":
		return courseSideStart
	case res.Status != "active":
		return courseSideNone
	case res.Role == "instructor" && (res.PreviousRole != "instructor" || res.PreviousStatus != "active"):
		return courseSideStart
	case res.Role != "instructor" && res.PreviousRole == "instructor":
		return courseSideStart
	case res.PreviousStatus != "" && res.PreviousStatus != "active":
		return courseSideSignal
	}
	return courseSideNone
}

// alreadyStarted reports a child start refused because a run with its id is
// open: the server's error, or the one Temporal's test environment returns.
func alreadyStarted(err error) bool {
	var child *temporal.ChildWorkflowExecutionAlreadyStartedError
	var svc *serviceerror.WorkflowExecutionAlreadyStarted
	return errors.As(err, &child) || errors.As(err, &svc)
}

// courseStepsStartAttempts bounds the start-or-signal round of a role change:
// each failed round means a course-side run closed in between, which a new
// start then finds closed.
const courseStepsStartAttempts = 5

// signalCourseSteps sends change to the user's running course-side run.
func signalCourseSteps(ctx workflow.Context, stepsID string, change CourseStepsChange) error {
	return workflow.SignalExternalWorkflow(ctx, stepsID, "", CourseStepsSignal, change).Get(ctx, nil)
}

// CourseStepsSignal tells a running course side of a newer role change of its
// user (CourseStepsChange).
const CourseStepsSignal = "role-changed"

// CourseStepsChange is a role change told to a running course side: the new
// status and role, the user's event seq of the change (identity's event_seq,
// which orders the changes whatever order their signals arrive in) and the
// role change's workflow id (which names the system archives it starts).
type CourseStepsChange struct {
	Status             string
	Role               string
	Seq                int64
	RoleChangeWorkflow string
}

// CourseStepsWorkflowID names the course side of a user's role changes: one
// per user, so a later change reaches the running one.
func CourseStepsWorkflowID(userID uuid.UUID) string { return "role-change-courses-" + userID.String() }

// CourseStepsWorkflowName is the course side of a role change that suspends,
// deletes, demotes or (re)promotes a user.
const CourseStepsWorkflowName = "RoleChangeCourseStepsWorkflow"

// CourseTaskQueue is the queue the system archives start on (the course
// workers'); the worker sets it at start-up from its configuration.
var CourseTaskQueue = "course-flows"

// CourseStepsInput is the course side's input. Seq is the user's event seq of
// the change Status and Role come from; Pass counts the passes done (a second
// pass catches an enroll or a first publish that raced the first).
type CourseStepsInput struct {
	UserID             uuid.UUID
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
// their newest role change (kind):
//   - suspended or deleted: withdraws the user's active enrollments in batches
//     (freeing their seats; events published here, in order), then claims
//     their live courses and starts a system archive of each (the role change
//     was the deciding step, so the archive skips the instructor check); two
//     passes;
//   - active, not an instructor (a demotion): claims their live courses and
//     starts a system archive of each that marks it archived by the demotion;
//     two passes, enrollments untouched;
//   - active instructor: unarchives the courses a demotion archived, once (a
//     course the demotion's archive still holds is tried again every minute).
//
// Every step is retried without limit. Before every step, and before it ends,
// it reads the role changes signalled to it (CourseStepsSignal) and keeps the
// newest by seq; a newer change starts the passes again for it (reason and
// archive names from it). So suspend, reactivate, suspend never leaves the
// last suspension without a course side, a deletion after a suspension
// withdraws what is left as user_deleted, and demote, promote, demote ends with
// the courses archived again.
func CourseStepsWorkflow(ctx workflow.Context, in CourseStepsInput) error {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute,
			NonRetryableErrorTypes: []string{eventflow.AppErrorType},
		},
	})
	st := &courseSteps{in: &in, signals: workflow.GetSignalChannel(ctx, CourseStepsSignal)}
	for {
		err := st.passes(ctx, actx)
		if errors.Is(err, errNewerChange) {
			continue
		}
		if err != nil {
			return err
		}
		// A change signalled during the last step is read before the run closes.
		if !st.newer() {
			return nil
		}
	}
}

// The kinds of course-side work (kind).
const (
	kindSuspended = iota // suspended or deleted
	kindDemoted          // active, not an instructor
	kindPromoted         // active instructor
)

// kind is the course-side work of a change's status and role.
func kind(status, role string) int {
	switch {
	case status != "active":
		return kindSuspended
	case role == "instructor":
		return kindPromoted
	}
	return kindDemoted
}

// errNewerChange stops a pass when a newer role change was signalled.
var errNewerChange = errors.New("a newer role change was signalled")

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
		st.in.Status, st.in.Role, st.in.Seq, st.in.RoleChangeWorkflow, st.in.Pass = c.Status, c.Role, c.Seq, c.RoleChangeWorkflow, 0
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
// demotion), one for an unarchive.
func (st *courseSteps) passes(ctx, actx workflow.Context) error {
	for ; st.in.Pass < 2; st.in.Pass++ {
		if st.in.Pass == 1 {
			if kind(st.in.Status, st.in.Role) == kindPromoted {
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
		switch kind(st.in.Status, st.in.Role) {
		case kindSuspended:
			err = coursePass(ctx, actx, st)
		case kindDemoted:
			err = claimArchives(ctx, actx, st)
		default:
			err = unarchivePass(ctx, actx, st)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// coursePass withdraws the user's enrollments, then claims and archives any
// live course they own (whatever their role). A step that finds the user
// active again stops the pass; a newer change signalled between steps stops it
// with errNewerChange.
func coursePass(ctx, actx workflow.Context, st *courseSteps) error {
	in := st.in
	for {
		reason := courseflow.ReasonSuspended
		if in.Status == "deleted" {
			reason = courseflow.ReasonUserDeleted
		}
		var out eventflow.Outcome
		if err := workflow.ExecuteActivity(actx, courseflow.ActivityWithdrawStudent, courseflow.StudentBatchInput{StudentID: in.UserID, Reason: reason}).Get(ctx, &out); err != nil {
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
			return nil
		}
		if err := st.check(); err != nil {
			return err
		}
		if !b.More {
			break
		}
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, CourseStepsWorkflow, *in)
		}
	}
	return claimArchives(ctx, actx, st)
}

// claimArchives claims the user's live courses and starts their system
// archives (marked archived by the demotion when the change is one); a course
// another run holds (the instructor's own archive or delete, which may yet be
// refused) is claimed again a minute later, up to an hour, so no live course
// of a suspended or demoted instructor stays.
func claimArchives(ctx, actx workflow.Context, st *courseSteps) error {
	in := st.in
	demoted := kind(in.Status, in.Role) == kindDemoted
	for attempt := 0; attempt < claimAttempts; attempt++ {
		if err := st.check(); err != nil {
			return err
		}
		var out eventflow.Outcome
		if err := workflow.ExecuteActivity(actx, courseflow.ActivityClaimInstructorArchives,
			courseflow.ClaimArchivesInput{InstructorID: in.UserID, RoleChangeWorkflow: in.RoleChangeWorkflow, Demoted: demoted}).Get(ctx, &out); err != nil {
			return err
		}
		var claimed courseflow.ClaimedArchives
		if len(out.Result) > 0 {
			if err := json.Unmarshal(out.Result, &claimed); err != nil {
				return err
			}
		}
		if claimed.Stopped {
			return nil
		}
		startArchives(ctx, claimed.Courses)
		if claimed.Waiting == 0 {
			return nil
		}
		if err := workflow.Sleep(ctx, time.Minute); err != nil {
			return err
		}
	}
	return temporal.NewApplicationError("live courses of a suspended, deleted or demoted user are still held by another run after an hour", "CourseStepsIncomplete")
}

// unarchivePass unarchives the courses a demotion archived (their
// course_unarchived events published here, in order). A course the
// demotion's archive (or a delete) still holds is tried again a minute later,
// up to an hour. A step that finds the user not an active instructor stops the
// pass; a newer change signalled in between stops it with errNewerChange.
func unarchivePass(ctx, actx workflow.Context, st *courseSteps) error {
	for attempt := 0; attempt < claimAttempts; attempt++ {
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
			courseflow.UnarchiveDemotedInput{InstructorID: st.in.UserID}).Get(ctx, &out); err != nil {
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
		if res.Stopped || res.Waiting == 0 {
			return nil
		}
	}
	return temporal.NewApplicationError("courses a demotion archived are still held by another run after an hour", "CourseStepsIncomplete")
}

// claimAttempts bounds the re-claims of held courses (one a minute).
const claimAttempts = 60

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

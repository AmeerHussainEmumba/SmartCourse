package identity_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// recPub is a eventing.Publisher that records what the publish step sends.
type recPub struct {
	mu   sync.Mutex
	evts []eventing.DecodedEvent
}

func (p *recPub) Publish(_ context.Context, e eventing.DecodedEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.evts = append(p.evts, e)
	return nil
}

func (p *recPub) types() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, e := range p.evts {
		out = append(out, e.EventType)
	}
	return out
}

// stubs is a Temporal test environment with the identity workflows, the publish
// workflow and activity, and stub identity activities registered BY NAME, as
// identity-worker registers the real ones: this package has no access to them.
type stubs struct {
	env *testsuite.TestWorkflowEnvironment
	pub *recPub
	mu  sync.Mutex
	log []string // activity names, in the order they ran
	// children counts the publish workflows started.
	children int
	// started is the test clock when the environment was made.
	started time.Time
}

func (s *stubs) ran(name string) { s.mu.Lock(); s.log = append(s.log, name); s.mu.Unlock() }

func newStubs(t *testing.T) *stubs {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	s := &stubs{env: suite.NewTestWorkflowEnvironment(), pub: &recPub{}}
	identity.Register(s.env)
	ev := &eventflow.Activities{Pub: s.pub}
	s.env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflow.RegisterOptions{Name: eventflow.PublishEventWorkflowName})
	s.env.RegisterActivityWithOptions(ev.PublishEvent, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	s.env.SetOnChildWorkflowStartedListener(func(*workflow.Info, workflow.Context, converter.EncodedValues) { s.children++ })
	s.started = s.env.Now()
	return s
}

func (s *stubs) activity(name string, fn any) {
	s.env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
}

func event(typ string, id uuid.UUID) *eventflow.EventInput {
	return &eventflow.EventInput{
		EventID: uuid.New(), EventType: typ, AggregateType: "user", AggregateID: id, SchemaVersion: 1,
		Payload: []byte(`{}`), OccurredAt: time.Now().UTC(), Seq: 1,
	}
}

func activateIn() identityflow.ActivateInput { return identityflow.ActivateInput{UserID: uuid.New()} }

// Activation publishes the event the step described, through a detached publish.
// The workflow input is the user id alone.
func TestActivateUser_PublishesTheEvent(t *testing.T) {
	s := newStubs(t)
	in := activateIn()
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, got identityflow.ActivateInput) (eventflow.Outcome, error) {
		require.Equal(t, in.UserID, got.UserID)
		return eventflow.NewOutcome(map[string]string{"user_id": got.UserID.String()}, event("identity.user_activated", got.UserID))
	})
	s.env.ExecuteWorkflow(identity.ActivateUserWorkflow, in)
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{"identity.user_activated"}, s.pub.types())
}

// Starting the activation again for a user that is already active (the sweeper
// starting a finished flow) describes no event, so nothing is published twice.
func TestActivateUser_AnAlreadyActiveUserPublishesNothing(t *testing.T) {
	s := newStubs(t)
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, got identityflow.ActivateInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(map[string]string{"user_id": got.UserID.String()}, nil)
	})
	s.env.ExecuteWorkflow(identity.ActivateUserWorkflow, activateIn())
	require.NoError(t, s.env.GetWorkflowError())
	require.Empty(t, s.pub.types())
}

// An unknown user is a rejection: no retry, no event, the caller decodes a 404.
func TestActivateUser_AnUnknownUserIsNotRetriedAndPublishesNothing(t *testing.T) {
	s := newStubs(t)
	calls := 0
	s.activity(identityflow.ActivityActivateUser, func(context.Context, identityflow.ActivateInput) (eventflow.Outcome, error) {
		calls++
		return eventflow.Outcome{}, eventflow.Fail(apperrors.ErrNotFound)
	})
	s.env.ExecuteWorkflow(identity.ActivateUserWorkflow, activateIn())
	err := s.env.GetWorkflowError()
	require.Error(t, err)
	require.Equal(t, 1, calls)
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(err), &ae)
	require.Equal(t, http.StatusNotFound, ae.HTTPStatus)
	require.Empty(t, s.pub.types())
}

// A database error is retried until the activity succeeds; the change is safe to
// repeat because the real activity returns its committed result on a retry.
func TestActivateUser_AnInfrastructureErrorIsRetried(t *testing.T) {
	s := newStubs(t)
	calls := 0
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, in identityflow.ActivateInput) (eventflow.Outcome, error) {
		calls++
		if calls < 3 {
			return eventflow.Outcome{}, eventflow.Fail(apperrors.ErrInternal.Wrap(errors.New("connection reset")))
		}
		return eventflow.NewOutcome(map[string]string{"user_id": in.UserID.String()}, event("identity.user_activated", in.UserID))
	})
	s.env.ExecuteWorkflow(identity.ActivateUserWorkflow, activateIn())
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, 3, calls)
	require.Len(t, s.pub.types(), 1)
}

// Nothing personal travels through Temporal: the inputs of both registration
// workflows serialise to the user id and nothing else (ADR-0038).
func TestRegistrationInputs_CarryOnlyTheUserID(t *testing.T) {
	id := uuid.New()
	for name, in := range map[string]any{"activate": identityflow.ActivateInput{UserID: id}, "bootstrap": identityflow.BootstrapInput{UserID: id}} {
		raw, err := json.Marshal(in)
		require.NoError(t, err, name)
		var fields map[string]any
		require.NoError(t, json.Unmarshal(raw, &fields))
		require.Len(t, fields, 1, "%s input has fields besides the user id: %s", name, raw)
		require.Contains(t, fields, "UserID")
	}
}

var roleChanged = identityflow.RoleChanged{Changed: true, PreviousRole: "student", Role: "instructor", Status: "active"}

// A role change is its one deciding step; the request waits for it and its event
// is handed off. No Redis write follows: the step deleted the entry itself.
func TestChangeRole_RunsTheStepAndHandsOffTheEvent(t *testing.T) {
	s := newStubs(t)
	target := uuid.New()
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		s.ran(identityflow.ActivityChangeRole)
		return eventflow.NewOutcome(roleChanged, event("identity.user_role_changed", in.TargetUserID))
	})
	s.env.ExecuteWorkflow(identity.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: target, Role: "instructor", Status: "active"})
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{identityflow.ActivityChangeRole}, s.log)
	var got identityflow.RoleChanged
	require.NoError(t, s.env.GetWorkflowResult(&got))
	require.Equal(t, roleChanged, got)
	require.Equal(t, []string{"identity.user_role_changed"}, s.pub.types())
}

// An unconfirmed Redis delete (the step answers 5xx) is retried until the
// standby confirms; the workflow then completes.
func TestChangeRole_AFailedStepIsRetriedUntilItSucceeds(t *testing.T) {
	s := newStubs(t)
	calls := 0
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		calls++
		if calls < 4 {
			return eventflow.Outcome{}, errors.New("auth: the standby did not confirm the delete")
		}
		return eventflow.NewOutcome(roleChanged, event("identity.user_role_changed", in.TargetUserID))
	})
	s.env.ExecuteWorkflow(identity.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "student", Status: "active"})
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, 4, calls)
}

// The last-admin guard ends the workflow with its code and no event.
func TestChangeRole_ARejectionPublishesNothing(t *testing.T) {
	s := newStubs(t)
	s.activity(identityflow.ActivityChangeRole, func(context.Context, identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, eventflow.Fail(apperrors.New(http.StatusConflict, "last_admin", "This change would leave the platform without an active admin."))
	})
	s.env.ExecuteWorkflow(identity.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "student", Status: "active"})
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(s.env.GetWorkflowError()), &ae)
	require.Equal(t, "last_admin", ae.Code)
	require.Empty(t, s.pub.types())
}

// The first-admin bootstrap activates, then promotes, one event each.
func TestBootstrapAdmin_ActivatesThenPromotes(t *testing.T) {
	s := newStubs(t)
	in := identityflow.BootstrapInput{UserID: uuid.New()}
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, a identityflow.ActivateInput) (eventflow.Outcome, error) {
		s.ran(identityflow.ActivityActivateUser)
		require.Equal(t, in.UserID, a.UserID)
		return eventflow.NewOutcome(map[string]any{"ID": a.UserID}, event("identity.user_activated", a.UserID))
	})
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, c identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		s.ran(identityflow.ActivityChangeRole)
		require.Equal(t, identityflow.RoleChangeInput{TargetUserID: in.UserID, Role: "admin", Status: "active"}, c)
		return eventflow.NewOutcome(roleChanged, event("identity.user_role_changed", c.TargetUserID))
	})
	s.env.ExecuteWorkflow(identity.BootstrapAdminWorkflow, in)
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{identityflow.ActivityActivateUser, identityflow.ActivityChangeRole}, s.log)
	// Both events go out through ONE detached publish, in step order.
	require.Equal(t, []string{"identity.user_activated", "identity.user_role_changed"}, s.pub.types())
	require.Equal(t, 1, s.children)
}

// A refused promotion (an active admin already exists) leaves the activation
// committed: user_activated is still published, and the workflow ends with the
// refusal.
func TestBootstrapAdmin_ARefusedPromotionStillPublishesTheActivation(t *testing.T) {
	s := newStubs(t)
	in := identityflow.BootstrapInput{UserID: uuid.New()}
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, a identityflow.ActivateInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(map[string]any{"ID": a.UserID}, event("identity.user_activated", a.UserID))
	})
	s.activity(identityflow.ActivityChangeRole, func(context.Context, identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, eventflow.Fail(apperrors.New(http.StatusConflict, "not_authorized", "not authorized"))
	})
	s.env.ExecuteWorkflow(identity.BootstrapAdminWorkflow, in)
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(s.env.GetWorkflowError()), &ae)
	require.Equal(t, "not_authorized", ae.Code)
	require.Equal(t, []string{"identity.user_activated"}, s.pub.types())
	require.Equal(t, 1, s.children)
}

func TestWorkflowIDs_NameTheRequestOrTheUserToActivate(t *testing.T) {
	u := uuid.New()
	require.Equal(t, "role-change-a", identityflow.RoleChangeWorkflowID("a"))
	require.NotEqual(t, identityflow.RoleChangeWorkflowID("a"), identityflow.RoleChangeWorkflowID("b"))
	require.Equal(t, "activate-"+u.String(), identityflow.ActivateWorkflowID(u))
	require.Equal(t, "bootstrap-admin-"+u.String(), identityflow.BootstrapWorkflowID(u))
}

// Reactivating a suspended user (not as an instructor) starts the course side,
// or tells the running one, with an explicit reactivated kind and the change's
// seq: its one step records the change, so a late course side of the older
// suspension stops; no withdrawal or claim runs.
func TestChangeRole_ReactivationRecordsTheChange(t *testing.T) {
	s := newStubs(t)
	calls := &courseCalls{}
	calls.register(s.env)
	target := uuid.New()
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		ev := event("identity.user_role_changed", in.TargetUserID)
		ev.Seq = 9
		return eventflow.NewOutcome(identityflow.RoleChanged{Changed: true, PreviousRole: "student", PreviousStatus: "suspended", Role: "student", Status: "active"}, ev)
	})
	var steps []identity.CourseStepsInput
	s.env.SetOnChildWorkflowStartedListener(func(wi *workflow.Info, _ workflow.Context, args converter.EncodedValues) {
		if wi.WorkflowType.Name == identity.CourseStepsWorkflowName {
			var in identity.CourseStepsInput
			require.NoError(t, args.Get(&in))
			steps = append(steps, in)
		}
	})
	scenario := func(ctx workflow.Context) error {
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: "role-change-1"})
		if err := workflow.ExecuteChildWorkflow(cctx, identity.ChangeRoleWorkflow,
			identityflow.RoleChangeInput{TargetUserID: target, Role: "student", Status: "active"}).Get(ctx, nil); err != nil {
			return err
		}
		return workflow.Sleep(ctx, time.Hour)
	}
	s.env.RegisterWorkflowWithOptions(scenario, workflow.RegisterOptions{Name: "scenario"})
	s.env.ExecuteWorkflow("scenario")
	require.NoError(t, s.env.GetWorkflowError())
	require.Len(t, steps, 1)
	require.Equal(t, "reactivated", steps[0].Kind)
	require.Equal(t, int64(9), steps[0].Seq)
	require.Equal(t, []string{"record"}, calls.ops)
	require.Equal(t, []int64{9}, calls.seqs)
}

// courseCalls records the course steps' calls.
type courseCalls struct {
	mu       sync.Mutex
	reasons  []string // withdraw steps, by reason
	claimsBy []string // claim steps, by role change workflow
	ops      []string // every step: "withdraw", "claim" (a suspension's), "claim-demoted", "unarchive", "record"
	seqs     []int64  // every step's Seq
	unarchBy []string // unarchive steps, by role change workflow
	// waiting is what the unarchive steps report as held, one per call
	// (0 once used up).
	waiting []int
	// claimWaiting is what the claim steps report as held, one per call.
	claimWaiting []int
	// parked records the park activity's inputs; parkFails fails its first
	// calls (MongoDB down).
	parked    []identity.ParkCourseStepsInput
	parkFails int
	// withdrawStopped and claimStopped make those steps report Stopped;
	// withdrawErr, when set, answers each withdraw call (1-based) of a seq.
	withdrawStopped, claimStopped bool
	withdrawErr                   func(seq int64, call int) error
	withdrawCalls                 map[int64]int
}

func (c *courseCalls) register(env *testsuite.TestWorkflowEnvironment) {
	env.RegisterActivityWithOptions(func(_ context.Context, in courseflow.StudentBatchInput) (eventflow.Outcome, error) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.withdrawErr != nil {
			if c.withdrawCalls == nil {
				c.withdrawCalls = map[int64]int{}
			}
			c.withdrawCalls[in.Seq]++
			if err := c.withdrawErr(in.Seq, c.withdrawCalls[in.Seq]); err != nil {
				return eventflow.Outcome{}, err
			}
		}
		c.reasons = append(c.reasons, in.Reason)
		c.ops = append(c.ops, "withdraw")
		c.seqs = append(c.seqs, in.Seq)
		return eventflow.NewOutcome(courseflow.Batch{Stopped: c.withdrawStopped}, nil)
	}, activity.RegisterOptions{Name: courseflow.ActivityWithdrawStudent})
	env.RegisterActivityWithOptions(func(_ context.Context, in courseflow.ClaimArchivesInput) (eventflow.Outcome, error) {
		c.mu.Lock()
		c.claimsBy = append(c.claimsBy, in.RoleChangeWorkflow)
		op := "claim"
		if in.Demoted {
			op = "claim-demoted"
		}
		c.ops = append(c.ops, op)
		c.seqs = append(c.seqs, in.Seq)
		res := courseflow.ClaimedArchives{Stopped: c.claimStopped}
		if len(c.claimWaiting) > 0 {
			res.Waiting, c.claimWaiting = c.claimWaiting[0], c.claimWaiting[1:]
		}
		c.mu.Unlock()
		return eventflow.NewOutcome(res, nil)
	}, activity.RegisterOptions{Name: courseflow.ActivityClaimInstructorArchives})
	env.RegisterActivityWithOptions(func(_ context.Context, in identity.ParkCourseStepsInput) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.parkFails > 0 {
			c.parkFails--
			return errors.New("mongodb is not connected")
		}
		c.ops = append(c.ops, "park")
		c.parked = append(c.parked, in)
		return nil
	}, activity.RegisterOptions{Name: identity.ActivityParkCourseSteps})
	env.RegisterActivityWithOptions(func(_ context.Context, in courseflow.UnarchiveDemotedInput) (eventflow.Outcome, error) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.ops = append(c.ops, "unarchive")
		c.seqs = append(c.seqs, in.Seq)
		c.unarchBy = append(c.unarchBy, in.RoleChangeWorkflow)
		res := courseflow.UnarchivedDemoted{Done: 1}
		if len(c.waiting) > 0 {
			res.Waiting, c.waiting = c.waiting[0], c.waiting[1:]
		}
		ev := event("course.course_unarchived", in.InstructorID)
		ev.EventID = uuid.New() // the step names each try's events apart
		return eventflow.NewOutcome(res, ev)
	}, activity.RegisterOptions{Name: courseflow.ActivityUnarchiveDemoted})
	env.RegisterActivityWithOptions(func(_ context.Context, in courseflow.RoleChangeSeqInput) (eventflow.Outcome, error) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.ops = append(c.ops, "record")
		c.seqs = append(c.seqs, in.Seq)
		return eventflow.NewOutcome(courseflow.RoleChangeRecorded{}, nil)
	}, activity.RegisterOptions{Name: courseflow.ActivityRecordRoleChange})
}

// runCourseSteps runs the course side of a suspension (seq 5, rc-5), with
// signals delivered while it waits for its second pass.
func runCourseSteps(t *testing.T, signals ...identity.CourseStepsChange) *courseCalls {
	t.Helper()
	s := newStubs(t)
	calls := &courseCalls{}
	calls.register(s.env)
	s.env.RegisterDelayedCallback(func() {
		for _, c := range signals {
			s.env.SignalWorkflow(identity.CourseStepsSignal, c)
		}
	}, time.Minute)
	s.env.ExecuteWorkflow(identity.CourseStepsWorkflow, identity.CourseStepsInput{UserID: uuid.New(), Kind: "suspended", Status: "suspended", RoleChangeWorkflow: "rc-5", Seq: 5})
	require.NoError(t, s.env.GetWorkflowError())
	return calls
}

func TestCourseSteps_TwoPassesWithoutSignals(t *testing.T) {
	c := runCourseSteps(t)
	require.Equal(t, []string{courseflow.ReasonSuspended, courseflow.ReasonSuspended}, c.reasons)
	require.Equal(t, []string{"rc-5", "rc-5"}, c.claimsBy)
}

// A newer reactivation stops the withdrawals before the next step. A user
// reactivated as a student only has the change recorded: no demotion's claims
// (the kind is explicit, not read from the status and role).
func TestCourseSteps_ANewerReactivationStopsThem(t *testing.T) {
	c := runCourseSteps(t, identity.CourseStepsChange{Kind: "reactivated", Status: "active", Role: "student", Seq: 6, RoleChangeWorkflow: "rc-6"})
	require.Equal(t, []string{courseflow.ReasonSuspended}, c.reasons, "no second pass")
	require.Equal(t, []string{"withdraw", "claim", "record"}, c.ops)
	require.Equal(t, []int64{5, 5, 6}, c.seqs, "every step carries its change's seq")
}

// Reactivated as an instructor: the withdrawals stop and what a demotion
// archived before is unarchived; nothing a suspension archived is.
func TestCourseSteps_AReactivatedInstructorStopsAndUnarchives(t *testing.T) {
	c := runCourseSteps(t, identity.CourseStepsChange{Kind: "promoted", Status: "active", Role: "instructor", Seq: 6, RoleChangeWorkflow: "rc-6"})
	require.Equal(t, []string{"withdraw", "claim", "unarchive"}, c.ops)
}

// Suspend, reactivate, suspend: the run of the first suspension serves the
// last one, two full passes named after it, whichever order the signals came.
func TestCourseSteps_SuspendReactivateSuspendRunsForTheLastChange(t *testing.T) {
	for name, order := range map[string][]identity.CourseStepsChange{
		"in order": {{Kind: "reactivated", Status: "active", Seq: 6, RoleChangeWorkflow: "rc-6"}, {Kind: "suspended", Status: "suspended", Seq: 7, RoleChangeWorkflow: "rc-7"}},
		"reversed": {{Kind: "suspended", Status: "suspended", Seq: 7, RoleChangeWorkflow: "rc-7"}, {Kind: "reactivated", Status: "active", Seq: 6, RoleChangeWorkflow: "rc-6"}},
	} {
		t.Run(name, func(t *testing.T) {
			c := runCourseSteps(t, order...)
			require.Equal(t, []string{"rc-5", "rc-7", "rc-7"}, c.claimsBy)
			require.Len(t, c.reasons, 3)
		})
	}
}

// An older change (a signal that lost the race to a newer one) changes nothing.
func TestCourseSteps_AnOlderChangeIsIgnored(t *testing.T) {
	c := runCourseSteps(t, identity.CourseStepsChange{Kind: "reactivated", Status: "active", Seq: 4, RoleChangeWorkflow: "rc-4"})
	require.Equal(t, []string{"rc-5", "rc-5"}, c.claimsBy)
}

// Suspend, then delete: what is left is withdrawn as user_deleted.
func TestCourseSteps_ADeletionAfterASuspensionWithdrawsAsUserDeleted(t *testing.T) {
	c := runCourseSteps(t, identity.CourseStepsChange{Kind: "suspended", Status: "deleted", Seq: 6, RoleChangeWorkflow: "rc-6"})
	require.Equal(t, []string{courseflow.ReasonSuspended, courseflow.ReasonUserDeleted, courseflow.ReasonUserDeleted}, c.reasons)
	require.Equal(t, []string{"rc-5", "rc-6", "rc-6"}, c.claimsBy)
}

// The whole sequence through ChangeRoleWorkflow: suspend, reactivate and
// suspend again while the first suspension's course side still waits for its
// second pass. The last suspension finds that run (already started), signals
// it, and the run's last passes are the last suspension's.
func TestChangeRole_SuspendReactivateSuspendLeavesACourseSideForTheLast(t *testing.T) {
	s := newStubs(t)
	calls := &courseCalls{}
	calls.register(s.env)
	target := uuid.New()
	var seq int64
	statuses := map[string]string{"suspended": "active", "active": "suspended"} // previous status
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		seq++
		ev := event("identity.user_role_changed", in.TargetUserID)
		ev.EventID = uuid.New()
		ev.Seq = seq
		return eventflow.NewOutcome(identityflow.RoleChanged{Changed: true, PreviousRole: "student", PreviousStatus: statuses[in.Status], Role: "student", Status: in.Status}, ev)
	})
	var started []string
	s.env.SetOnChildWorkflowStartedListener(func(wi *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
		started = append(started, wi.WorkflowType.Name)
	})
	scenario := func(ctx workflow.Context) error {
		for i, status := range []string{"suspended", "active", "suspended"} {
			cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: fmt.Sprintf("role-change-%d", i)})
			if err := workflow.ExecuteChildWorkflow(cctx, identity.ChangeRoleWorkflow,
				identityflow.RoleChangeInput{TargetUserID: target, Role: "student", Status: status}).Get(ctx, nil); err != nil {
				return err
			}
		}
		// Let the detached course side finish.
		return workflow.Sleep(ctx, time.Hour)
	}
	s.env.RegisterWorkflowWithOptions(scenario, workflow.RegisterOptions{Name: "scenario"})
	s.env.ExecuteWorkflow("scenario")
	require.NoError(t, s.env.GetWorkflowError())
	steps := 0
	for _, n := range started {
		if n == identity.CourseStepsWorkflowName {
			steps++
		}
	}
	require.Equal(t, 1, steps, "the second suspension joins the running course side")
	require.Equal(t, []string{"role-change-0", "role-change-2", "role-change-2"}, calls.claimsBy,
		"the last suspension gets two full passes")
}

// runCourseStepsFor runs a course side that starts with in, with signals
// delivered a minute in (while it waits for a second pass or a retry).
func runCourseStepsFor(t *testing.T, in identity.CourseStepsInput, calls *courseCalls, signals ...identity.CourseStepsChange) *stubs {
	t.Helper()
	s := newStubs(t)
	calls.register(s.env)
	s.env.RegisterDelayedCallback(func() {
		for _, c := range signals {
			s.env.SignalWorkflow(identity.CourseStepsSignal, c)
		}
	}, time.Minute)
	s.env.ExecuteWorkflow(identity.CourseStepsWorkflow, in)
	require.NoError(t, s.env.GetWorkflowError())
	return s
}

// DR-036: a demotion claims the live courses for archives marked by the
// demotion, in two passes, and withdraws none of the user's enrollments.
func TestCourseSteps_ADemotionArchivesTheLiveCoursesOnly(t *testing.T) {
	calls := &courseCalls{}
	runCourseStepsFor(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc-5", Seq: 5}, calls)
	require.Equal(t, []string{"claim-demoted", "claim-demoted"}, calls.ops)
	require.Equal(t, []string{"rc-5", "rc-5"}, calls.claimsBy)
}

// DR-036: becoming an instructor again unarchives what a demotion archived,
// once, and publishes the course_unarchived events.
func TestCourseSteps_APromotionUnarchivesOnce(t *testing.T) {
	calls := &courseCalls{}
	s := runCourseStepsFor(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: "promoted", Status: "active", Role: "instructor", RoleChangeWorkflow: "rc-5", Seq: 5}, calls)
	require.Equal(t, []string{"unarchive"}, calls.ops)
	require.Equal(t, []string{"course.course_unarchived"}, s.pub.types())
}

// A course the demotion's archive still holds is unarchived on a later try;
// every try names the promotion and its seq.
func TestCourseSteps_APromotionWaitsForTheDemotionsArchive(t *testing.T) {
	calls := &courseCalls{waiting: []int{1, 1}}
	runCourseStepsFor(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: "promoted", Status: "active", Role: "instructor", RoleChangeWorkflow: "rc-5", Seq: 5}, calls)
	require.Equal(t, []string{"unarchive", "unarchive", "unarchive"}, calls.ops)
	require.Equal(t, []string{"rc-5", "rc-5", "rc-5"}, calls.unarchBy)
	require.Equal(t, []int64{5, 5, 5}, calls.seqs)
}

// The unarchive tries a held course for an hour (60 tries, one a minute),
// then parks the course side for an admin's replay and ends without failing.
func TestCourseSteps_APromotionParksAfterAnHour(t *testing.T) {
	calls := &courseCalls{waiting: repeat(1, 90), parkFails: 2}
	user := uuid.New()
	in := identity.CourseStepsInput{UserID: user, Kind: "promoted", Status: "active", Role: "instructor", RoleChangeWorkflow: "rc-5", Seq: 5}
	runCourseStepsFor(t, in, calls)
	require.Len(t, calls.ops, 61, "60 held tries, then the park")
	require.Equal(t, "park", calls.ops[60])
	require.Len(t, calls.parked, 1, "a failed park (MongoDB down) is retried; one park counts")
	p := calls.parked[0]
	require.Equal(t, in, p.Steps)
	require.Equal(t, 60, p.Attempts)
	require.Equal(t, 1, p.Held)
	require.Contains(t, p.Reason, "still archived")
}

// A course still held after an hour of claims parks the course side; the
// second pass does not run, and the stored input replays both passes.
func TestCourseSteps_ADemotionParksAfterAnHourOfClaims(t *testing.T) {
	calls := &courseCalls{claimWaiting: repeat(2, 60)}
	in := identity.CourseStepsInput{UserID: uuid.New(), Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc-5", Seq: 5}
	runCourseStepsFor(t, in, calls)
	require.Len(t, calls.ops, 61)
	require.Equal(t, "park", calls.ops[60])
	require.Len(t, calls.parked, 1)
	require.Equal(t, 0, calls.parked[0].Steps.Pass)
	require.Equal(t, 2, calls.parked[0].Held)
	require.Contains(t, calls.parked[0].Reason, "demoted user are still live")
}

// A suspension's claims park the same way, after its withdrawals.
func TestCourseSteps_ASuspensionParksAfterAnHourOfClaims(t *testing.T) {
	calls := &courseCalls{claimWaiting: repeat(1, 60)}
	in := identity.CourseStepsInput{UserID: uuid.New(), Kind: "suspended", Status: "deleted", RoleChangeWorkflow: "rc-5", Seq: 5}
	runCourseStepsFor(t, in, calls)
	require.Equal(t, "withdraw", calls.ops[0])
	require.Equal(t, "park", calls.ops[len(calls.ops)-1])
	require.Equal(t, "withdraw", calls.ops[len(calls.ops)-2],
		"no second pass runs after a park: the withdrawals run once more first")
	require.Contains(t, calls.parked[0].Reason, "deleted user are still live")
}

// A step that reports Stopped (the user active again, or a newer change
// recorded) ends the passes: no second pass two minutes later.
func TestCourseSteps_AStoppedStepEndsThePasses(t *testing.T) {
	for name, tc := range map[string]struct {
		calls *courseCalls
		kind  string
		ops   []string
	}{
		"withdraw":         {&courseCalls{withdrawStopped: true}, "suspended", []string{"withdraw"}},
		"suspension claim": {&courseCalls{claimStopped: true}, "suspended", []string{"withdraw", "claim"}},
		"demotion claim":   {&courseCalls{claimStopped: true}, "demoted", []string{"claim-demoted"}},
	} {
		t.Run(name, func(t *testing.T) {
			s := runCourseStepsFor(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: tc.kind, Status: "suspended", Role: "student", RoleChangeWorkflow: "rc-5", Seq: 5}, tc.calls)
			require.Equal(t, tc.ops, tc.calls.ops)
			require.Less(t, s.env.Now().Sub(start(s)), 2*time.Minute, "the run ended without waiting for a second pass")
		})
	}
}

// start is the test clock's start (the env starts at a fixed time).
func start(s *stubs) time.Time { return s.started }

// A step that fails without retry still leaves a change signalled during it
// its run: the newer suspension's passes run instead of the run failing.
func TestCourseSteps_AFailedStepStillRunsANewerChange(t *testing.T) {
	s := newStubs(t)
	calls := &courseCalls{withdrawErr: func(seq int64, call int) error {
		switch {
		case seq != 5:
			return nil
		case call < 4:
			return errors.New("connection reset") // retried: 1s, 2s, 4s
		default:
			return eventflow.Fail(apperrors.New(http.StatusConflict, "not_authorized", "refused"))
		}
	}}
	calls.register(s.env)
	s.env.RegisterDelayedCallback(func() {
		s.env.SignalWorkflow(identity.CourseStepsSignal, identity.CourseStepsChange{Kind: "suspended", Status: "deleted", Seq: 6, RoleChangeWorkflow: "rc-6"})
	}, 2*time.Second)
	s.env.ExecuteWorkflow(identity.CourseStepsWorkflow, identity.CourseStepsInput{UserID: uuid.New(), Kind: "suspended", Status: "suspended", RoleChangeWorkflow: "rc-5", Seq: 5})
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{"rc-6", "rc-6"}, calls.claimsBy)
	require.Equal(t, []string{courseflow.ReasonUserDeleted, courseflow.ReasonUserDeleted}, calls.reasons)
}

// A role change whose course side can be neither started nor told (the run
// closes before every signal) parks the course side with the change's input
// for an admin's replay, and answers the committed change instead of failing.
func TestChangeRole_ACourseSideThatCannotBeToldIsParked(t *testing.T) {
	s := newStubs(t)
	calls := &courseCalls{}
	calls.register(s.env)
	t.Cleanup(identity.SetSignalCourseStepsForTest(func(workflow.Context, string, identity.CourseStepsChange) error {
		return errors.New("workflow execution already completed")
	}))
	target := uuid.New()
	var seq int64
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		seq++
		ev := event("identity.user_role_changed", in.TargetUserID)
		ev.EventID = uuid.New()
		ev.Seq = seq
		return eventflow.NewOutcome(identityflow.RoleChanged{Changed: true, PreviousRole: "student", PreviousStatus: "active", Role: "student", Status: in.Status}, ev)
	})
	var results []identityflow.RoleChanged
	scenario := func(ctx workflow.Context) error {
		for i, status := range []string{"suspended", "deleted"} {
			cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: fmt.Sprintf("role-change-%d", i)})
			var res identityflow.RoleChanged
			if err := workflow.ExecuteChildWorkflow(cctx, identity.ChangeRoleWorkflow,
				identityflow.RoleChangeInput{TargetUserID: target, Role: "student", Status: status}).Get(ctx, &res); err != nil {
				return err
			}
			results = append(results, res)
		}
		return workflow.Sleep(ctx, time.Hour)
	}
	s.env.RegisterWorkflowWithOptions(scenario, workflow.RegisterOptions{Name: "scenario"})
	s.env.ExecuteWorkflow("scenario")
	require.NoError(t, s.env.GetWorkflowError())
	require.Len(t, results, 2, "both changes are answered")
	require.Len(t, calls.parked, 1)
	p := calls.parked[0]
	require.Equal(t, identity.CourseStepsInput{UserID: target, Kind: "suspended", Status: "deleted", Role: "student", RoleChangeWorkflow: "role-change-1", Seq: 2}, p.Steps)
	require.Equal(t, 5, p.Attempts)
	require.Contains(t, p.Reason, "could not be started or told")
}

// A newer change signalled while the course side waits still runs after it
// parks the older one.
func TestCourseSteps_ANewerChangeRunsAfterAPark(t *testing.T) {
	calls := &courseCalls{claimWaiting: repeat(1, 60)}
	in := identity.CourseStepsInput{UserID: uuid.New(), Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc-5", Seq: 5}
	runCourseStepsFor(t, in, calls, identity.CourseStepsChange{Kind: "promoted", Status: "active", Role: "instructor", Seq: 6, RoleChangeWorkflow: "rc-6"})
	require.Contains(t, calls.ops, "unarchive", "the promotion runs")
	require.NotContains(t, calls.ops, "park", "the newer change stopped the claims before the hour")
}

func repeat(v, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = v
	}
	return out
}

// Demote, promote, demote in quick succession, whatever order the signals
// arrive in: the run ends with the last demotion's two claim passes, so the
// courses end archived.
func TestCourseSteps_DemotePromoteDemoteEndsArchived(t *testing.T) {
	for name, order := range map[string][]identity.CourseStepsChange{
		"in order": {{Kind: "promoted", Status: "active", Role: "instructor", Seq: 6, RoleChangeWorkflow: "rc-6"}, {Kind: "demoted", Status: "active", Role: "student", Seq: 7, RoleChangeWorkflow: "rc-7"}},
		"reversed": {{Kind: "demoted", Status: "active", Role: "student", Seq: 7, RoleChangeWorkflow: "rc-7"}, {Kind: "promoted", Status: "active", Role: "instructor", Seq: 6, RoleChangeWorkflow: "rc-6"}},
	} {
		t.Run(name, func(t *testing.T) {
			calls := &courseCalls{}
			runCourseStepsFor(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc-5", Seq: 5}, calls, order...)
			require.Equal(t, []string{"claim-demoted", "claim-demoted", "claim-demoted"}, calls.ops)
			require.Equal(t, []string{"rc-5", "rc-7", "rc-7"}, calls.claimsBy)
		})
	}
}

// Demote, then promote while the first pass's archives still hold a course:
// the promotion's unarchive waits for them, then ends.
func TestCourseSteps_DemoteThenPromoteUnarchivesAfterTheArchives(t *testing.T) {
	calls := &courseCalls{waiting: []int{1}}
	runCourseStepsFor(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc-5", Seq: 5}, calls,
		identity.CourseStepsChange{Kind: "promoted", Status: "active", Role: "instructor", Seq: 6, RoleChangeWorkflow: "rc-6"})
	require.Equal(t, []string{"claim-demoted", "unarchive", "unarchive"}, calls.ops)
}

// Promote, then demote while the unarchive waits: the demotion wins.
func TestCourseSteps_ADemotionDuringAPromotionsRetryWins(t *testing.T) {
	calls := &courseCalls{waiting: []int{1, 1, 1}}
	runCourseStepsFor(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: "promoted", Status: "active", Role: "instructor", RoleChangeWorkflow: "rc-5", Seq: 5}, calls,
		identity.CourseStepsChange{Kind: "demoted", Status: "active", Role: "admin", Seq: 6, RoleChangeWorkflow: "rc-6"})
	require.Equal(t, "unarchive", calls.ops[0])
	require.Equal(t, []string{"claim-demoted", "claim-demoted"}, calls.ops[len(calls.ops)-2:])
	require.Equal(t, []string{"rc-6", "rc-6"}, calls.claimsBy)
}

// Demoted, then suspended: the suspension's passes take over (withdraw, then
// a suspension's claim, which leaves the demotion's archives as they are).
func TestCourseSteps_ASuspensionAfterADemotionTakesOver(t *testing.T) {
	calls := &courseCalls{}
	runCourseStepsFor(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc-5", Seq: 5}, calls,
		identity.CourseStepsChange{Kind: "suspended", Status: "suspended", Role: "student", Seq: 6, RoleChangeWorkflow: "rc-6"})
	require.Equal(t, []string{"claim-demoted", "withdraw", "claim", "withdraw", "claim"}, calls.ops)
}

// Which role changes start a course side (through ChangeRoleWorkflow), and
// what its first step is (and only that kind's steps run).
func TestChangeRole_StartsTheCourseSideForADemotionOrAPromotion(t *testing.T) {
	for name, tc := range map[string]struct {
		res   identityflow.RoleChanged
		first string // "" when no course side starts
	}{
		"instructor demoted to student":               {identityflow.RoleChanged{PreviousRole: "instructor", PreviousStatus: "active", Role: "student", Status: "active"}, "claim-demoted"},
		"instructor made admin":                       {identityflow.RoleChanged{PreviousRole: "instructor", PreviousStatus: "active", Role: "admin", Status: "active"}, "claim-demoted"},
		"student promoted to instructor":              {identityflow.RoleChanged{PreviousRole: "student", PreviousStatus: "active", Role: "instructor", Status: "active"}, "unarchive"},
		"suspended instructor reactivated":            {identityflow.RoleChanged{PreviousRole: "instructor", PreviousStatus: "suspended", Role: "instructor", Status: "active"}, "unarchive"},
		"suspended instructor reactivated as student": {identityflow.RoleChanged{PreviousRole: "instructor", PreviousStatus: "suspended", Role: "student", Status: "active"}, "claim-demoted"},
		"suspended student reactivated":               {identityflow.RoleChanged{PreviousRole: "student", PreviousStatus: "suspended", Role: "student", Status: "active"}, "record"},
		"student made admin":                          {identityflow.RoleChanged{PreviousRole: "student", PreviousStatus: "active", Role: "admin", Status: "active"}, ""},
		"student promoted while suspended":            {identityflow.RoleChanged{PreviousRole: "student", PreviousStatus: "suspended", Role: "instructor", Status: "suspended"}, "withdraw"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStubs(t)
			calls := &courseCalls{}
			calls.register(s.env)
			res := tc.res
			res.Changed = true
			s.activity(identityflow.ActivityChangeRole, func(_ context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
				ev := event("identity.user_role_changed", in.TargetUserID)
				ev.Seq = 3
				return eventflow.NewOutcome(res, ev)
			})
			scenario := func(ctx workflow.Context) error {
				cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: "role-change-1"})
				if err := workflow.ExecuteChildWorkflow(cctx, identity.ChangeRoleWorkflow,
					identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: res.Role, Status: res.Status}).Get(ctx, nil); err != nil {
					return err
				}
				return workflow.Sleep(ctx, time.Hour)
			}
			s.env.RegisterWorkflowWithOptions(scenario, workflow.RegisterOptions{Name: "scenario"})
			s.env.ExecuteWorkflow("scenario")
			require.NoError(t, s.env.GetWorkflowError())
			if tc.first == "" {
				require.Empty(t, calls.ops)
				return
			}
			require.NotEmpty(t, calls.ops)
			require.Equal(t, tc.first, calls.ops[0])
		})
	}
}

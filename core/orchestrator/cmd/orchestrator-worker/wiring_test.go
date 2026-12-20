package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/activities"
	identitywf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/identity"
	statswf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// recorder is a worker that notes what is registered on it.
type recorder struct {
	workflows  []string
	activities []string
}

func (r *recorder) RegisterWorkflowWithOptions(_ any, o workflow.RegisterOptions) {
	r.workflows = append(r.workflows, o.Name)
}

func (r *recorder) RegisterActivityWithOptions(a any, o activity.RegisterOptions) {
	if reflect.TypeOf(a).Kind() != reflect.Func {
		panic("registered a non-function")
	}
	r.activities = append(r.activities, o.Name)
}

// The publish-flow worker answers to both publish workflows, the detached publish
// workflow their events go to, and every step of the contract (the graph in order,
// then the stale release): a missing registration would strand a task on the queue,
// an extra one would take tasks of a workflow this worker does not host.
func TestRegisterPublishFlow_WorkflowsAndEveryStepOnTheFlowWorker(t *testing.T) {
	rec := &recorder{}
	registerPublishFlow(rec, activities.NewPublish(nil), activities.NewCourse(nil))
	wantWorkflows := []string{publishflow.WorkflowName, publishflow.ReleaseWorkflowName, eventflow.PublishEventWorkflowName, courseflow.RecheckWorkflowName}
	if !reflect.DeepEqual(rec.workflows, wantWorkflows) {
		t.Fatalf("workflows = %v, want %v", rec.workflows, wantWorkflows)
	}
	wantActivities := append([]string{courseflow.ActivityRecheck}, publishflow.ActivityNames()...)
	if !reflect.DeepEqual(rec.activities, wantActivities) {
		t.Fatalf("activities = %v, want the contract's %v", rec.activities, wantActivities)
	}
}

// The publish worker runs the Kafka publish activity and nothing else, so its
// slots are only ever held by publish attempts.
// The course flow worker answers to every course workflow and to the activity of
// each: a queue must be served by a worker that registers all its workflow types,
// or a task stranded on it fails. The detached publish workflow is on it too, since
// a child workflow runs on its parent's queue.
func TestRegisterCourseFlows_WorkflowsAndEveryStepOnTheCourseWorker(t *testing.T) {
	rec := &recorder{}
	registerCourseFlows(rec, activities.NewCourse(nil))
	wantWorkflows := []string{
		courseflow.EnrollWorkflowName, courseflow.WithdrawWorkflowName, courseflow.CompleteCourseWorkflowName,
		courseflow.ArchiveWorkflowName, courseflow.DeleteWorkflowName, courseflow.UnarchiveWorkflowName,
		courseflow.DeleteCategoryWorkflowName, courseflow.RecheckWorkflowName, eventflow.PublishEventWorkflowName,
	}
	if !reflect.DeepEqual(rec.workflows, wantWorkflows) {
		t.Fatalf("workflows = %v, want %v", rec.workflows, wantWorkflows)
	}
	wantActivities := []string{
		courseflow.ActivityEnroll, courseflow.ActivityWithdraw, courseflow.ActivityCompleteCourse,
		courseflow.ActivityRecheck, courseflow.ActivityArchiveCourse, courseflow.ActivityWithdrawBatch,
		courseflow.ActivityDeleteEnrollments, courseflow.ActivityDeleteCourse, courseflow.ActivityDeleteFiles,
		courseflow.ActivityEndLifecycle, courseflow.ActivityUnarchiveCourse, courseflow.ActivityDeleteCategory,
	}
	if !reflect.DeepEqual(rec.activities, wantActivities) {
		t.Fatalf("activities = %v, want %v", rec.activities, wantActivities)
	}
}

// The identity flow worker answers to every identity workflow and to the activity of
// each (and to the detached publish workflow a child runs on its parent's queue): a
// queue must be served by a worker that registers all its workflow types.
func TestRegisterIdentityFlows_WorkflowsAndEveryStepOnTheIdentityWorker(t *testing.T) {
	rec := &recorder{}
	registerIdentityFlows(rec, activities.NewIdentity(nil), activities.NewCourse(nil), &identitywf.Parker{})
	wantWorkflows := []string{
		identityflow.ActivateWorkflowName, identityflow.RoleChangeWorkflowName,
		identityflow.BootstrapAdminWorkflowName, identitywf.CourseStepsWorkflowName, eventflow.PublishEventWorkflowName,
	}
	if !reflect.DeepEqual(rec.workflows, wantWorkflows) {
		t.Fatalf("workflows = %v, want %v", rec.workflows, wantWorkflows)
	}
	wantActivities := []string{
		courseflow.ActivityWithdrawStudent, courseflow.ActivityClaimInstructorArchives, courseflow.ActivityUnarchiveDemoted,
		courseflow.ActivityRecordRoleChange, identitywf.ActivityParkCourseSteps,
		identityflow.ActivityActivateUser, identityflow.ActivityChangeRole,
	}
	if !reflect.DeepEqual(rec.activities, wantActivities) {
		t.Fatalf("activities = %v, want %v", rec.activities, wantActivities)
	}
}

func TestRegisterPublisher_OnlyThePublishActivity(t *testing.T) {
	rec := &recorder{}
	registerPublisher(rec, &eventflow.Activities{})
	if !reflect.DeepEqual(rec.activities, []string{eventflow.ActivityPublishEvent}) || len(rec.workflows) != 0 {
		t.Fatalf("registered activities %v workflows %v, want only %s", rec.activities, rec.workflows, eventflow.ActivityPublishEvent)
	}
}

type fakeTemporal struct {
	temporalclient.Client
	err error
}

func (f fakeTemporal) CheckHealth(context.Context, *temporalclient.CheckHealthRequest) (*temporalclient.CheckHealthResponse, error) {
	return &temporalclient.CheckHealthResponse{}, f.err
}

func TestTemporalState_Check(t *testing.T) {
	ctx := context.Background()
	s := &temporalState{}
	if err := s.check(ctx); err == nil {
		t.Fatal("check passed before the workers started")
	}
	s.set(fakeTemporal{})
	if err := s.check(ctx); err != nil {
		t.Fatalf("healthy Temporal: %v", err)
	}
	s.set(fakeTemporal{err: errors.New("unavailable")})
	if err := s.check(ctx); err == nil {
		t.Fatal("check passed while Temporal reports unhealthy")
	}
	s.set(nil)
	if err := s.check(ctx); err == nil {
		t.Fatal("check passed after the workers stopped")
	}
}

// The readiness probe of the course internal API passes when anything answers (the
// listener answers 404 to a path it does not serve) and fails when nothing does.
func TestReachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	if err := reachable("course", srv.URL)(context.Background()); err != nil {
		t.Fatalf("a listener that answers 404 is reachable: %v", err)
	}
	url := srv.URL
	srv.Close()
	if err := reachable("course", url)(context.Background()); err == nil {
		t.Fatal("a closed listener passed the probe")
	}
}

// The stats check runs on the course-flow worker: its five workflows and every
// one of its thirteen steps must be registered there under the contract's names,
// or the schedule's run strands a task on the queue.
func TestRegisterStats_TheCheckAndEveryStepOnTheCourseWorker(t *testing.T) {
	rec := &recorder{}
	registerStats(rec, activities.NewStats(nil, nil, nil, nil))
	wantWorkflows := []string{statsflow.WorkflowName, statswf.ComparePageName, statswf.RepairCourseName, statswf.ResendUsersName, statswf.CompareUsersPageName}
	if !reflect.DeepEqual(rec.workflows, wantWorkflows) {
		t.Fatalf("workflows = %v, want %v", rec.workflows, wantWorkflows)
	}
	wantActivities := []string{
		statsflow.ActivityAnalyticsCoursePage, statsflow.ActivityAnalyticsCourseCounts, statsflow.ActivityAnalyticsRows,
		statsflow.ActivityAnalyticsDelete, statsflow.ActivityAnalyticsUsers, statsflow.ActivityCourseIDs,
		statsflow.ActivityCourseCounts, statsflow.ActivityCourseRepair, statsflow.ActivityCourseDirectory,
		statsflow.ActivityIdentityUsers, statsflow.ActivityIdentityDigests, statsflow.ActivityIdentityResend, statsflow.ActivityRecipients,
	}
	if !reflect.DeepEqual(rec.activities, wantActivities) {
		t.Fatalf("activities = %v, want %v", rec.activities, wantActivities)
	}
}

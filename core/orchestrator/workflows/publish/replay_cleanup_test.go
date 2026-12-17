// Replay tests for the failed-publish cleanup (CleanupFailedPublish), which was
// added behind workflow.GetVersion (change id cleanupVersion). A workflow that
// was already running when it shipped has a history WITHOUT the version marker and
// without the cleanup activity; it must keep replaying against today's code. These
// histories are BUILT here, event by event, the way replay_test.go builds the
// success history (the test environment exposes no history and no Temporal
// server is available to this module's tests): they are hand-built, not recorded.
// What each one proves is stated on its test.
package publish

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"

	publishflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

const changeVersionSearchAttribute = "TemporalChangeVersion"

func newBuilder(t *testing.T) *historyBuilder {
	return &historyBuilder{t: t, now: time.Date(2026, 12, 9, 9, 0, 0, 0, time.UTC), dc: converter.GetDefaultDataConverter()}
}

func (b *historyBuilder) started(workflowType string, in any) {
	b.add(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
			WorkflowType: &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: publishflow.TaskQueue},
			Input:        b.payloads(in),
			Attempt:      1,
		}}
	})
}

// failActivity records the start and the final failure of a scheduled activity,
// the way an activity that returned a PublishFailure and exhausted its attempts
// appears in history.
func (b *historyBuilder) failActivity(scheduled int64, message string) {
	started := b.add(enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: scheduled, Attempt: 1}}
	})
	b.add(enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &historypb.ActivityTaskFailedEventAttributes{
			ScheduledEventId: scheduled, StartedEventId: started, RetryState: enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
			Failure: &failurepb.Failure{
				Message: message, Source: "GoSDK",
				FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: publishflow.FailureType}},
			},
		}}
	})
}

// versionMarker records what workflow.GetVersion records the first time it runs
// live: the Version marker and the TemporalChangeVersion search-attribute upsert.
func (b *historyBuilder) versionMarker(wftCompleted int64, changeID string, version workflow.Version) {
	b.add(enumspb.EVENT_TYPE_MARKER_RECORDED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
			MarkerName: "Version",
			Details: map[string]*commonpb.Payloads{
				"change-id": b.payloads(changeID),
				"version":   b.payloads(version),
			},
			WorkflowTaskCompletedEventId: wftCompleted,
		}}
	})
	sa, err := b.dc.ToPayload([]string{changeID + "-1"})
	if err != nil {
		b.t.Fatalf("encode the change version: %v", err)
	}
	sa.Metadata["type"] = []byte("Keyword")
	b.add(enumspb.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &historypb.UpsertWorkflowSearchAttributesEventAttributes{
			WorkflowTaskCompletedEventId: wftCompleted,
			SearchAttributes:             &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{changeVersionSearchAttribute: sa}},
		}}
	})
}

func (b *historyBuilder) failWorkflow(wftCompleted int64, message string) {
	b.add(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &historypb.WorkflowExecutionFailedEventAttributes{
			WorkflowTaskCompletedEventId: wftCompleted,
			RetryState:                   enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET,
			Failure:                      &failurepb.Failure{Message: message, Source: "GoSDK", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: publishflow.FailureType}}},
		}}
	})
}

func (b *historyBuilder) completeWorkflow(wftCompleted int64, result *commonpb.Payloads) {
	b.add(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: wftCompleted, Result: result}}
	})
}

// handOff records eventflow.HandOff: a detached child workflow is initiated and
// then started.
func (b *historyBuilder) handOff(wftCompleted int64, ev eventflow.EventInput) {
	childID := "event-" + ev.EventID.String()
	initiated := b.add(enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_StartChildWorkflowExecutionInitiatedEventAttributes{StartChildWorkflowExecutionInitiatedEventAttributes: &historypb.StartChildWorkflowExecutionInitiatedEventAttributes{
			Namespace:                    "default",
			WorkflowId:                   childID,
			WorkflowType:                 &commonpb.WorkflowType{Name: eventflow.PublishEventWorkflowName},
			TaskQueue:                    &taskqueuepb.TaskQueue{Name: publishflow.TaskQueue},
			Input:                        b.payloads(ev),
			ParentClosePolicy:            enumspb.PARENT_CLOSE_POLICY_ABANDON,
			WorkflowTaskCompletedEventId: wftCompleted,
		}}
	})
	b.add(enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ChildWorkflowExecutionStartedEventAttributes{ChildWorkflowExecutionStartedEventAttributes: &historypb.ChildWorkflowExecutionStartedEventAttributes{
			Namespace: "default", InitiatedEventId: initiated,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: childID, RunId: uuid.NewString()},
			WorkflowType:      &commonpb.WorkflowType{Name: eventflow.PublishEventWorkflowName},
		}}
	})
}

const failureMessage = "validation_failed: title is required"

// failedPublishHistory is a publish whose first activity failed: ValidateMetadata
// fails, MarkPublishFailed runs, and the workflow ends with the original error.
// cleanup says whether the history is the one today's code writes (the version
// marker, then CleanupFailedPublish) or the one the code wrote before the cleanup
// existed. withMarker without withActivity is a history that cannot be produced:
// the marker says the cleanup is on, but the activity it schedules is missing.
func failedPublishHistory(t *testing.T, in publishflow.PublishWorkflowInput, withMarker, withActivity bool) *historypb.History {
	b := newBuilder(t)
	b.started(publishflow.WorkflowName, in)
	q := publishflow.TaskQueue

	w1 := b.workflowTask()
	s := b.schedule(w1, publishflow.ActivityValidateMetadata, q, in.VersionID)
	b.failActivity(s, failureMessage)

	w2 := b.workflowTask()
	m := b.schedule(w2, publishflow.ActivityMarkPublishFailed, q, in.VersionID, failureMessage, publishflow.ActivityValidateMetadata)
	b.complete(m, nil) // the version was failed by this call, but there is no event to publish in this history

	w3 := b.workflowTask()
	if withMarker {
		b.versionMarker(w3, cleanupVersion, 1)
	}
	if withActivity {
		c := b.schedule(w3, publishflow.ActivityCleanupFailedPublish, q, in.VersionID)
		b.complete(c, nil)
		w4 := b.workflowTask()
		b.failWorkflow(w4, failureMessage)
		return &historypb.History{Events: b.events}
	}
	b.failWorkflow(w3, failureMessage)
	return &historypb.History{Events: b.events}
}

func releaseEvent() eventflow.EventInput {
	id := uuid.New()
	return eventflow.EventInput{
		EventID: eventflow.EventID(id.String(), "Step", "course.publish_failed", id.String()), EventType: "course.publish_failed",
		AggregateType: "course", AggregateID: id, SchemaVersion: 1, Payload: json.RawMessage(`{}`),
		OccurredAt: time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC), Seq: 3,
	}
}

// releasedStaleHistory is a stale claim released to publish_failed: the release
// activity returns course.publish_failed, which is handed to a detached publish.
func releasedStaleHistory(t *testing.T, in publishflow.ReleaseStaleInput, withMarker, withActivity bool) *historypb.History {
	b := newBuilder(t)
	b.started(publishflow.ReleaseStaleWorkflowName, in)
	q := publishflow.TaskQueue
	ev := releaseEvent()

	w1 := b.workflowTask()
	s := b.schedule(w1, publishflow.ActivityReleaseStalePublish, q, in)
	b.complete(s, b.payloads(&ev))

	w2 := b.workflowTask()
	b.handOff(w2, ev)

	w3 := b.workflowTask()
	if withMarker {
		b.versionMarker(w3, cleanupVersion, 1)
	}
	if withActivity {
		c := b.schedule(w3, publishflow.ActivityCleanupFailedPublish, q, in.VersionID)
		b.complete(c, nil)
		w4 := b.workflowTask()
		b.completeWorkflow(w4, b.payloads(publishflow.ReleaseStaleResult{Released: true}))
		return &historypb.History{Events: b.events}
	}
	b.completeWorkflow(w3, b.payloads(publishflow.ReleaseStaleResult{Released: true}))
	return &historypb.History{Events: b.events}
}

func publishInput() publishflow.PublishWorkflowInput {
	return publishflow.PublishWorkflowInput{CourseID: uuid.New(), VersionID: uuid.New(), Title: "Intro to Go"}
}

func staleInput() publishflow.ReleaseStaleInput {
	started := time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC)
	return publishflow.ReleaseStaleInput{VersionID: uuid.New(), WorkflowID: "publish-x", StartedAt: &started, Reason: "timeout: the step took too long"}
}

// A failed publish that started before the cleanup existed has no version marker
// and no cleanup activity. It must keep replaying: workflow.GetVersion answers the
// default version for a change that is not in the history, so the cleanup step is
// skipped on replay and the commands still match.
func TestReplay_FailedPublishRecordedBeforeTheCleanup_StillReplays(t *testing.T) {
	if err := replay(t, failedPublishHistory(t, publishInput(), false, false)); err != nil {
		t.Fatalf("replay of a failed publish recorded before the cleanup existed: %v", err)
	}
}

// A failed publish recorded by today's code: the version marker, then the cleanup
// activity, then the workflow fails with the original error.
func TestReplay_FailedPublishRecordedWithTheCleanup_Replays(t *testing.T) {
	if err := replay(t, failedPublishHistory(t, publishInput(), true, true)); err != nil {
		t.Fatalf("replay of a failed publish recorded with the cleanup: %v", err)
	}
}

// The guard is real: a history that says the cleanup is on (the version marker is
// there) but has no cleanup activity is not what this code produces, and the
// replayer refuses it.
func TestReplay_MarkerWithoutTheCleanupActivity_IsRejected(t *testing.T) {
	err := replay(t, failedPublishHistory(t, publishInput(), true, false))
	requireNondeterminism(t, err, "a history with the cleanup version marker but without the cleanup activity")
}

// And the other way round: a history with the cleanup activity but no version
// marker means the workflow ran a step that the version guard would have skipped.
func TestReplay_CleanupActivityWithoutTheMarker_IsRejected(t *testing.T) {
	err := replay(t, failedPublishHistory(t, publishInput(), false, true))
	requireNondeterminism(t, err, "a history with the cleanup activity but without the version marker")
}

func TestReplay_ReleasedStaleClaimRecordedBeforeTheCleanup_StillReplays(t *testing.T) {
	if err := replay(t, releasedStaleHistory(t, staleInput(), false, false)); err != nil {
		t.Fatalf("replay of a released stale claim recorded before the cleanup existed: %v", err)
	}
}

func TestReplay_ReleasedStaleClaimRecordedWithTheCleanup_Replays(t *testing.T) {
	if err := replay(t, releasedStaleHistory(t, staleInput(), true, true)); err != nil {
		t.Fatalf("replay of a released stale claim recorded with the cleanup: %v", err)
	}
}

func TestReplay_ReleasedStaleMarkerWithoutTheCleanupActivity_IsRejected(t *testing.T) {
	err := replay(t, releasedStaleHistory(t, staleInput(), true, false))
	requireNondeterminism(t, err, "a stale-release history with the version marker but without the cleanup activity")
}

// requireNondeterminism fails unless err is the SDK's nondeterminism error,
// TMPRL1100 (an extra command, or a history event the workflow did not command),
// and not, say, a malformed history, so a rejection test cannot pass for the
// wrong reason.
func requireNondeterminism(t *testing.T, err error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("replay accepted %s", what)
	}
	if !strings.Contains(err.Error(), "TMPRL1100") {
		t.Fatalf("replay of %s failed, but not as nondeterminism: %v", what, err)
	}
}

// Replay tests for the sibling cancel in the two parallel pairs of
// PublishCourseWorkflow (VerifyAssets with ComputeMetadata, IndexSearch with
// WarmCache), added behind workflow.GetVersion (change id cancelSiblingsVersion).
// They carry two things the test-environment tests cannot:
//
//   - old workflows keep replaying: a history without the version marker, in
//     which the sibling was left running, must replay against today's code;
//   - the failure path WAITS for the cancelled sibling: the SDK does not resolve a
//     cancelled activity (WaitForCancellation) until its end is in the history, so
//     a history that schedules MarkPublishFailed while the sibling is still
//     running is not what this code produces, and the replayer refuses it.
//
// As in replay_cleanup_test.go the histories are BUILT here, event by event, not
// recorded from a server: the test environment exposes no history and no Temporal
// server is available to this module's tests.
package publish

import (
	"testing"

	publishflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
)

// startActivity records the worker picking a scheduled activity up.
func (b *historyBuilder) startActivity(scheduled int64) int64 {
	return b.add(enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: scheduled, Attempt: 1}}
	})
}

// cancelRequested records the RequestCancelActivityTask command for scheduled.
func (b *historyBuilder) cancelRequested(wftCompleted, scheduled int64) int64 {
	return b.add(enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ActivityTaskCancelRequestedEventAttributes{ActivityTaskCancelRequestedEventAttributes: &historypb.ActivityTaskCancelRequestedEventAttributes{
			ScheduledEventId: scheduled, WorkflowTaskCompletedEventId: wftCompleted,
		}}
	})
}

// canceled records the end of a cancelled activity that had started.
func (b *historyBuilder) canceled(scheduled, started, cancelRequested int64) {
	b.add(enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ActivityTaskCanceledEventAttributes{ActivityTaskCanceledEventAttributes: &historypb.ActivityTaskCanceledEventAttributes{
			ScheduledEventId: scheduled, StartedEventId: started, LatestCancelRequestedEventId: cancelRequested,
		}}
	})
}

// pairMode says which of the histories of a failed pair is built.
type pairMode int

const (
	// beforeTheCancel: recorded by the code before the cancel existed. No version
	// marker; the sibling is left running and MarkPublishFailed is scheduled at once.
	beforeTheCancel pairMode = iota
	// cancelAndWait: today's code. The marker, the cancel of the sibling, and
	// MarkPublishFailed only after the sibling has ended.
	cancelAndWait
	// cancelWithoutWaiting: the marker and the cancel, but MarkPublishFailed is
	// scheduled in the same task as the cancel, while the sibling still runs.
	cancelWithoutWaiting
	// markerWithoutCancel: the marker says the cancel is on, but the history has the
	// old commands (no cancel, MarkPublishFailed at once).
	markerWithoutCancel
	// cancelWithoutMarker: the cancel is there but the marker is not.
	cancelWithoutMarker
)

// firstPairFailureHistory is a publish whose VerifyAssets fails while
// ComputeMetadata is running, up to the workflow failing with the original error.
func firstPairFailureHistory(t *testing.T, in publishflow.PublishWorkflowInput, mode pairMode) *historypb.History {
	b := newBuilder(t)
	b.started(publishflow.WorkflowName, in)
	q := publishflow.TaskQueue
	marker := mode != beforeTheCancel && mode != cancelWithoutMarker
	cancel := mode == cancelAndWait || mode == cancelWithoutWaiting || mode == cancelWithoutMarker

	w1 := b.workflowTask()
	if marker {
		b.versionMarker(w1, cancelSiblingsVersion, 1)
	}
	s := b.schedule(w1, publishflow.ActivityValidateMetadata, q, in.VersionID)
	b.complete(s, nil)

	w2 := b.workflowTask()
	sv := b.schedule(w2, publishflow.ActivityVerifyAssets, q, in.VersionID)
	sc := b.schedule(w2, publishflow.ActivityComputeMetadata, q, in.VersionID)
	cs := b.startActivity(sc) // ComputeMetadata is running
	b.failActivity(sv, failureMessage)

	w3 := b.workflowTask()
	var cancelID int64
	if cancel {
		cancelID = b.cancelRequested(w3, sc)
	}
	if mode == cancelAndWait || mode == cancelWithoutMarker {
		// the sibling's end is recorded before the failure path starts
		b.canceled(sc, cs, cancelID)
		w3 = b.workflowTask()
	}
	m := b.schedule(w3, publishflow.ActivityMarkPublishFailed, q, in.VersionID, failureMessage, publishflow.ActivityVerifyAssets)
	b.complete(m, nil)

	w4 := b.workflowTask()
	b.failWorkflow(w4, failureMessage)
	return &historypb.History{Events: b.events}
}

// secondPairFailureHistory is a publish whose IndexSearch fails while WarmCache is
// running, with today's code: the cancel, the wait, the failure path, the cleanup.
func secondPairFailureHistory(t *testing.T, in publishflow.PublishWorkflowInput) *historypb.History {
	b := newBuilder(t)
	b.started(publishflow.WorkflowName, in)
	q := publishflow.TaskQueue
	outline := publishflow.PublishOutline{CourseID: in.CourseID, VersionID: in.VersionID, VersionNumber: 1, Slug: "intro", Title: in.Title}

	w1 := b.workflowTask()
	b.versionMarker(w1, cancelSiblingsVersion, 1)
	s := b.schedule(w1, publishflow.ActivityValidateMetadata, q, in.VersionID)
	b.complete(s, nil)

	w2 := b.workflowTask()
	sv := b.schedule(w2, publishflow.ActivityVerifyAssets, q, in.VersionID)
	sc := b.schedule(w2, publishflow.ActivityComputeMetadata, q, in.VersionID)
	b.complete(sv, nil)
	b.complete(sc, nil)

	w3 := b.workflowTask()
	so := b.schedule(w3, publishflow.ActivityBuildOutline, q, in.CourseID, in.VersionID)
	b.complete(so, b.payloads(&outline))

	w4 := b.workflowTask()
	si := b.schedule(w4, publishflow.ActivityIndexSearch, q, outline)
	sw := b.schedule(w4, publishflow.ActivityWarmCache, q, outline)
	ws := b.startActivity(sw) // WarmCache is running
	b.failActivity(si, failureMessage)

	w5 := b.workflowTask()
	cancelID := b.cancelRequested(w5, sw)
	b.canceled(sw, ws, cancelID)

	w6 := b.workflowTask()
	m := b.schedule(w6, publishflow.ActivityMarkPublishFailed, q, in.VersionID, failureMessage, publishflow.ActivityIndexSearch)
	b.complete(m, nil)

	w7 := b.workflowTask()
	b.versionMarker(w7, cleanupVersion, 1)
	c := b.schedule(w7, publishflow.ActivityCleanupFailedPublish, q, in.VersionID)
	b.complete(c, nil)

	w8 := b.workflowTask()
	b.failWorkflow(w8, failureMessage)
	return &historypb.History{Events: b.events}
}

func input() publishflow.PublishWorkflowInput {
	return publishflow.PublishWorkflowInput{CourseID: uuid.New(), VersionID: uuid.New(), Title: "Intro to Go"}
}

// A publish that failed in the first pair before the cancel existed has no
// version marker: the sibling kept running and MarkPublishFailed was scheduled at
// once. workflow.GetVersion answers the default version for it, the old path runs,
// and the commands still match.
func TestReplay_FirstPairFailureRecordedBeforeTheCancel_StillReplays(t *testing.T) {
	if err := replay(t, firstPairFailureHistory(t, input(), beforeTheCancel)); err != nil {
		t.Fatalf("replay of a failed pair recorded before the sibling cancel existed: %v", err)
	}
}

// Today's code: the marker, the cancel of ComputeMetadata, the wait for its end,
// then MarkPublishFailed.
func TestReplay_FirstPairFailureWithTheCancel_Replays(t *testing.T) {
	if err := replay(t, firstPairFailureHistory(t, input(), cancelAndWait)); err != nil {
		t.Fatalf("replay of a failed pair recorded with the sibling cancel: %v", err)
	}
}

// The same for the second pair (IndexSearch, WarmCache), through to the cleanup.
func TestReplay_SecondPairFailureWithTheCancel_Replays(t *testing.T) {
	if err := replay(t, secondPairFailureHistory(t, input())); err != nil {
		t.Fatalf("replay of a failed IndexSearch/WarmCache pair recorded with the sibling cancel: %v", err)
	}
}

// The wait is real: a history that cancels the sibling and schedules
// MarkPublishFailed in the same task, while the sibling is still running, is not
// what this code produces. The SDK does not resolve a cancelled activity until its
// end is in the history, so the failure path (and with it the cleanup) cannot start
// before the sibling has ended.
func TestReplay_MarkPublishFailedWhileTheSiblingStillRuns_IsRejected(t *testing.T) {
	err := replay(t, firstPairFailureHistory(t, input(), cancelWithoutWaiting))
	requireNondeterminism(t, err, "a history that records MarkPublishFailed before the cancelled sibling ended")
}

// The guard is real: the marker says the cancel is on, but the history has the old
// commands (no cancel).
func TestReplay_MarkerWithoutTheCancel_IsRejected(t *testing.T) {
	err := replay(t, firstPairFailureHistory(t, input(), markerWithoutCancel))
	requireNondeterminism(t, err, "a history with the sibling-cancel version marker but without the cancel")
}

// And the other way round: a cancel that the version guard would have skipped.
func TestReplay_CancelWithoutTheMarker_IsRejected(t *testing.T) {
	err := replay(t, firstPairFailureHistory(t, input(), cancelWithoutMarker))
	requireNondeterminism(t, err, "a history with the sibling cancel but without the version marker")
}

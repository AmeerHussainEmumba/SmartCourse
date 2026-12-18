package harness

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	enumspb "go.temporal.io/api/enums/v1"
)

// CourseStepsWorkflow is the course side of a role change (identityflow).
const CourseStepsWorkflow = "RoleChangeCourseStepsWorkflow"

// CourseStepsWorkflowID names a user's course side (identityflow).
func CourseStepsWorkflowID(user uuid.UUID) string { return "role-change-courses-" + user.String() }

// ParkCourseSide writes a failed_events record for a parked course side of a
// role change, as the orchestrator's park activity does after an hour of held
// courses (consumer workflow:RoleChangeCourseStepsWorkflow, the identity queue
// as topic, the user as aggregate, input as the payload), and returns its
// event id. The hour itself is not waited for: the record is what an admin
// replays. input is the course side's input (CourseStepsInput's JSON fields).
func (s *Stack) ParkCourseSide(t testing.TB, user uuid.UUID, input map[string]any) string {
	t.Helper()
	payload, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.NewString()
	now := time.Now().UTC()
	seq, _ := input["Seq"].(int64)
	doc := bson.M{
		"event_id": id, "consumer": "workflow:" + CourseStepsWorkflow, "event_type": "temporal.workflow_parked",
		"topic": s.identityQueue, "aggregate_type": "user", "aggregate_id": user.String(), "payload": payload,
		"event_seq": seq, "occurred_at": now, "attempts": 60, "status": "parked",
		"errors":          bson.A{bson.M{"at": now, "attempt": 60, "message": "e2e: a course held for an hour"}},
		"first_failed_at": now, "last_failed_at": now,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := s.Mongo.db.Collection("failed_events").InsertOne(ctx, doc); err != nil {
		t.Fatalf("park a course side: %v", err)
	}
	return id
}

// WaitWorkflowClosed waits up to timeout for the latest run of workflow id to
// close and returns its status (COMPLETED, FAILED, ...). The harness client
// has no payload codec; it reads only the status.
func (s *Stack) WaitWorkflowClosed(t testing.TB, id string, timeout time.Duration) enumspb.WorkflowExecutionStatus {
	t.Helper()
	tc := s.temporalClient(t)
	var status enumspb.WorkflowExecutionStatus
	Eventually(t, timeout, "workflow "+id+" to close", func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		d, err := tc.DescribeWorkflowExecution(ctx, id, "")
		if err != nil {
			return err
		}
		status = d.GetWorkflowExecutionInfo().GetStatus()
		if status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return Errf("still running")
		}
		return nil
	})
	return status
}

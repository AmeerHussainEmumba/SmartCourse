package mongostore

import (
	"regexp"
	"testing"
)

func TestJobEventID_IsADeterministicUUID(t *testing.T) {
	a := JobEventID("smartcourse:low", "task-1")
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(a) {
		t.Fatalf("not a version 5 UUID: %q", a)
	}
	if b := JobEventID("smartcourse:low", "task-1"); a != b {
		t.Errorf("not deterministic: %q vs %q", a, b)
	}
	if b := JobEventID("smartcourse:low", "task-2"); a == b {
		t.Error("different tasks share an id")
	}
	if b := JobEventID("smartcourse:critical", "task-1"); a == b {
		t.Error("different queues share an id")
	}
}

func TestJobParkInput(t *testing.T) {
	in := JobParkInput("smartcourse:low", "t1", "maintenance:prune", []byte(`{"a":1}`), 6, "boom")
	if in.Consumer != "job:maintenance:prune" || !IsJobConsumer(in.Consumer) {
		t.Errorf("consumer %q", in.Consumer)
	}
	if in.EventType != JobEventType || in.AggregateID != "t1" || in.Attempts != 6 || in.Err != "boom" || string(in.Payload) != `{"a":1}` {
		t.Errorf("unexpected input: %+v", in)
	}
	if IsJobConsumer("notification-dispatcher") {
		t.Error("a Kafka consumer is not a job consumer")
	}
}

func TestWorkflowParkInput(t *testing.T) {
	in := WorkflowParkInput("RoleChangeCourseStepsWorkflow", "role-change-courses-u/rc-1", "identity-flows", "user", "u", []byte(`{"Seq":4}`), 4, 60, "held")
	if in.Consumer != "workflow:RoleChangeCourseStepsWorkflow" || !IsWorkflowConsumer(in.Consumer) || IsJobConsumer(in.Consumer) {
		t.Errorf("consumer %q", in.Consumer)
	}
	if WorkflowType(in.Consumer) != "RoleChangeCourseStepsWorkflow" {
		t.Errorf("workflow type %q", WorkflowType(in.Consumer))
	}
	if in.EventType != WorkflowEventType || in.Topic != "identity-flows" || in.AggregateType != "user" || in.AggregateID != "u" || in.Seq != 4 || in.Attempts != 60 || in.Err != "held" {
		t.Errorf("unexpected input: %+v", in)
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(in.EventID) {
		t.Fatalf("not a version 5 UUID: %q", in.EventID)
	}
	if WorkflowEventID("RoleChangeCourseStepsWorkflow", "role-change-courses-u/rc-1") != in.EventID {
		t.Error("not deterministic")
	}
	if WorkflowEventID("RoleChangeCourseStepsWorkflow", "role-change-courses-u/rc-2") == in.EventID {
		t.Error("different keys share an id")
	}
	if JobEventID("RoleChangeCourseStepsWorkflow", "role-change-courses-u/rc-1") == in.EventID {
		t.Error("a job and a workflow share an id")
	}
}

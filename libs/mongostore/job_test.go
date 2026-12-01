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

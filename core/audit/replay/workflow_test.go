package replay_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/replay"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

// fakeStarter records the workflows a replay starts.
type fakeStarter struct {
	mu     sync.Mutex
	log    *[]string
	err    error
	starts []startCall
	// oneRun answers ErrWorkflowRunning to a second start of the same id,
	// as Temporal does while the first run is open.
	oneRun bool
}

type startCall struct {
	id, typ, queue string
	input          json.RawMessage
}

func (f *fakeStarter) StartWorkflow(_ context.Context, id, typ, queue string, input json.RawMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.log != nil {
		*f.log = append(*f.log, "start")
	}
	if f.err != nil {
		return f.err
	}
	for _, c := range f.starts {
		if c.id == id && f.oneRun {
			return replay.ErrWorkflowRunning
		}
	}
	f.starts = append(f.starts, startCall{id, typ, queue, input})
	return nil
}

// parkedCourseSide is a failed_events record as the orchestrator's park
// activity writes it.
func parkedCourseSide(user uuid.UUID) mongostore.FailedEvent {
	in := mongostore.WorkflowParkInput(identityflow.CourseStepsWorkflowName, "role-change-courses-"+user.String()+"/rc-5",
		"identity-flows", "user", user.String(), []byte(`{"UserID":"`+user.String()+`","Kind":"demoted","Seq":5}`), 5, 60, "held")
	return mongostore.FailedEvent{
		EventID: in.EventID, Consumer: in.Consumer, EventType: in.EventType, Topic: in.Topic,
		AggregateType: in.AggregateType, AggregateID: in.AggregateID, Payload: in.Payload, Seq: in.Seq,
		Attempts: in.Attempts, FirstFailedAt: time.Now().UTC(), LastFailedAt: time.Now().UTC(),
	}
}

// A workflow record is not bound by the events' 89-day replay limit: the course
// side starts again on the current state, and no tombstone judges it. A record
// first parked 100 days ago that parked again today is started. Mutation
// check: apply the event-age gate to workflow records and this fails.
func TestReplay_AWorkflowRecordIsNotBoundByTheEventAge(t *testing.T) {
	s, st := &fakeStore{}, &fakeStarter{}
	rec := parkedCourseSide(uuid.New())
	rec.FirstFailedAt = time.Now().UTC().Add(-100 * 24 * time.Hour)
	s.add(rec)
	res, err := newReplayer(s, &fakeProducer{}, replay.WithWorkflows(st, replay.CourseStepsReplay())).Replay(context.Background(), rec.EventID)
	if err != nil || !res.Replayed() || len(st.starts) != 1 {
		t.Fatalf("err = %v, outcomes = %+v, starts %d: want replayed", err, res, len(st.starts))
	}
}

// The expiry rule still bounds a workflow record: one that last parked more
// than mongostore.WorkflowParkRetention ago is too old, starts nothing and
// stays parked until audit-worker deletes it.
func TestReplay_AWorkflowRecordPastItsExpiryIsTooOld(t *testing.T) {
	s, st := &fakeStore{}, &fakeStarter{}
	rec := parkedCourseSide(uuid.New())
	rec.FirstFailedAt = time.Now().UTC().Add(-mongostore.WorkflowParkRetention - time.Hour)
	rec.LastFailedAt = rec.FirstFailedAt
	s.add(rec)
	res, err := newReplayer(s, &fakeProducer{}, replay.WithWorkflows(st, replay.CourseStepsReplay())).Replay(context.Background(), rec.EventID)
	if err != nil || !res.TooOld() || len(st.starts) != 0 {
		t.Fatalf("err = %v, outcomes = %+v, starts %d: want too_old", err, res, len(st.starts))
	}
	if s.status(rec.EventID, rec.Consumer) != mongostore.StatusParked {
		t.Error("a too-old workflow record was marked")
	}
}

// A parked course side is started again (the user's course-side id, the
// stored queue and input) and only then marked replayed; nothing is produced.
func TestReplay_AParkedWorkflowIsStartedThenMarked(t *testing.T) {
	var order []string
	s, p, st := &fakeStore{log: &order}, &fakeProducer{}, &fakeStarter{log: &order}
	user := uuid.New()
	rec := parkedCourseSide(user)
	s.add(rec)
	res, err := newReplayer(s, p, replay.WithWorkflows(st, replay.CourseStepsReplay())).Replay(context.Background(), rec.EventID)
	if err != nil {
		t.Fatal(err)
	}
	o := res.Outcomes[0]
	if o.Status != replay.StatusReplayed || o.WorkflowID != identityflow.CourseStepsWorkflowID(user) || o.Topic != "" {
		t.Fatalf("outcome = %+v", o)
	}
	if len(st.starts) != 1 || st.starts[0].typ != identityflow.CourseStepsWorkflowName || st.starts[0].queue != "identity-flows" ||
		string(st.starts[0].input) != string(rec.Payload) {
		t.Fatalf("starts = %+v", st.starts)
	}
	if p.count() != 0 {
		t.Error("a workflow record was produced to Kafka")
	}
	if len(order) != 2 || order[0] != "start" || order[1] != "mark" {
		t.Errorf("order = %v, want start then mark", order)
	}
	if s.status(rec.EventID, rec.Consumer) != mongostore.StatusReplayed {
		t.Error("record not marked replayed")
	}
}

// Temporal down: nothing is marked, the record stays parked, the call is
// unavailable (503) and may be repeated.
func TestReplay_AWorkflowStartFailureLeavesTheRecordParked(t *testing.T) {
	s, st := &fakeStore{}, &fakeStarter{err: errors.New("temporal unreachable")}
	rec := parkedCourseSide(uuid.New())
	s.add(rec)
	res, err := newReplayer(s, &fakeProducer{}, replay.WithWorkflows(st, replay.CourseStepsReplay())).Replay(context.Background(), rec.EventID)
	if !errors.Is(err, replay.ErrUnavailable) || res.Outcomes[0].Status != replay.StatusStartFailed {
		t.Fatalf("err = %v, outcomes = %+v", err, res)
	}
	if s.status(rec.EventID, rec.Consumer) != mongostore.StatusParked || s.markCalls.Load() != 0 {
		t.Error("a record whose workflow did not start was marked")
	}
}

// Started, then the mark fails: started_not_marked, still parked, repeatable.
func TestReplay_AWorkflowMarkFailureStaysParked(t *testing.T) {
	s, st := &fakeStore{markErr: errors.New("mongo down")}, &fakeStarter{}
	rec := parkedCourseSide(uuid.New())
	s.add(rec)
	res, err := newReplayer(s, &fakeProducer{}, replay.WithWorkflows(st, replay.CourseStepsReplay())).Replay(context.Background(), rec.EventID)
	if !errors.Is(err, replay.ErrUnavailable) || res.Outcomes[0].Status != replay.StatusStartedNotMarked {
		t.Fatalf("err = %v, outcomes = %+v", err, res)
	}
	if s.status(rec.EventID, rec.Consumer) != mongostore.StatusParked {
		t.Error("record left parked expected")
	}
}

// Refusals: no Temporal client, a workflow type nobody replays, no queue, no
// input, an aggregate that is not a user. Nothing starts; the record stays
// parked.
func TestReplay_WorkflowRecordsThatCannotStartAreRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		opts []replay.Option
		edit func(*mongostore.FailedEvent)
	}{
		"no temporal client": {nil, func(*mongostore.FailedEvent) {}},
		"unknown type": {[]replay.Option{replay.WithWorkflows(&fakeStarter{}, replay.CourseStepsReplay())}, func(r *mongostore.FailedEvent) {
			r.Consumer = mongostore.WorkflowConsumerPrefix + "SomethingElse"
		}},
		"no task queue": {[]replay.Option{replay.WithWorkflows(&fakeStarter{}, replay.CourseStepsReplay())}, func(r *mongostore.FailedEvent) { r.Topic = "" }},
		"no input":      {[]replay.Option{replay.WithWorkflows(&fakeStarter{}, replay.CourseStepsReplay())}, func(r *mongostore.FailedEvent) { r.Payload = nil }},
		"not a user": {[]replay.Option{replay.WithWorkflows(&fakeStarter{}, replay.CourseStepsReplay())}, func(r *mongostore.FailedEvent) {
			r.AggregateType = "course"
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s := &fakeStore{}
			rec := parkedCourseSide(uuid.New())
			tc.edit(&rec)
			s.add(rec)
			res, err := newReplayer(s, &fakeProducer{}, tc.opts...).Replay(context.Background(), rec.EventID)
			if err != nil || !res.Refused() {
				t.Fatalf("err = %v, outcomes = %+v, want refused", err, res)
			}
			if s.status(rec.EventID, rec.Consumer) != mongostore.StatusParked {
				t.Error("a refused record must stay parked")
			}
		})
	}
}

// A run already open under the id (the parked run still closing, or a newer
// change's) starts nothing and marks nothing: already_running, still parked.
func TestReplay_AnOpenRunLeavesTheRecordParked(t *testing.T) {
	s, st := &fakeStore{}, &fakeStarter{err: replay.ErrWorkflowRunning}
	rec := parkedCourseSide(uuid.New())
	s.add(rec)
	res, err := newReplayer(s, &fakeProducer{}, replay.WithWorkflows(st, replay.CourseStepsReplay())).Replay(context.Background(), rec.EventID)
	if err != nil || !res.Running() || res.Replayed() {
		t.Fatalf("err = %v, outcomes = %+v, want already_running", err, res)
	}
	if s.status(rec.EventID, rec.Consumer) != mongostore.StatusParked || s.markCalls.Load() != 0 {
		t.Error("a record whose workflow is still running was marked")
	}
}

// Concurrent replays of one parked course side share the user's course-side
// id, so Temporal runs it once; exactly one call marks it, the others answer
// already_running.
func TestReplay_ConcurrentWorkflowReplaysMarkOnce(t *testing.T) {
	s, st := &fakeStore{}, &fakeStarter{oneRun: true}
	rec := parkedCourseSide(uuid.New())
	s.add(rec)
	r := newReplayer(s, &fakeProducer{}, replay.WithWorkflows(st, replay.CourseStepsReplay()))
	var wg sync.WaitGroup
	var mu sync.Mutex
	replayed := 0
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := r.Replay(context.Background(), rec.EventID)
			if err != nil {
				t.Error(err)
				return
			}
			if res.Replayed() {
				mu.Lock()
				replayed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if replayed != 1 {
		t.Errorf("%d calls report replayed, want 1", replayed)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.starts) != 1 {
		t.Errorf("%d runs started, want 1", len(st.starts))
	}
}

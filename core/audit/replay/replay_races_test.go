package replay_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/replay"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

// What this file checks: what Replay does when the record changes between
// its list and its get (removed, or replayed by another admin), when the get
// fails, when the stored payload cannot be framed, when a parked course side
// names no valid user, and that the stored actor travels with the event.

// racyStore lists the records of its inner store but answers the get from
// get (when set).
type racyStore struct {
	*fakeStore
	get func(eventID, c string) (*mongostore.FailedEvent, error)
}

func (r *racyStore) GetFailedEvent(ctx context.Context, eventID, c string) (*mongostore.FailedEvent, error) {
	if r.get != nil {
		return r.get(eventID, c)
	}
	return r.fakeStore.GetFailedEvent(ctx, eventID, c)
}

func TestReplay_ARecordRemovedOrReplayedSinceTheListIsAlreadyReplayed(t *testing.T) {
	for name, get := range map[string]func(string, string) (*mongostore.FailedEvent, error){
		"removed": func(string, string) (*mongostore.FailedEvent, error) { return nil, mongostore.ErrNotFound },
		"replayed": func(e, c string) (*mongostore.FailedEvent, error) {
			return &mongostore.FailedEvent{EventID: e, Consumer: c, Status: mongostore.StatusReplayed}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := &fakeStore{}
			id := uuid.New()
			s.add(validRecord(id))
			p := &fakeProducer{}
			res, err := replay.New(&racyStore{fakeStore: s, get: get}, p).Replay(context.Background(), id.String())
			if err != nil || len(res.Outcomes) != 1 || res.Outcomes[0].Status != replay.StatusAlreadyReplayed {
				t.Fatalf("err = %v, result = %+v", err, res)
			}
			if p.count() != 0 || s.markCalls.Load() != 0 {
				t.Error("nothing is produced or marked for a record another replay took")
			}
		})
	}
}

func TestReplay_AFailedGetIsAnInfrastructureFailure(t *testing.T) {
	s := &fakeStore{}
	id := uuid.New()
	s.add(validRecord(id))
	boom := errors.New("mongo timeout")
	p := &fakeProducer{}
	res, err := replay.New(&racyStore{fakeStore: s, get: func(string, string) (*mongostore.FailedEvent, error) { return nil, boom }}, p).
		Replay(context.Background(), id.String())
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if res == nil || res.Outcomes[0].Status != replay.StatusProduceFailed {
		t.Fatalf("result = %+v", res)
	}
	if p.count() != 0 || s.status(id.String(), consumer) != mongostore.StatusParked {
		t.Error("the record must stay parked with nothing produced")
	}
}

// A payload that is not JSON passes decode (it is non-empty) but cannot be
// framed: the dry-run encoding refuses it before anything is sent.
func TestReplay_APayloadThatCannotBeFramedIsRefused(t *testing.T) {
	s := &fakeStore{}
	id := uuid.New()
	rec := validRecord(id)
	rec.Payload = []byte("{not json")
	s.add(rec)
	p := &fakeProducer{}
	res, err := replay.New(s, p).Replay(context.Background(), id.String())
	if err != nil || !res.Refused() {
		t.Fatalf("err = %v, result = %+v", err, res)
	}
	if res.Outcomes[0].Error != "the stored record cannot be encoded for a retry" {
		t.Errorf("reason = %q", res.Outcomes[0].Error)
	}
	if p.count() != 0 {
		t.Error("a refused record was produced")
	}
}

func TestReplay_AParkedCourseSideWithAMalformedUserIsRefused(t *testing.T) {
	s := &fakeStore{}
	rec := parkedCourseSide(uuid.New())
	rec.AggregateID = "not-a-uuid"
	s.add(rec)
	st := &fakeStarter{}
	res, err := replay.New(s, &fakeProducer{}, replay.WithWorkflows(st, replay.CourseStepsReplay())).Replay(context.Background(), rec.EventID)
	if err != nil || !res.Refused() {
		t.Fatalf("err = %v, result = %+v", err, res)
	}
	if len(st.starts) != 0 {
		t.Error("a workflow was started for a record that names no user")
	}
}

func TestReplay_TheStoredActorTravelsWithTheEvent(t *testing.T) {
	s := &fakeStore{}
	id, id2 := uuid.New(), uuid.New()
	actor := uuid.New()
	rec := validRecord(id)
	rec.ActorID = actor.String()
	s.add(rec)
	bad := validRecord(id2)
	bad.ActorID = "someone"
	s.add(bad)
	p := &fakeProducer{}
	r := replay.New(s, p)
	if _, err := r.Replay(context.Background(), id.String()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Replay(context.Background(), id2.String()); err != nil {
		t.Fatal(err)
	}
	if len(p.sent) != 2 || p.sent[0].evt.ActorID == nil || *p.sent[0].evt.ActorID != actor {
		t.Fatalf("sent = %+v, want the stored actor on the first", p.sent)
	}
	if p.sent[1].evt.ActorID != nil {
		t.Error("an actor that is not a user id is dropped, not guessed")
	}
}

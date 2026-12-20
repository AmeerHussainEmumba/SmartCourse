package archive_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/archive"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

// What this file checks: every failure of the archiver is an error for the
// transport to retry (and park), never a panic or a silent drop: no store, a
// failed archive write, a failed audit write, a store that panics. It also
// checks the headers that carry the span, actor and sequence.

type errStore struct {
	archiveErr, auditErr error
	panicMsg             string
	audits               int
}

func (s *errStore) ArchiveEvent(context.Context, mongostore.Event) (bool, error) {
	if s.panicMsg != "" {
		panic(s.panicMsg)
	}
	return s.archiveErr == nil, s.archiveErr
}

func (s *errStore) AppendAuditOnce(context.Context, mongostore.AuditEntry) (bool, error) {
	s.audits++
	return s.auditErr == nil, s.auditErr
}

func handle(store archive.Store, eventType string) error {
	evt := eventOf(eventType, "course_id", uuid.New())
	return archive.Handlers(store)[0].Handle(context.Background(), nil, evt)
}

func TestHandle_NoStoreIsAnError(t *testing.T) {
	if err := handle(nil, "course.course_published"); !errors.Is(err, archive.ErrNoStore) {
		t.Fatalf("err = %v, want ErrNoStore", err)
	}
}

func TestHandle_AFailedArchiveWriteIsReturnedAndNothingIsAudited(t *testing.T) {
	boom := errors.New("mongo down")
	s := &errStore{archiveErr: boom}
	if err := handle(s, "course.course_published"); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if s.audits != 0 {
		t.Error("an audit entry was written for an event that was not archived")
	}
}

func TestHandle_AFailedAuditWriteIsReturned(t *testing.T) {
	boom := errors.New("audit_log write failed")
	// course_published is "archive + audit" (RFC 4.6).
	if err := handle(&errStore{auditErr: boom}, "course.course_published"); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
}

func TestHandle_APanickingStoreIsAnError(t *testing.T) {
	err := handle(&errStore{panicMsg: "nil pointer"}, "course.course_published")
	if err == nil || err.Error() != "archive: panic archiving course.course_published: nil pointer" {
		t.Fatalf("err = %v", err)
	}
}

func TestArchive_HeadersCarryTheSpanActorAndSequence(t *testing.T) {
	store := &fakeStore{}
	evt := eventOf("course.course_published", "course_id", uuid.New())
	actor := uuid.New()
	evt.SpanID, evt.ActorID, evt.Seq = "span-1", &actor, 42
	deliver(t, context.Background(), store, evt)
	h := store.events[0].Headers
	if h["span_id"] != "span-1" || h["actor_id"] != actor.String() || h["event_seq"] != "42" {
		t.Errorf("headers = %v", h)
	}
}

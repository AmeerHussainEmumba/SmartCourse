package mongostore

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// ActionFailedEventExpired is the audit_log action written when a parked
// failed_events record is deleted because it can no longer be replayed.
const ActionFailedEventExpired = "failed_event_expired"

// ResourceFailedEvent is the audit_log resource type of a failed_events record
// (the resource id is its event id).
const ResourceFailedEvent = "failed_event"

// validTimeFrom is the earliest occurred_at taken as real: a missing timestamp
// decodes to 1970 (or year 1), and such a record is aged by its first failure.
var validTimeFrom = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

// ExpiresAt is when a parked record expires, the rule both replay and
// ExpireFailedEvents apply:
//
//   - a consumer or job record: ReplayLimit after the event occurred (after its
//     first failure when the occurred_at is missing). A replay past that would
//     reach the consumers after the tombstones it is judged against are gone.
//   - a workflow record ("workflow:<type>"): WorkflowParkRetention after it
//     last parked. Its replay starts the workflow again on the current state,
//     so the event's age does not matter; its payload must still not be kept
//     forever.
func (f *FailedEvent) ExpiresAt() time.Time {
	if IsWorkflowConsumer(f.Consumer) {
		return f.LastFailedAt.Add(WorkflowParkRetention)
	}
	born := f.OccurredAt
	if born.Before(validTimeFrom) {
		born = f.FirstFailedAt
	}
	return born.Add(ReplayLimit)
}

// Expired reports whether the record is past ExpiresAt at now.
func (f *FailedEvent) Expired(now time.Time) bool { return now.After(f.ExpiresAt()) }

// expiryNamespace is the fixed namespace of an expiry's audit event id (random, never changed).
var expiryNamespace = [16]byte{0x7a, 0x40, 0x1d, 0xe2, 0x93, 0x5b, 0x4c, 0x08, 0xb6, 0x21, 0xfe, 0x6c, 0x34, 0x9d, 0x58, 0xa7}

// ExpireFailedEvents deletes up to limit parked records that are past
// ExpiresAt at now and returns how many it deleted. Each deletion is preceded
// by its audit_log entry (actor "system", action ActionFailedEventExpired,
// no payload), written once per (record, parking) with AppendAuditOnce: a run
// that fails between the two writes retries both on the next call, and the
// entry is not duplicated. The delete is conditional on the record still being
// parked with the same last failure, so a record parked again meanwhile (a
// workflow record's clock restarts) is kept. Replayed records are not touched:
// their TTL index removes them. Safe to run from several processes at once.
func (s *Store) ExpireFailedEvents(ctx context.Context, now time.Time, limit int) (int, error) {
	if err := s.ready(); err != nil {
		return 0, err
	}
	if limit <= 0 {
		limit = DefaultPageSize
	}
	limit = min(limit, MaxPageSize)
	byEvent := now.Add(-ReplayLimit)
	workflow := bson.Regex{Pattern: "^" + WorkflowConsumerPrefix}
	filter := bson.D{
		{Key: "status", Value: StatusParked},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "consumer", Value: workflow},
				{Key: "last_failed_at", Value: bson.D{{Key: "$lt", Value: now.Add(-WorkflowParkRetention)}}}},
			bson.D{{Key: "consumer", Value: bson.D{{Key: "$not", Value: workflow}}},
				{Key: "occurred_at", Value: bson.D{{Key: "$gte", Value: validTimeFrom}, {Key: "$lt", Value: byEvent}}}},
			bson.D{{Key: "consumer", Value: bson.D{{Key: "$not", Value: workflow}}},
				{Key: "occurred_at", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$gte", Value: validTimeFrom}}}}},
				{Key: "first_failed_at", Value: bson.D{{Key: "$lt", Value: byEvent}}}},
		}},
	}
	fctx, cancel := s.withTimeout(ctx)
	cur, err := s.failed.Find(fctx, filter, options.Find().
		SetLimit(int64(limit)).
		SetProjection(bson.D{{Key: "payload", Value: 0}, {Key: "errors", Value: 0}}))
	var docs []failedDoc
	if err == nil {
		err = cur.All(fctx, &docs)
	}
	cancel()
	if err != nil {
		return 0, fmt.Errorf("mongostore: find expired failed events: %w", err)
	}
	deleted := 0
	for _, d := range docs {
		f := d.toEvent()
		if !f.Expired(now) { // the query and ExpiresAt must agree; never delete on doubt
			continue
		}
		entry := AuditEntry{
			ActorID: "system", ActorRole: "system", Action: ActionFailedEventExpired,
			ResourceType: ResourceFailedEvent, ResourceID: f.EventID, At: now,
			After: bson.D{
				{Key: "consumer", Value: f.Consumer},
				{Key: "event_type", Value: f.EventType},
				{Key: "attempts", Value: f.Attempts},
				{Key: "first_failed_at", Value: f.FirstFailedAt},
				{Key: "last_failed_at", Value: f.LastFailedAt},
				{Key: "expired_at", Value: f.ExpiresAt()},
			},
			EventID: nameUUID(expiryNamespace, f.EventID+"/"+f.Consumer+"/"+strconv.FormatInt(f.LastFailedAt.UnixMilli(), 10)),
		}
		if _, err := s.AppendAuditOnce(ctx, entry); err != nil {
			return deleted, fmt.Errorf("mongostore: audit expired failed event: %w", err)
		}
		dctx, cancel := s.withTimeout(ctx)
		res, err := s.failed.DeleteOne(dctx, bson.D{
			{Key: "_id", Value: d.OID}, {Key: "status", Value: StatusParked}, {Key: "last_failed_at", Value: f.LastFailedAt},
		})
		cancel()
		if err != nil {
			return deleted, fmt.Errorf("mongostore: delete expired failed event: %w", err)
		}
		deleted += int(res.DeletedCount)
	}
	return deleted, nil
}

package mongostore

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// AuditFilter narrows ListAudit: by who acted, by the resource acted on, and
// by when (From inclusive, To exclusive). Zero fields do not filter.
type AuditFilter struct {
	ActorID    string
	ResourceID string
	From, To   time.Time
}

// AuditRecord is an audit_log record with its id.
type AuditRecord struct {
	ID string
	AuditEntry
}

// AuditPage is one page of audit records. NextCursor is empty on the last page.
type AuditPage struct {
	Items      []AuditRecord
	NextCursor string
}

type auditDoc struct {
	OID        bson.ObjectID `bson:"_id"`
	AuditEntry `bson:",inline"`
}

// ListAudit lists audit records newest first, keyset-paged on the document
// id (records are append-only, so pages are stable). Pass the previous page's
// NextCursor as cursor; "" starts at the newest.
func (s *Store) ListAudit(ctx context.Context, f AuditFilter, cursor string, limit int) (*AuditPage, error) {
	if err := s.ready(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = DefaultPageSize
	}
	limit = min(limit, MaxPageSize)
	filter := bson.D{}
	if f.ActorID != "" {
		filter = append(filter, bson.E{Key: "actor_id", Value: f.ActorID})
	}
	if f.ResourceID != "" {
		filter = append(filter, bson.E{Key: "resource_id", Value: f.ResourceID})
	}
	at := bson.D{}
	if !f.From.IsZero() {
		at = append(at, bson.E{Key: "$gte", Value: f.From.UTC()})
	}
	if !f.To.IsZero() {
		at = append(at, bson.E{Key: "$lt", Value: f.To.UTC()})
	}
	if len(at) > 0 {
		filter = append(filter, bson.E{Key: "at", Value: at})
	}
	if cursor != "" {
		oid, err := bson.ObjectIDFromHex(cursor)
		if err != nil {
			return nil, fmt.Errorf("%w: bad cursor", ErrInvalid)
		}
		filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$lt", Value: oid}}})
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	cur, err := s.audit.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: -1}}).SetLimit(int64(limit+1)))
	if err != nil {
		return nil, fmt.Errorf("mongostore: list audit: %w", err)
	}
	var docs []auditDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("mongostore: list audit: %w", err)
	}
	page := &AuditPage{Items: make([]AuditRecord, 0, min(len(docs), limit))}
	for i, d := range docs {
		if i == limit {
			page.NextCursor = docs[limit-1].OID.Hex()
			break
		}
		page.Items = append(page.Items, AuditRecord{ID: d.OID.Hex(), AuditEntry: d.AuditEntry})
	}
	return page, nil
}

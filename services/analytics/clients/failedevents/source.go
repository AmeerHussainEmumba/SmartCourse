// Package failedevents serves the Failed Events metric (FR-5, RFC §9.1) from
// the MongoDB failed_events store (libs/mongostore, ADR-0031). It implements
// analytics.FailedEventsSource for analytics-api, which is the one HTTP
// service allowed to link libs/mongostore (scripts/check-link-graph.sh).
package failedevents

import (
	"context"
	"fmt"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/services/analytics/analytics"
)

// Source implements analytics.FailedEventsSource over a Store.
type Source struct {
	store Store
	now   func() time.Time
}

// NewSource builds a Source over store.
func NewSource(store Store) *Source {
	return &Source{store: store, now: time.Now}
}

// SummarizeFailedEvents counts parked and replayed events, the parked backlog
// by consumer and event type, and the age of the oldest parked event. Any
// store failure is reported as analytics.ErrSourceUnavailable, never as zeros.
func (s *Source) SummarizeFailedEvents(ctx context.Context) (*analytics.FailedEventsSummary, error) {
	if s == nil || s.store == nil {
		return nil, fmt.Errorf("%w: no store", analytics.ErrSourceUnavailable)
	}
	sum, err := s.store.SummarizeFailed(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", analytics.ErrSourceUnavailable, err)
	}
	out := &analytics.FailedEventsSummary{
		Total:       sum.Total,
		Unresolved:  sum.Parked,
		Replayed:    sum.Replayed,
		ByEventType: sum.ByEventType,
		ByConsumer:  sum.ByConsumer,
	}
	if sum.OldestParkedAt != nil {
		age := max(int64(s.now().Sub(*sum.OldestParkedAt).Seconds()), 0)
		out.OldestUnresolvedAgeSeconds = &age
	}
	return out, nil
}

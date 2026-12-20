package failedevents

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

// Store is the part of *mongostore.Store the source uses.
type Store interface {
	SummarizeFailed(ctx context.Context) (*mongostore.FailedSummary, error)
}

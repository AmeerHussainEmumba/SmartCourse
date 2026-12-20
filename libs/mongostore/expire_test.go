package mongostore_test

import (
	"testing"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

// ExpiresAt is the rule replay applies too; it agrees with the sweep above.
func TestFailedEventExpiresAt(t *testing.T) {
	now := time.Now().UTC()
	rec := mongostore.FailedEvent{Consumer: "c", OccurredAt: now, FirstFailedAt: now, LastFailedAt: now}
	if !rec.ExpiresAt().Equal(now.Add(mongostore.ReplayLimit)) {
		t.Errorf("consumer record expires at %v", rec.ExpiresAt())
	}
	rec.Consumer, rec.FirstFailedAt = mongostore.WorkflowConsumerPrefix+"T", now.Add(-200*24*time.Hour)
	if rec.Expired(now.Add(24 * time.Hour)) {
		t.Error("a workflow record parked today is expired by its first failure")
	}
}

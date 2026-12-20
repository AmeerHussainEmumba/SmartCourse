package dispatcher

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	deliveryservice "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// A mail event older than the delivery retention (an admin replay of an event
// 29 to 89 days old) queues nothing, and the skip is counted and logged, not
// silent. It touches no table, so no transaction is needed. Mutation check:
// drop the count and this fails.
func TestStaleMailIsSkippedAndCounted(t *testing.T) {
	payload, _ := json.Marshal(map[string]any{"instructor_id": uuid.New(), "title": "Go"})
	evt := eventing.DecodedEvent{
		EventID: uuid.New(), EventType: "course.course_published", Payload: payload,
		OccurredAt: time.Now().Add(-deliveryservice.Retention),
	}
	before := StaleSkipped()
	if err := handle(context.Background(), nil, evt); err != nil {
		t.Fatal(err)
	}
	if StaleSkipped() != before+1 {
		t.Fatalf("stale skips = %d, want %d", StaleSkipped(), before+1)
	}
}

// Package directory keeps course's user_directory from identity's events. Both
// events are full-state, so one handler applies either; the row's
// last_event_seq makes a redelivered or late event harmless, so the handler is
// keyed (no processed_events marker).
package directory

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"gorm.io/gorm"

	directoryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/directory"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
)

// consumerName is the Kafka consumer group (and retry topic) of this consumer.
const consumerName = "course-user-directory"

// Handlers returns the directory consumer's handler.
func Handlers() []delivery.Handler {
	return []delivery.Handler{
		delivery.NewKeyedHandler(consumerName, []string{"identity.user_activated", "identity.user_role_changed", "resync.user_state"}, handle),
	}
}

func handle(ctx context.Context, tx *gorm.DB, evt eventing.DecodedEvent) error {
	var p struct {
		UserID   uuid.UUID `json:"user_id"`
		FullName string    `json:"full_name"`
	}
	if err := json.Unmarshal(evt.Payload, &p); err != nil {
		return fmt.Errorf("decode %s payload: %w", evt.EventType, err)
	}
	if p.UserID == uuid.Nil {
		return fmt.Errorf("%s without a user id", evt.EventType)
	}
	return directoryrepo.New(tx).Apply(ctx, p.UserID, p.FullName, evt.Seq)
}

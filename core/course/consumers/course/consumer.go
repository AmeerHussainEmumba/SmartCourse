package course

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"gorm.io/gorm"

	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
)

const consumerName = "course-instructor-mirror"

// Handlers keep the instructor mirror (the names shown on courses) from the
// identity events. Both are full-state, so one handler overwrites the row;
// the mirror's ordering guard skips an older event. (Redesign PR 3 replaces
// this mirror with user_directory.)
func Handlers() []delivery.Handler {
	return []delivery.Handler{
		delivery.NewHandler(consumerName, []string{"identity.user_activated", "identity.user_role_changed"}, handleUserState),
	}
}

func handleUserState(ctx context.Context, tx *gorm.DB, evt eventing.DecodedEvent) error {
	var payload struct {
		UserID   uuid.UUID `json:"user_id"`
		FullName string    `json:"full_name"`
	}
	if err := json.Unmarshal(evt.Payload, &payload); err != nil {
		return fmt.Errorf("decode %s payload: %w", evt.EventType, err)
	}
	return courserepo.UpsertInstructorMirror(ctx, tx, payload.UserID, payload.FullName, evt.Seq)
}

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

func Handlers() []delivery.Handler {
	return []delivery.Handler{
		delivery.NewHandler(consumerName, []string{"identity.user_registered"}, handleUserRegistered),
		delivery.NewHandler(consumerName, []string{"identity.user_profile_updated"}, handleUserProfileUpdated),
	}
}

func handleUserRegistered(ctx context.Context, tx *gorm.DB, evt eventing.DecodedEvent) error {
	var payload struct {
		UserID   uuid.UUID `json:"user_id"`
		FullName string    `json:"full_name"`
	}
	if err := json.Unmarshal(evt.Payload, &payload); err != nil {
		return fmt.Errorf("decode identity.user_registered payload: %w", err)
	}
	return courserepo.UpsertInstructorMirror(ctx, tx, payload.UserID, payload.FullName, evt.Seq)
}

func handleUserProfileUpdated(ctx context.Context, tx *gorm.DB, evt eventing.DecodedEvent) error {
	var payload struct {
		UserID   uuid.UUID `json:"user_id"`
		FullName string    `json:"full_name"`
	}
	if err := json.Unmarshal(evt.Payload, &payload); err != nil {
		return fmt.Errorf("decode identity.user_profile_updated payload: %w", err)
	}
	return courserepo.UpsertInstructorMirror(ctx, tx, payload.UserID, payload.FullName, evt.Seq)
}

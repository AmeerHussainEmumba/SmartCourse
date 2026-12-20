package domain

import "github.com/google/uuid"

// Identity's events (libs/events, topic identity.events). Both are full-state:
// the whole row a mirror keeps.
const (
	EventUserActivated   = "identity.user_activated"
	EventUserRoleChanged = "identity.user_role_changed"
	AggregateUser        = "user"
)

// UserState is the payload of both events.
type UserState struct {
	UserID   uuid.UUID `json:"user_id"`
	Email    string    `json:"email"`
	FullName string    `json:"full_name"`
	Role     string    `json:"role"`
	Status   string    `json:"status"`
}

// StateOf is the event payload of u.
func StateOf(u User) UserState {
	return UserState{UserID: u.ID, Email: u.Email, FullName: u.Name(), Role: string(u.Role), Status: string(u.Status)}
}

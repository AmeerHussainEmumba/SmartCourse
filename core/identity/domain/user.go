// Package domain holds identity's business types: users, roles, sessions and
// the one-time links (schema doc, "Schema identity").
package domain

import (
	"time"

	"github.com/google/uuid"
)

// Role is a user's role. The roles table holds the same three rows.
type Role string

const (
	RoleStudent    Role = "student"
	RoleInstructor Role = "instructor"
	RoleAdmin      Role = "admin"
)

// roleIDs are the roles table's ids (seeded by the migration).
var roleIDs = map[Role]int16{RoleStudent: 1, RoleInstructor: 2, RoleAdmin: 3}

// ID returns the role's id in the roles table, and whether the role exists.
func (r Role) ID() (int16, bool) {
	id, ok := roleIDs[r]
	return id, ok
}

// Status is a user's status.
type Status string

const (
	// StatusPending: signed up, the emailed link not clicked yet. No password, no
	// name, cannot log in, unknown to every other service.
	StatusPending Status = "pending"
	StatusActive  Status = "active"
	// StatusSuspended is a reversible punishment; the email stays reserved.
	StatusSuspended Status = "suspended"
	// StatusDeleted means the user wanted out; the email is freed.
	StatusDeleted Status = "deleted"
)

// User is a row of users joined with its role.
type User struct {
	ID           uuid.UUID
	Email        string
	PasswordHash *string
	FullName     *string
	Status       Status
	Role         Role
	CreatedAt    time.Time
}

// Name is the full name, or "" for a pending user.
func (u User) Name() string {
	if u.FullName == nil {
		return ""
	}
	return *u.FullName
}

// Session is one signed-in device. Its expiry is computed: IdleTTL after
// RotatedAt, never later than MaxTTL after CreatedAt.
type Session struct {
	ID          uuid.UUID
	UserID      uuid.UUID
	CurrentHash []byte
	CreatedAt   time.Time
	RotatedAt   time.Time
}

// ExpiresAt is when the session ends.
func (s Session) ExpiresAt(idle, max time.Duration) time.Time {
	end := s.RotatedAt.Add(idle)
	if limit := s.CreatedAt.Add(max); limit.Before(end) {
		return limit
	}
	return end
}

// Link lifetimes. The verification link lives 1 day (sequence doc, flow 1); the
// reset link is short because it can take over an account.
const (
	VerificationLinkTTL = 24 * time.Hour
	ResetLinkTTL        = time.Hour
)

// ActivationRestartGrace is how old a clicked signup's link must be before the
// sweeper restarts its activation: twice the sweeper's default 1-minute tick,
// so a click whose own request is still starting the workflow is left to it.
const ActivationRestartGrace = 2 * time.Minute

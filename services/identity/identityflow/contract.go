// Package identityflow holds the identity service's request-driven workflows:
// registration, role and status changes, profile updates and the first-admin
// bootstrap (ADR-0037). Each is the shape libs/eventflow describes: a database
// activity (an identity service method, one transaction, returns the event it
// produced), then a detached publish of that event.
//
// Like courseflow, the workflows call their activities BY NAME and import no
// database or service code (imports_test.go enforces it). Names and the JSON shape
// of the inputs are wire format: Temporal stores them in workflow history, so
// never rename one without a versioning plan. Read README.md, "Sensitive data in
// workflow history", before adding a field to an input.
package identityflow

import (
	"time"

	"github.com/google/uuid"
)

// Workflow and activity names, registered explicitly rather than by Go name.
const (
	RegisterWorkflowName       = "RegisterUserWorkflow"
	RoleChangeWorkflowName     = "ChangeRoleWorkflow"
	ProfileWorkflowName        = "UpdateProfileWorkflow"
	BootstrapAdminWorkflowName = "BootstrapAdminWorkflow"

	ActivityRegisterUser      = "RegisterUser"
	ActivityChangeRole        = "ChangeRole"
	ActivityUpdateProfile     = "UpdateProfile"
	ActivitySetSessionVersion = "SetTokenVersion"
)

// RegisterInput is everything RegisterUser needs. The handler has already hashed
// the password (never the plaintext) and generated the email-verification token:
// only that token's hash travels, so the raw token that goes into the email never
// reaches Temporal. EmailVerified creates an already-verified account (the
// first-admin bootstrap).
type RegisterInput struct {
	UserID          uuid.UUID
	Email           string
	PasswordHash    string
	FullName        string
	VerifyTokenHash []byte
	VerifyExpiresAt time.Time
	EmailVerified   bool
}

// RoleChangeInput is a role and status change by an admin.
type RoleChangeInput struct {
	TargetUserID uuid.UUID
	Role         string
	Status       string
}

// RoleChanged is ChangeRole's result: the token version the change committed.
type RoleChanged struct {
	TokenVersion int16
}

// TokenVersionInput is the Redis write that follows a committed role change.
type TokenVersionInput struct {
	UserID  uuid.UUID
	Version int16
}

// ProfileInput is a user renaming themselves.
type ProfileInput struct {
	UserID   uuid.UUID
	FullName string
}

// BootstrapInput is the first-admin bootstrap: register the account, then make it
// an admin.
type BootstrapInput struct {
	Register RegisterInput
}

// RegisterWorkflowID names one registration request. The user id is generated per
// request, so a retry of the same request attaches to the run in flight.
func RegisterWorkflowID(userID uuid.UUID) string { return "register-" + userID.String() }

// RoleChangeWorkflowID names one role-change request; requestKey is a fresh uuid
// per request (an admin may change the same user's role again and again).
func RoleChangeWorkflowID(targetID uuid.UUID, requestKey string) string {
	return "role-" + targetID.String() + "-" + requestKey
}

// ProfileWorkflowID names one profile-update request.
func ProfileWorkflowID(userID uuid.UUID, requestKey string) string {
	return "profile-" + userID.String() + "-" + requestKey
}

// BootstrapWorkflowID names the bootstrap of one admin account.
func BootstrapWorkflowID(userID uuid.UUID) string { return "bootstrap-admin-" + userID.String() }

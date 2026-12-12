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
	"github.com/google/uuid"
)

// Workflow and activity names, registered explicitly rather than by Go name.
const (
	ActivateWorkflowName       = "ActivateUserWorkflow"
	RoleChangeWorkflowName     = "ChangeRoleWorkflow"
	ProfileWorkflowName        = "UpdateProfileWorkflow"
	BootstrapAdminWorkflowName = "BootstrapAdminWorkflow"

	ActivityActivateUser      = "ActivateUser"
	ActivityChangeRole        = "ChangeRole"
	ActivityUpdateProfile     = "UpdateProfile"
	ActivitySetSessionVersion = "SetTokenVersion"
)

// ActivateInput is the whole input of the registration workflow: the id of a user
// the API has already saved as pending. Nothing personal travels through Temporal:
// the email and the password hash stay in Postgres (ADR-0038). The activity reads
// what it needs from the row.
type ActivateInput struct {
	UserID uuid.UUID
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

// BootstrapInput is the first-admin bootstrap: the user is already saved (pending,
// email verified); the workflow activates it, then makes it an admin.
type BootstrapInput struct {
	UserID uuid.UUID
}

// ActivateWorkflowID names the activation of one pending user. The API and the
// sweeper both start it under this id, so starting it twice attaches to the run in
// flight instead of running twice.
func ActivateWorkflowID(userID uuid.UUID) string { return "activate-" + userID.String() }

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

// Package identityflow is what the identity service's request-driven workflows'
// two sides share: activation (the emailed link was clicked), role and status
// changes, and the first-admin bootstrap (redesign of 2026-12-17; sequence doc,
// flows 1, 3, 5). identity-api starts them and serves their steps on its
// internal API, the orchestrator runs them (ADR-0039). Each is the shape
// libs/eventflow describes: a database step (one transaction, returns the event
// it produced), then a detached publish of that event.
//
// Like courseflow, the workflows call their activities BY NAME; this package
// imports no database or service code (imports_test.go enforces it). Names and the JSON shape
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
	BootstrapAdminWorkflowName = "BootstrapAdminWorkflow"
	// CourseStepsWorkflowName is the course side of a role change, run by the
	// orchestrator; audit-api starts it again when an admin replays a parked
	// one.
	CourseStepsWorkflowName = "RoleChangeCourseStepsWorkflow"

	ActivityActivateUser = "ActivateUser"
	ActivityChangeRole   = "ChangeRole"
)

// ActivateInput is the whole input of the registration workflow: the id of a user
// the API has already saved as pending. Nothing personal travels through Temporal:
// the email and the password hash stay in Postgres (ADR-0038). The activity reads
// what it needs from the row.
type ActivateInput struct {
	UserID uuid.UUID
}

// RoleChangeInput is a role and status change by an admin (or by the bootstrap,
// with no actor). ActorID is the admin who asked, set by identity-api from the
// caller; the ChangeRole step, the deciding step, re-reads that admin's
// authorization entry. uuid.Nil (the bootstrap) may only make the first active
// admin.
type RoleChangeInput struct {
	ActorID      uuid.UUID
	TargetUserID uuid.UUID
	Role         string
	Status       string
}

// RoleChanged is ChangeRole's result. Changed is false when the user already had
// that role and status (nothing was written, no event). The previous role and the
// new status let the workflow decide what follows: a student who is suspended or
// deleted has their seats freed, an instructor has their live courses archived.
type RoleChanged struct {
	Changed        bool
	PreviousRole   string
	PreviousStatus string
	Role           string
	Status         string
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

// RoleChangeWorkflowID names one role-change request (role-change-REQUESTID):
// requestID is a fresh id per request, since an admin may change the same user's
// role again and again, and every request is its own operation.
func RoleChangeWorkflowID(requestID string) string { return "role-change-" + requestID }

// RoleChangeMemoTarget is the memo key of a role-change run that holds the
// target user's id: the status read (GET /admin/users/{id}/role-changes/{requestId})
// answers only for the user the request named, so an id of another kind of run
// (or another user's request) is a 404. An id only, never personal data.
const RoleChangeMemoTarget = "target_user_id"

// CourseStepsWorkflowID names the course side of a user's role changes: one
// per user, so a later change (or a replay) reaches the running one.
func CourseStepsWorkflowID(userID uuid.UUID) string { return "role-change-courses-" + userID.String() }

// BootstrapWorkflowID names the bootstrap of one admin account.
func BootstrapWorkflowID(userID uuid.UUID) string { return "bootstrap-admin-" + userID.String() }

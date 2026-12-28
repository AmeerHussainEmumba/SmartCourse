package v1

import "github.com/google/uuid"

// UserResponse is GET /me and one row of GET /admin/users.
type UserResponse struct {
	ID       uuid.UUID `json:"id"`
	Email    string    `json:"email"`
	FullName string    `json:"full_name"`
	Role     string    `json:"role"`
	Status   string    `json:"status"`
}

// UserListResponse is GET /admin/users: a keyset page.
type UserListResponse struct {
	Items      []UserResponse `json:"items"`
	NextCursor string         `json:"next_cursor,omitempty"`
}

// ChangeRoleRequest is PATCH /admin/users/{id}/role.
type ChangeRoleRequest struct {
	Role   string `json:"role" binding:"required,oneof=student instructor admin"`
	Status string `json:"status" binding:"required,oneof=active suspended deleted"`
}

// RoleChangeAcceptedResponse is the 202 of PATCH /admin/users/{id}/role when
// it started a role change (status pending). Location:
// GET /admin/users/{id}/role-changes/{request_id}.
type RoleChangeAcceptedResponse struct {
	UserID    uuid.UUID `json:"user_id"`
	RequestID uuid.UUID `json:"request_id"`
	Status    string    `json:"status"`
}

// RoleChangeStatusResponse is GET /admin/users/{id}/role-changes/{requestId},
// the status read of a role change. Status is pending, completed (Role and
// UserStatus are the user's now), rejected (Reason is the error code, such as
// not_authorized or last_admin) or failed (workflow_failed; Role and UserStatus
// are the user's now, since the workflow may have failed after its change
// committed).
type RoleChangeStatusResponse struct {
	UserID     uuid.UUID `json:"user_id"`
	RequestID  uuid.UUID `json:"request_id"`
	Status     string    `json:"status"`
	Reason     string    `json:"reason,omitempty"`
	Message    string    `json:"message,omitempty"`
	Role       string    `json:"role,omitempty"`
	UserStatus string    `json:"user_status,omitempty"`
}

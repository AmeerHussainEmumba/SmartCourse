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

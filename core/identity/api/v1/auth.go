// Package v1 holds identity's request and response bodies. They are explicit
// structs with validation tags; a domain type is never bound or returned.
package v1

import "time"

// RegisterRequest is POST /auth/register: the email only.
type RegisterRequest struct {
	Email string `json:"email" binding:"required,email,max=254"`
}

// ResendRequest is POST /auth/verify-email/resend.
type ResendRequest struct {
	Email string `json:"email" binding:"required,email,max=254"`
}

// VerifyRequest is POST /auth/verify-email/confirm: the token from the emailed
// link, and the password and name the user types.
type VerifyRequest struct {
	Token    string `json:"token" binding:"required,max=256"`
	Password string `json:"password" binding:"required,min=8,max=128"`
	FullName string `json:"full_name" binding:"required,min=1,max=200"`
}

// LoginRequest is POST /auth/login.
type LoginRequest struct {
	Email    string `json:"email" binding:"required,email,max=254"`
	Password string `json:"password" binding:"required,max=128"`
}

// RefreshRequest is POST /auth/refresh.
type RefreshRequest struct {
	RefreshToken string `json:"refresh_token" binding:"required,max=512"`
}

// ResetRequest is POST /auth/password-reset/request.
type ResetRequest struct {
	Email string `json:"email" binding:"required,email,max=254"`
}

// ResetConfirmRequest is POST /auth/password-reset/confirm.
type ResetConfirmRequest struct {
	Token       string `json:"token" binding:"required,max=256"`
	NewPassword string `json:"new_password" binding:"required,min=8,max=128"`
}

// TokensResponse is the answer of login and refresh.
type TokensResponse struct {
	AccessToken      string    `json:"access_token"`
	TokenType        string    `json:"token_type"`
	AccessExpiresAt  time.Time `json:"access_expires_at"`
	RefreshToken     string    `json:"refresh_token"`
	RefreshExpiresAt time.Time `json:"refresh_expires_at"`
}

// MessageResponse is an answer with only a message (the same for every email).
type MessageResponse struct {
	Message string `json:"message"`
}

// ActivationResponse is the 202 of POST /auth/verify-email/confirm: status
// activating. The client logs in to learn the outcome (401 until the
// activation commits).
type ActivationResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
}

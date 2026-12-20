// Package mappers turns identity's domain types into response bodies.
package mappers

import (
	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/identity/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	sessionsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/session"
)

// User maps a user.
func User(u domain.User) apiv1.UserResponse {
	return apiv1.UserResponse{ID: u.ID, Email: u.Email, FullName: u.Name(), Role: string(u.Role), Status: string(u.Status)}
}

// authScheme is the HTTP authentication scheme the access token is sent with.
const authScheme = "Bearer"

// Tokens maps a token pair.
func Tokens(t sessionsvc.Tokens) apiv1.TokensResponse {
	return apiv1.TokensResponse{
		AccessToken: t.AccessToken, TokenType: authScheme, AccessExpiresAt: t.AccessExpiresAt,
		RefreshToken: t.RefreshToken, RefreshExpiresAt: t.RefreshExpiresAt,
	}
}

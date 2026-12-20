package mappers_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/mappers"
	sessionsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/session"
)

func TestUser_MapsTheRowAndAPendingUserHasNoName(t *testing.T) {
	id := uuid.New()
	name := "Ann Lee"
	got := mappers.User(domain.User{ID: id, Email: "a@b.c", FullName: &name, Role: domain.RoleInstructor, Status: domain.StatusActive})
	require.Equal(t, id, got.ID)
	require.Equal(t, "a@b.c", got.Email)
	require.Equal(t, "Ann Lee", got.FullName)
	require.Equal(t, "instructor", got.Role)
	require.Equal(t, "active", got.Status)

	pending := mappers.User(domain.User{ID: id, Email: "p@b.c", Status: domain.StatusPending})
	require.Empty(t, pending.FullName)
	require.Equal(t, "pending", pending.Status)
}

func TestTokens_AreBearerTokens(t *testing.T) {
	at, rt := time.Now().Add(time.Minute), time.Now().Add(time.Hour)
	got := mappers.Tokens(sessionsvc.Tokens{AccessToken: "a", AccessExpiresAt: at, RefreshToken: "r", RefreshExpiresAt: rt})
	require.Equal(t, "Bearer", got.TokenType)
	require.Equal(t, "a", got.AccessToken)
	require.Equal(t, "r", got.RefreshToken)
	require.Equal(t, at, got.AccessExpiresAt)
	require.Equal(t, rt, got.RefreshExpiresAt)
}

package user_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	userrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/user"
)

// A role the schema does not know is refused before any SQL is sent (the
// repository has no database here: reaching it would panic).
func TestSetRole_AnUnknownRoleIsRefusedBeforeTheDatabase(t *testing.T) {
	err := userrepo.New(nil).SetRole(context.Background(), uuid.New(), "owner")
	require.ErrorContains(t, err, `unknown role "owner"`)
}

package account

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// What this file checks: the account service's error mapping (same rules as
// the session service's): a domain refusal keeps its status, an unconfirmed
// Redis delete is the dedicated 503, a database failure is 503, and argon2
// load or cancellation is 503 while any other argon2 failure is 500.

func status(t *testing.T, err error) int {
	t.Helper()
	ae, ok := apperrors.As(err)
	require.True(t, ok, "an AppError: %v", err)
	return ae.HTTPStatus
}

func TestMapErr(t *testing.T) {
	require.NoError(t, mapErr(nil))
	require.Same(t, domain.ErrLinkExpired, mapErr(fmt.Errorf("tx: %w", domain.ErrLinkExpired)))
	require.Same(t, domain.ErrAuthStoreUnconfirmed, mapErr(fmt.Errorf("delete: %w", auth.ErrNotConfirmed)))
	require.Equal(t, http.StatusServiceUnavailable, status(t, mapErr(errors.New("connection reset"))))
}

func TestArgonErr(t *testing.T) {
	for _, err := range []error{auth.ErrArgonBusy, context.Canceled, context.DeadlineExceeded} {
		require.Equal(t, http.StatusServiceUnavailable, status(t, argonErr(err)), "%v", err)
	}
	require.Equal(t, http.StatusInternalServerError, status(t, argonErr(errors.New("bad parameters"))))
}

func TestNormalize(t *testing.T) {
	require.Equal(t, "ann@example.com", normalize("  Ann@Example.COM \t"))
}

package session

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// What this file checks: how the session service turns an internal failure
// into an answer. A domain refusal keeps its status; an unconfirmed Redis
// delete is the dedicated 503; anything else from the database is a 503
// (retry), and an argon2 failure is 503 only when it is load or a cancelled
// request, otherwise 500.

func status(t *testing.T, err error) int {
	t.Helper()
	ae, ok := apperrors.As(err)
	require.True(t, ok, "an AppError: %v", err)
	return ae.HTTPStatus
}

func TestTxErr(t *testing.T) {
	s := &Service{}
	require.NoError(t, s.txErr(nil))
	require.Same(t, domain.ErrRefreshInvalid, s.txErr(fmt.Errorf("wrapped: %w", domain.ErrRefreshInvalid)))
	require.Same(t, domain.ErrAuthStoreUnconfirmed, s.txErr(fmt.Errorf("delete: %w", auth.ErrNotConfirmed)))
	require.Equal(t, http.StatusServiceUnavailable, status(t, s.txErr(errors.New("connection reset"))))
}

func TestArgonErr(t *testing.T) {
	for _, err := range []error{auth.ErrArgonBusy, context.Canceled, fmt.Errorf("x: %w", context.DeadlineExceeded)} {
		require.Equal(t, http.StatusServiceUnavailable, status(t, argonErr(err)), "%v", err)
	}
	require.Equal(t, http.StatusInternalServerError, status(t, argonErr(errors.New("bad parameters"))))
}

// A refresh concurrency below one gets the default of 64 slots, and the
// dummy hash is built with the configured argon2 parameters (so an unknown
// address costs what a real check costs).
func TestNewService_Defaults(t *testing.T) {
	argon := config.Argon2Config{MemoryKiB: 8 * 1024, Iterations: 1, Parallelism: 1, SaltLength: 16, KeyLength: 32}
	s := NewService(nil, nil, nil, config.JWTConfig{}, config.SessionConfig{RefreshConcurrency: 0}, argon, nil)
	require.Equal(t, 64, cap(s.refresh))
	require.Contains(t, s.dummy, "m=8192,t=1,p=1")

	// The default sleep waits for the duration or the request, whichever ends first.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.sleep(ctx, 1<<62) // returns at once: ctx is done
}

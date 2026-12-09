package identity

import (
	"context"
	"errors"
	"fmt"

	"github.com/gin-gonic/gin/binding"
	"github.com/google/uuid"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identityflow"
)

// BootstrapAdminResult reports what BootstrapAdmin did. It never carries the
// password or its hash.
type BootstrapAdminResult struct {
	UserID  uuid.UUID
	Created bool // false: the email already had an account, nothing was changed
	Role    Role // the account's role (an existing account keeps its own)
}

// BootstrapAdmin creates the platform's first admin, for the identity-admin
// CLI (tools/seed and the E2E harness call it before they drive the HTTP API,
// because the API can only grant admin to an existing admin).
//
// It is idempotent: an account with this email that already exists is left
// exactly as it is (never promoted, never given a new password), because the
// caller proved nothing about it. Otherwise it does what a registration and an
// admin's role change do, as BootstrapAdminWorkflow: the user (password hashed
// with the configured Argon2 settings) and identity.user_registered, then the
// role change to admin with the token_version bump and
// identity.user_role_changed, then the Redis token version. The email is marked
// verified (no mail is sent: the operator vouches for the address). The password and email are validated by the registration
// rules (RegisterRequest's binding tags).
func (s *Service) BootstrapAdmin(ctx context.Context, email, password, fullName string) (*BootstrapAdminResult, error) {
	req := RegisterRequest{Email: email, Password: password, FullName: fullName}
	if err := binding.Validator.ValidateStruct(&req); err != nil {
		// The validator's message names the field and rule, never the value.
		return nil, fmt.Errorf("invalid admin credentials: %w", err)
	}

	if existing, err := s.repo.GetUserByEmail(ctx, req.Email); err == nil {
		return &BootstrapAdminResult{UserID: existing.ID, Role: existing.Role}, nil
	} else if !errors.Is(err, ErrNotFound) {
		return nil, apperrors.ErrInternal.Wrap(err)
	}

	hash, err := s.gate.Hash(ctx, s.argon, req.Password)
	if err != nil {
		return nil, argonErr(err)
	}
	userID := uuid.Must(uuid.NewV7())
	_, err = s.runner.Run(ctx, identityflow.BootstrapAdminWorkflowName, identityflow.BootstrapWorkflowID(userID), identityflow.BootstrapInput{
		Register: identityflow.RegisterInput{UserID: userID, Email: req.Email, PasswordHash: hash, FullName: req.FullName, EmailVerified: true},
	})
	if isRejection(err, errEmailTaken) {
		// Lost a race with another run: the account exists now.
		if existing, gerr := s.repo.GetUserByEmail(ctx, req.Email); gerr == nil {
			return &BootstrapAdminResult{UserID: existing.ID, Role: existing.Role}, nil
		}
	}
	if err != nil {
		return nil, err
	}
	return &BootstrapAdminResult{UserID: userID, Created: true, Role: RoleAdmin}, nil
}

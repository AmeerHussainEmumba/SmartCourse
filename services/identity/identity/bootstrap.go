package identity

import (
	"context"
	"errors"
	"fmt"
	"gorm.io/gorm"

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
// caller proved nothing about it. The one exception is an account this command
// itself saved and did not finish (pending, email verified: a public registration
// never has a verified email): running the command again resumes its workflow.
// Otherwise it saves the user as pending (password hashed with the configured
// Argon2 settings, email marked verified: the operator vouches for the address, so
// no mail is sent) and runs BootstrapAdminWorkflow with the user id alone: it
// activates the user (identity.user_registered), then makes it an admin with the
// token_version bump (identity.user_role_changed) and the Redis token version.
// The password and email are validated by the registration rules
// (RegisterRequest's binding tags).
func (s *Service) BootstrapAdmin(ctx context.Context, email, password, fullName string) (*BootstrapAdminResult, error) {
	req := RegisterRequest{Email: email, Password: password, FullName: fullName}
	if err := binding.Validator.ValidateStruct(&req); err != nil {
		// The validator's message names the field and rule, never the value.
		return nil, fmt.Errorf("invalid admin credentials: %w", err)
	}

	// One bootstrap per email at a time: a second run waits, then finds the admin
	// the first one finished (or resumes what it left half done), so exactly one
	// run ever reports Created and the flow of one user is never started twice
	// concurrently from this command.
	var res *BootstrapAdminResult
	err := s.repo.DB().WithContext(ctx).Connection(func(conn *gorm.DB) error {
		const lock = `SELECT pg_advisory_lock(hashtext(?))`
		if err := conn.Exec(lock, "identity.bootstrap:"+req.Email).Error; err != nil {
			return err
		}
		defer conn.Exec(`SELECT pg_advisory_unlock(hashtext(?))`, "identity.bootstrap:"+req.Email)
		var rerr error
		res, rerr = s.bootstrapAdmin(ctx, req)
		return rerr
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// bootstrapAdmin is BootstrapAdmin after validation, run under the per-email lock.
func (s *Service) bootstrapAdmin(ctx context.Context, req RegisterRequest) (*BootstrapAdminResult, error) {
	if existing, err := s.repo.GetUserByEmail(ctx, req.Email); err == nil {
		if existing.Status == StatusPending && existing.EmailVerifiedAt != nil {
			// Saved by an earlier run that did not finish: finish it (the workflow id
			// names the user, so a run still in flight is attached to).
			if _, rerr := s.runner.Run(ctx, identityflow.BootstrapAdminWorkflowName, identityflow.BootstrapWorkflowID(existing.ID), identityflow.BootstrapInput{UserID: existing.ID}); rerr != nil {
				return nil, rerr
			}
			return &BootstrapAdminResult{UserID: existing.ID, Created: true, Role: RoleAdmin}, nil
		}
		return &BootstrapAdminResult{UserID: existing.ID, Role: existing.Role}, nil
	} else if !errors.Is(err, ErrNotFound) {
		return nil, apperrors.ErrInternal.Wrap(err)
	}

	// Saved pending with its email already verified (the operator vouches for the
	// address); the workflow gets the user id alone.
	user, _, err := s.createPendingUser(ctx, req, true)
	if errors.Is(err, errEmailTaken) {
		// Lost a race with another run: the account exists now.
		if existing, gerr := s.repo.GetUserByEmail(ctx, req.Email); gerr == nil {
			return &BootstrapAdminResult{UserID: existing.ID, Role: existing.Role}, nil
		}
	}
	if err != nil {
		return nil, err
	}
	userID := user.ID
	_, err = s.runner.Run(ctx, identityflow.BootstrapAdminWorkflowName, identityflow.BootstrapWorkflowID(userID), identityflow.BootstrapInput{UserID: userID})
	if err != nil {
		return nil, err
	}
	return &BootstrapAdminResult{UserID: userID, Created: true, Role: RoleAdmin}, nil
}

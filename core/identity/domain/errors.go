package domain

import (
	"net/http"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// The refusals identity answers with. Answers that could reveal whether an
// email exists are never errors: they are the same 202 for every address.
var (
	ErrInvalidCredentials   = apperrors.New(http.StatusUnauthorized, "invalid_credentials", "Invalid email or password.")
	ErrLinkInvalid          = apperrors.New(http.StatusBadRequest, "link_invalid", "This link is invalid or was already used.")
	ErrLinkExpired          = apperrors.New(http.StatusGone, "link_expired", "This link has expired. Sign up again or ask for a new link.")
	ErrRefreshInvalid       = apperrors.New(http.StatusUnauthorized, "refresh_invalid", "Please sign in again.")
	ErrLastAdmin            = apperrors.New(http.StatusConflict, "last_admin", "This change would leave the platform without an active admin.")
	ErrUnknownRole          = apperrors.New(http.StatusBadRequest, "unknown_role", "Unknown role.")
	ErrUserNotFound         = apperrors.New(http.StatusNotFound, "not_found", "User not found.")
	ErrNotPending           = apperrors.New(http.StatusConflict, "not_pending", "This account is not waiting for activation.")
	ErrNotAuthorized        = apperrors.New(http.StatusConflict, "not_authorized", "You may no longer do this.")
	ErrEmailTaken           = apperrors.New(http.StatusConflict, "email_taken", "Another account now uses this email.")
	ErrRefreshBusy          = apperrors.New(http.StatusServiceUnavailable, "refresh_busy", "Too many refreshes at once. Try again shortly.")
	ErrAuthStoreUnconfirmed = apperrors.New(http.StatusServiceUnavailable, "temporarily_unavailable", "This action is temporarily unavailable. Please try again shortly.")
)

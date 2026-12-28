// Package auth holds the HTTP handlers of /auth: signup, the verification link,
// login, refresh, logout and password reset.
package auth

import (
	"net/http"

	"github.com/gin-gonic/gin"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/identity/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/mappers"
	accountsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/account"
	sessionsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/session"
	libauth "github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// The answers that must not tell whether an address exists.
const (
	msgSignup = "If this address can be registered, a link to finish signing up has been sent. It is valid for 1 day."
	msgResend = "If this address is waiting for activation, a new link has been sent."
	msgReset  = "If this address has an account, a link to reset the password has been sent."
)

// Handler serves /auth.
type Handler struct {
	accounts *accountsvc.Service
	sessions *sessionsvc.Service
}

// NewHandler returns the /auth handlers.
func NewHandler(accounts *accountsvc.Service, sessions *sessionsvc.Service) *Handler {
	return &Handler{accounts: accounts, sessions: sessions}
}

func (h *Handler) Register(c *gin.Context) {
	var req apiv1.RegisterRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	if err := h.accounts.Register(c.Request.Context(), req.Email); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusAccepted, apiv1.MessageResponse{Message: msgSignup})
}

func (h *Handler) Resend(c *gin.Context) {
	var req apiv1.ResendRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	if err := h.accounts.Resend(c.Request.Context(), req.Email); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusAccepted, apiv1.MessageResponse{Message: msgResend})
}

func (h *Handler) Verify(c *gin.Context) {
	var req apiv1.VerifyRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	if err := h.accounts.Verify(c.Request.Context(), req.Token, req.Password, req.FullName); err != nil {
		httpx.Fail(c, err)
		return
	}
	// 202 at once (owner decision 2026-12-28). The status read is login (kept
	// as it is): 401 until the activation commits, then a session. Login is a
	// POST, so there is no Location.
	httpx.Accepted(c, "", apiv1.ActivationResponse{Status: "activating", Message: msgActivating})
}

const msgActivating = "Your account is being activated. Log in to continue; if login fails, try again in a few seconds."

func (h *Handler) Login(c *gin.Context) {
	var req apiv1.LoginRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	t, err := h.sessions.Login(c.Request.Context(), req.Email, req.Password, c.ClientIP())
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Tokens(t))
}

func (h *Handler) Refresh(c *gin.Context) {
	var req apiv1.RefreshRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	t, err := h.sessions.Refresh(c.Request.Context(), req.RefreshToken)
	if err != nil {
		if ae, ok := apperrors.As(err); ok && ae.HTTPStatus == http.StatusServiceUnavailable {
			c.Header("Retry-After", "2")
		}
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Tokens(t))
}

func (h *Handler) Logout(c *gin.Context) {
	id, ok := libauth.FromContext(c.Request.Context())
	if !ok {
		httpx.Fail(c, apperrors.ErrUnauthorized)
		return
	}
	if err := h.sessions.Logout(c.Request.Context(), id.UserID, id.SessionID); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *Handler) RequestReset(c *gin.Context) {
	var req apiv1.ResetRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	if err := h.accounts.RequestReset(c.Request.Context(), req.Email); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusAccepted, apiv1.MessageResponse{Message: msgReset})
}

func (h *Handler) ConfirmReset(c *gin.Context) {
	var req apiv1.ResetConfirmRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	if err := h.accounts.ConfirmReset(c.Request.Context(), req.Token, req.NewPassword); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

// Package auth mounts /auth.
package auth

import (
	"github.com/gin-gonic/gin"

	authhandler "github.com/AmeerHussainEmumba/SmartCourse/core/identity/handlers/v1/auth"
	libauth "github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/ratelimit"
)

// RegisterRoutes mounts /auth on r. The per-address limits sit on top of the
// services' own per-account limits: they guard against different attack shapes.
// Endpoints that send mail are tight; the confirm tokens are 256-bit, so their
// limits only bound abuse volume.
func RegisterRoutes(r *gin.RouterGroup, h *authhandler.Handler, authn *libauth.Authenticator, limiter *ratelimit.Limiter) {
	g := r.Group("/auth")
	g.POST("/register", limiter.Middleware("register", ratelimit.PerMinute(5)), h.Register)
	g.POST("/verify-email/resend", limiter.Middleware("verify-resend", ratelimit.PerMinute(5)), h.Resend)
	g.POST("/verify-email/confirm", limiter.Middleware("verify-confirm", ratelimit.PerMinute(30)), h.Verify)
	g.POST("/login", limiter.Middleware("login", ratelimit.PerMinute(20)), h.Login)
	g.POST("/refresh", limiter.Middleware("refresh", ratelimit.PerMinute(60)), h.Refresh)
	g.POST("/logout", authn.Require(), h.Logout)
	g.POST("/password-reset/request", limiter.Middleware("pwreset-request", ratelimit.PerMinute(5)), h.RequestReset)
	g.POST("/password-reset/confirm", limiter.Middleware("pwreset-confirm", ratelimit.PerMinute(30)), h.ConfirmReset)
}

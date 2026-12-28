// Package user mounts /me and /admin/users.
package user

import (
	"github.com/gin-gonic/gin"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	userhandler "github.com/AmeerHussainEmumba/SmartCourse/core/identity/handlers/v1/user"
	libauth "github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/ratelimit"
)

// RegisterRoutes mounts /me (any signed-in user) and /admin/users (admins; role
// changes are rate-limited per admin, after authentication, so the limit key is
// the admin, not an address).
func RegisterRoutes(r *gin.RouterGroup, h *userhandler.Handler, authn *libauth.Authenticator, limiter *ratelimit.Limiter) {
	r.GET("/me", authn.Require(), h.Me)
	admin := r.Group("/admin/users", authn.Require(), libauth.RequireRole(string(domain.RoleAdmin)))
	admin.GET("", h.List)
	perAdmin := limiter.MiddlewareBy("role-change", ratelimit.PerMinute(30), func(c *gin.Context) string {
		id, _ := libauth.FromContext(c.Request.Context())
		return id.UserID.String()
	})
	admin.PATCH("/:id/role", perAdmin, h.ChangeRole)
	admin.GET("/:id/role-changes/:requestId", h.RoleChangeStatus)
}

// Package stats mounts the dashboard routes.
package stats

import (
	"github.com/gin-gonic/gin"

	statshandler "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/handlers/v1/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
)

// RegisterRoutes mounts /analytics: every route needs a signed-in caller; a
// course's figures are the owner's or an admin's, the issues an admin's.
func RegisterRoutes(r *gin.RouterGroup, h *statshandler.Handler, authn *auth.Authenticator) {
	g := r.Group("/analytics", authn.Require())
	g.GET("/platform", h.Platform)
	g.GET("/popular-courses", h.Popular)
	g.GET("/courses/:id", h.Course)
	g.GET("/courses/:id/daily-enrollments", h.Daily)
	g.GET("/issues", auth.RequireRole("admin"), h.Issues)
}

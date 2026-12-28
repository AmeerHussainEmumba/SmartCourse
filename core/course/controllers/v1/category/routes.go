// Package category mounts /categories and /admin/categories.
package category

import (
	"github.com/gin-gonic/gin"

	categoryhandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/category"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
)

// RegisterRoutes mounts the public list and the admin changes.
func RegisterRoutes(r *gin.RouterGroup, h *categoryhandler.Handler, authn *auth.Authenticator) {
	r.GET("/categories", h.List)
	admin := r.Group("/admin/categories", authn.Require(), auth.RequireRole("admin"))
	admin.POST("", h.Create)
	admin.DELETE("/:id", h.Delete)
	admin.GET("/:id", h.Status)
}

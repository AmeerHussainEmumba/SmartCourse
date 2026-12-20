// Package certificate mounts the certificate routes.
package certificate

import (
	"github.com/gin-gonic/gin"

	certificatehandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
)

// RegisterRoutes mounts the student's certificates and the public
// verification; verifyMW (the per-IP limit) runs on the latter.
func RegisterRoutes(r *gin.RouterGroup, h *certificatehandler.Handler, authn *auth.Authenticator, verifyMW ...gin.HandlerFunc) {
	student := r.Group("/certificates", authn.Require(), auth.RequireRole("student"))
	student.GET("", h.List)
	student.GET("/:id", h.Get)
	r.GET("/certificates/verify/:code", append(append([]gin.HandlerFunc{}, verifyMW...), h.Verify)...)
}

// Package enrollment mounts the enrollment routes and the instructor's
// removal of a student.
package enrollment

import (
	"github.com/gin-gonic/gin"

	enrollmenthandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
)

// RegisterRoutes mounts the routes.
func RegisterRoutes(r *gin.RouterGroup, h *enrollmenthandler.Handler, authn *auth.Authenticator) {
	student := r.Group("", authn.Require(), auth.RequireRole("student"))
	student.POST("/enrollments", h.Enroll)
	student.GET("/enrollments", h.List)
	student.GET("/enrollments/:id", h.Get)
	student.POST("/enrollments/:id/withdraw", h.Withdraw)
	student.GET("/enrollments/:id/progress", h.Progress)
	student.POST("/enrollments/:id/lessons/:lessonKey/complete", h.CompleteLesson)

	r.DELETE("/courses/:id/students/:studentId", authn.Require(), auth.RequireRole("instructor"), h.Remove)
	r.GET("/courses/:id/students/:studentId", authn.Require(), auth.RequireRole("instructor"), h.Student)
}

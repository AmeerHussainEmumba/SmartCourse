package enrollment

import (
	"github.com/gin-gonic/gin"

	enrollmenthandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/enrollment"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// postMW runs after authentication on POST /enrollments (the Idempotency-Key
// middleware, RFC §8.1 step 2); withdraw is idempotent by construction.
func RegisterRoutes(r *gin.RouterGroup, svc *enrollmentsvc.Service, jwtCfg config.JWTConfig, postMW ...gin.HandlerFunc) {
	h := enrollmenthandler.NewHandler(svc)

	g := r.Group("/enrollments")
	g.Use(auth.RequireAuth(jwtCfg))
	// Students only: an instructor or admin is refused here (403), before the
	// Idempotency-Key middleware stores anything. The instructor of the course is
	// refused again in DoEnroll, which can see the course. GET and DELETE stay as
	// they are: both act on the caller's own enrollments (ownership is checked in
	// the service), so a role check would add nothing.
	g.POST("", append(append([]gin.HandlerFunc{auth.RequireRole("student")}, postMW...), h.Enroll)...)
	g.GET("", h.ListMine)
	g.GET("/:id", h.GetByID)
	g.DELETE("/:id", h.Withdraw)
}

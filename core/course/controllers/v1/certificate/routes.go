package certificate

import (
	"github.com/gin-gonic/gin"

	certificatehandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/certificate"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// publicMW runs before GET /certificates/verify/{code}, the one route that
// needs no token. The caller passes a rate limiter (it holds the Redis
// client), as the identity module's public routes do.
func RegisterRoutes(r *gin.RouterGroup, svc *certificatesvc.Service, jwtCfg config.JWTConfig, publicMW ...gin.HandlerFunc) {
	h := certificatehandler.NewHandler(svc)
	requireAuth := auth.RequireAuth(jwtCfg)

	g := r.Group("/certificates")
	g.GET("", requireAuth, h.ListMine)
	g.GET("/:id", requireAuth, h.GetByID)
	g.GET("/verify/:code", append(append([]gin.HandlerFunc{}, publicMW...), h.Verify)...)
}

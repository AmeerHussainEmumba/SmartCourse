package progress

import (
	"github.com/gin-gonic/gin"

	progresshandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/progress"
	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

func RegisterRoutes(r *gin.RouterGroup, svc *progresssvc.Service, jwtCfg config.JWTConfig) {
	h := progresshandler.NewHandler(svc)

	g := r.Group("/enrollments/:id")
	g.Use(auth.RequireAuth(jwtCfg))
	g.GET("/progress", h.GetProgress)
	g.PUT("/lessons/:lessonKey/complete", h.MarkComplete)
}

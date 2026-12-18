// Package course mounts the catalogue and course authoring routes.
package course

import (
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	cataloguehandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/catalogue"
	coursehandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
)

// RegisterRoutes mounts the public catalogue and the instructor's authoring
// routes. postMW (the Idempotency-Key middleware) runs on POST /courses.
//
// Every route under /courses/<param> uses the wildcard name :id (gin panics at
// start-up when two routes at one depth name it differently). GET /courses/:id
// is shared: a UUID from a signed-in owner or admin is the owner's view,
// anything else is the public outline of that slug (slugs never parse as
// UUIDs).
func RegisterRoutes(r *gin.RouterGroup, catalogue *cataloguehandler.Handler, h *coursehandler.Handler, authn *auth.Authenticator, postMW ...gin.HandlerFunc) {
	r.GET("/courses", catalogue.List)
	r.GET("/courses/search", catalogue.Search)
	r.GET("/courses/:id", authn.Optional(), func(c *gin.Context) {
		if id, err := uuid.Parse(c.Param("id")); err == nil {
			if who, ok := auth.FromContext(c.Request.Context()); ok && (who.Role == "instructor" || who.Role == "admin") {
				h.View(c, id)
				return
			}
		}
		catalogue.Detail(c)
	})

	instructor := []gin.HandlerFunc{authn.Require(), auth.RequireRole("instructor")}
	courses := r.Group("/courses", instructor...)
	courses.POST("", append(append([]gin.HandlerFunc{}, postMW...), h.Create)...)
	courses.PATCH("/:id", h.UpdateSettings)
	courses.POST("/:id/draft", h.CreateDraft)
	courses.PATCH("/:id/draft", h.UpdateDraft)
	courses.POST("/:id/modules", h.AddModule)
	courses.POST("/:id/prerequisites", h.AddPrerequisite)
	courses.DELETE("/:id/prerequisites/:prerequisiteId", h.RemovePrerequisite)
	courses.GET("/:id/students", h.Students)
	courses.GET("/:id/draft/changes", h.Changes)
	courses.POST("/:id/publish", h.Publish)
	courses.GET("/:id/publish-status", h.PublishStatus)
	courses.PUT("/:id/enrollment", h.SetEnrollment)
	courses.POST("/:id/archive", h.Archive)
	courses.POST("/:id/unarchive", h.Unarchive)
	courses.DELETE("/:id", h.Delete)

	modules := r.Group("/modules", instructor...)
	modules.PATCH("/:id", h.UpdateModule)
	modules.DELETE("/:id", h.DeleteModule)
	modules.POST("/:id/lessons", h.AddLesson)

	lessons := r.Group("/lessons", instructor...)
	lessons.PATCH("/:id", h.UpdateLesson)
	lessons.DELETE("/:id", h.DeleteLesson)

	r.POST("/assets/upload-url", append(instructor, h.UploadURL)...)
}

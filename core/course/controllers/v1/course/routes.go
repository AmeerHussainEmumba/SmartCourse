package course

import (
	"github.com/gin-gonic/gin"

	coursehandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	identityauth "github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
)

// postMW runs after authentication on the non-idempotent POST routes only
// (create course, add module/lesson, new draft, publish, archive, upload URL); wire.go
// passes the Idempotency-Key middleware here (RFC §15.1). PATCH and DELETE are
// idempotent by construction and are left alone.
func RegisterRoutes(r *gin.RouterGroup, svc *coursesvc.Service, authn *identityauth.Authenticator, postMW ...gin.HandlerFunc) {
	h := coursehandler.NewHandler(svc)
	post := func(fn gin.HandlerFunc) []gin.HandlerFunc {
		return append(append([]gin.HandlerFunc{}, postMW...), fn)
	}

	// Discovery — public. /courses/search is registered before /courses/:slug
	// so gin's router doesn't treat "search" as a slug value — RFC §7.4's
	// IndexSearch read side, pulled forward from M3 per ADR-0025.
	r.GET("/courses", h.ListCatalogue)
	r.GET("/courses/search", h.SearchCourses)
	r.GET("/courses/:slug", h.GetDetail)

	// Authoring — instructor-owned, ownership itself checked in service.go.
	instructor := r.Group("/courses")
	// The authenticator reads the role from the auth Redis on every request: a
	// demoted or suspended instructor is refused on the next call.
	instructor.Use(authn.Require(), identityauth.RequireRole("instructor"))
	instructor.POST("", post(h.CreateCourse)...)
	instructor.PATCH("/:id", h.UpdateDraft)
	instructor.POST("/:id/modules", post(h.AddModule)...)
	instructor.POST("/:id/draft", post(h.CreateDraft)...)
	instructor.POST("/:id/publish", post(h.Publish)...)
	// :slug, not :id: gin's router (httprouter-based) panics at startup if
	// two routes for the same HTTP method share a path depth with
	// different wildcard names — this GET route and the public
	// `GET /courses/:slug` above both sit at /courses/<param>[...], so
	// they must agree on the placeholder name even though this one holds
	// a course ID, not a slug. The URL contract (RFC §7.5) is unaffected;
	// this is purely gin's internal routing requirement. Caught by
	// actually starting course-api against the real router, not by
	// inspection — see ADR-0025.
	instructor.GET("/:slug/publish-status", h.PublishStatus)
	instructor.POST("/:id/archive", post(h.ArchiveCourse)...)

	modules := r.Group("/modules")
	modules.Use(authn.Require(), identityauth.RequireRole("instructor"))
	modules.POST("/:id/lessons", post(h.AddLesson)...)
	modules.PATCH("/:id", h.UpdateModule)
	modules.DELETE("/:id", h.DeleteModule)

	// Asset upload (RFC §7.4, §11.7): instructors only; ownership of the course
	// named in the body is checked in service.go. Admins have no instructor
	// write access, so RequireRole("instructor") excludes them.
	assets := r.Group("/assets")
	assets.Use(authn.Require(), identityauth.RequireRole("instructor"))
	assets.POST("/upload-url", post(h.CreateUploadURL)...)

	lessons := r.Group("/lessons")
	lessons.Use(authn.Require(), identityauth.RequireRole("instructor"))
	lessons.PATCH("/:id", h.UpdateLesson)
	lessons.DELETE("/:id", h.DeleteLesson)
}

// HTTP — DTO binding, validation, status codes (RFC §4.3).
package enrollment

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

type Handler struct{ svc *Service }

// postMW runs after authentication on POST /enrollments (the Idempotency-Key
// middleware, RFC §8.1 step 2); withdraw is idempotent by construction.
func RegisterRoutes(r *gin.RouterGroup, svc *Service, jwtCfg config.JWTConfig, postMW ...gin.HandlerFunc) {
	h := &Handler{svc: svc}

	g := r.Group("/enrollments")
	g.Use(auth.RequireAuth(jwtCfg))
	// Students only: an instructor or admin is refused here (403), before the
	// Idempotency-Key middleware stores anything. The instructor of the course is
	// refused again in DoEnroll, which can see the course. GET and DELETE stay as
	// they are: both act on the caller's own enrollments (ownership is checked in
	// the service), so a role check would add nothing.
	g.POST("", append(append([]gin.HandlerFunc{auth.RequireRole("student")}, postMW...), h.enroll)...)
	g.GET("", h.listMine)
	g.GET("/:id", h.getByID)
	g.DELETE("/:id", h.withdraw)
}

// enroll accepts the request (ADR-0038): 202 with the id to poll, never the
// enrollment itself. Refusals the API can see on its own (404, 403, 409) are
// answered here; the seat limit and the prerequisites are decided by the workflow
// and show up in GET /enrollments/{id}.
func (h *Handler) enroll(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	var req EnrollRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	courseID, err := uuid.Parse(req.CourseID)
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	acc, err := h.svc.StartEnroll(c.Request.Context(), id.UserID, courseID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Header("Location", c.Request.URL.Path+"/"+acc.ID.String())
	c.JSON(http.StatusAccepted, EnrollmentResponse{ID: acc.ID.String(), CourseID: acc.CourseID.String(), Status: string(StatusPending)})
}

func (h *Handler) withdraw(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	enrollmentID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	if err := h.svc.Withdraw(c.Request.Context(), id.UserID, enrollmentID); err != nil {
		httpx.Fail(c, err)
		return
	}
	// Accepted (ADR-0038): the workflow frees the seat in the background; the
	// client reads the enrollment (Location) until its status is withdrawn.
	c.Header("Location", c.Request.URL.Path)
	c.JSON(http.StatusAccepted, gin.H{"id": enrollmentID.String()})
}

func (h *Handler) getByID(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	enrollmentID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	resp, err := h.svc.Status(c.Request.Context(), id.UserID, enrollmentID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *Handler) listMine(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	list, err := h.svc.ListMine(c.Request.Context(), id.UserID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	resp := make([]EnrollmentResponse, 0, len(list))
	for i := range list {
		resp = append(resp, toEnrollmentResponse(&list[i]))
	}
	c.JSON(http.StatusOK, gin.H{"items": resp})
}

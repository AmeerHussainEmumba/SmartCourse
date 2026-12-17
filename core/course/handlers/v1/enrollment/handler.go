package enrollment

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

type Handler struct{ svc *enrollmentsvc.Service }

// NewHandler builds the HTTP handlers over svc.
func NewHandler(svc *enrollmentsvc.Service) *Handler { return &Handler{svc: svc} }

// enroll accepts the request (ADR-0038): 202 with the id to poll, never the
// enrollment itself. Refusals the API can see on its own (404, 403, 409) are
// answered here; the seat limit and the prerequisites are decided by the workflow
// and show up in GET /enrollments/{id}.
func (h *Handler) Enroll(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	var req apiv1.EnrollRequest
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
	c.JSON(http.StatusAccepted, apiv1.EnrollmentResponse{ID: acc.ID.String(), CourseID: acc.CourseID.String(), Status: string(domain.StatusPending)})
}

func (h *Handler) Withdraw(c *gin.Context) {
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

func (h *Handler) GetByID(c *gin.Context) {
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

func (h *Handler) ListMine(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	list, err := h.svc.ListMine(c.Request.Context(), id.UserID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	resp := make([]apiv1.EnrollmentResponse, 0, len(list))
	for i := range list {
		resp = append(resp, mappers.ToEnrollmentResponse(&list[i]))
	}
	c.JSON(http.StatusOK, gin.H{"items": resp})
}

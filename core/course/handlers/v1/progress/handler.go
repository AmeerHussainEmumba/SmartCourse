package progress

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

type Handler struct{ svc *progresssvc.Service }

// NewHandler builds the HTTP handlers over svc.
func NewHandler(svc *progresssvc.Service) *Handler { return &Handler{svc: svc} }

func (h *Handler) MarkComplete(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	enrollmentID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	lessonKey, err := uuid.Parse(c.Param("lessonKey"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	if err := h.svc.MarkComplete(c.Request.Context(), id.UserID, enrollmentID, lessonKey); err != nil {
		httpx.Fail(c, err)
		return
	}
	// Accepted (ADR-0038): the workflow records the completion in the background;
	// the client reads the progress resource (Location) for it.
	c.Header("Location", strings.TrimSuffix(c.Request.URL.Path, "/lessons/"+lessonKey.String()+"/complete")+"/progress")
	c.JSON(http.StatusAccepted, gin.H{"enrollment_id": enrollmentID.String(), "lesson_key": lessonKey.String()})
}

func (h *Handler) GetProgress(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	enrollmentID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	items, err := h.svc.GetProgress(c.Request.Context(), id.UserID, enrollmentID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items})
}

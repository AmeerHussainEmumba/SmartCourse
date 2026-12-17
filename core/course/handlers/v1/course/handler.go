package course

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	identityauth "github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

type Handler struct{ svc *coursesvc.Service }

// NewHandler builds the HTTP handlers over svc.
func NewHandler(svc *coursesvc.Service) *Handler { return &Handler{svc: svc} }

func (h *Handler) CreateCourse(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	var req apiv1.CreateCourseRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	course, version, err := h.svc.CreateCourse(c.Request.Context(), id.UserID, req)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"course": course, "version": version})
}

func (h *Handler) UpdateDraft(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	courseID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	var req apiv1.UpdateDraftRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	resp, err := h.svc.UpdateDraft(c.Request.Context(), courseID, id.UserID, req)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

// createDraft backs POST /courses/{id}/draft: start a new draft of a published
// course (DR-029).
func (h *Handler) CreateDraft(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	courseID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	resp, err := h.svc.CreateDraft(c.Request.Context(), courseID, id.UserID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, resp)
}

func (h *Handler) AddModule(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	courseID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	var req apiv1.CreateModuleRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	resp, err := h.svc.AddModule(c.Request.Context(), courseID, id.UserID, req)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, resp)
}

func (h *Handler) UpdateModule(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	moduleID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	courseID, err := h.svc.ResolveModuleCourseID(c.Request.Context(), moduleID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	var req apiv1.UpdateModuleRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	resp, err := h.svc.UpdateModule(c.Request.Context(), courseID, id.UserID, moduleID, req)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *Handler) DeleteModule(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	moduleID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	courseID, err := h.svc.ResolveModuleCourseID(c.Request.Context(), moduleID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	if err := h.svc.DeleteModule(c.Request.Context(), courseID, id.UserID, moduleID); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *Handler) CreateUploadURL(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	var req apiv1.UploadURLRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	resp, err := h.svc.CreateUploadURL(c.Request.Context(), id.UserID, req)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *Handler) AddLesson(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	moduleID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	courseID, err := h.svc.ResolveModuleCourseID(c.Request.Context(), moduleID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	var req apiv1.CreateLessonRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	resp, err := h.svc.AddLesson(c.Request.Context(), courseID, id.UserID, moduleID, req)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, resp)
}

func (h *Handler) UpdateLesson(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	lessonID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	courseID, err := h.svc.ResolveLessonCourseID(c.Request.Context(), lessonID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	var req apiv1.UpdateLessonRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	resp, err := h.svc.UpdateLesson(c.Request.Context(), courseID, id.UserID, lessonID, req)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *Handler) DeleteLesson(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	lessonID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	courseID, err := h.svc.ResolveLessonCourseID(c.Request.Context(), lessonID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	if err := h.svc.DeleteLesson(c.Request.Context(), courseID, id.UserID, lessonID); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

// publish starts the publish workflow and returns 202, not 200 — M2's
// publish is asynchronous (RFC §7.5). The client polls publishStatus below
// with the same course ID until the workflow reaches a terminal state.
func (h *Handler) Publish(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	courseID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	resp, err := h.svc.Publish(c.Request.Context(), courseID, id.UserID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusAccepted, resp)
}

func (h *Handler) PublishStatus(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	courseID, err := uuid.Parse(c.Param("slug")) // route registered as :slug — see RegisterRoutes' comment
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	resp, err := h.svc.GetPublishStatus(c.Request.Context(), courseID, id.UserID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (h *Handler) ArchiveCourse(c *gin.Context) {
	id, _ := identityauth.FromContext(c.Request.Context())
	courseID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	if err := h.svc.ArchiveCourse(c.Request.Context(), courseID, id.UserID); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *Handler) ListCatalogue(c *gin.Context) {
	limit := httpx.ClampLimit(atoiOr(c.Query("limit"), 0))
	resp, err := h.svc.ListCatalogue(c.Request.Context(), limit, c.Query("cursor"), c.Query("category"), c.Query("level"), c.Query("q"))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

// searchCourses backs GET /courses/search?q= — full-text ranked search
// (RFC §7.4's IndexSearch, read side), distinct from listCatalogue's plain
// substring filter.
func (h *Handler) SearchCourses(c *gin.Context) {
	q := c.Query("q")
	if q == "" {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(fmt.Errorf("q is required")))
		return
	}
	limit := httpx.ClampLimit(atoiOr(c.Query("limit"), 0))
	resp, err := h.svc.SearchCourses(c.Request.Context(), q, limit)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": resp})
}

func (h *Handler) GetDetail(c *gin.Context) {
	resp, err := h.svc.GetPublishedDetail(c.Request.Context(), c.Param("slug"))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func atoiOr(s string, def int) int {
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return n
}

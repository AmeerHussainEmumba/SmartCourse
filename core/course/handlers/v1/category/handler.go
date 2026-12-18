// Package category holds the HTTP handlers of /categories and
// /admin/categories.
package category

import (
	"net/http"

	"github.com/gin-gonic/gin"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	handlersv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	categorysvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/category"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// Handler serves the category routes.
type Handler struct{ svc *categorysvc.Service }

// NewHandler returns the handlers.
func NewHandler(svc *categorysvc.Service) *Handler { return &Handler{svc: svc} }

// List is GET /categories.
func (h *Handler) List(c *gin.Context) {
	list, err := h.svc.List(c.Request.Context())
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	out := make([]apiv1.CategoryResponse, 0, len(list))
	for _, x := range list {
		out = append(out, mappers.Category(x))
	}
	c.JSON(http.StatusOK, gin.H{"items": out})
}

// Create is POST /admin/categories.
func (h *Handler) Create(c *gin.Context) {
	var req apiv1.CategoryRequest
	if !httpx.BindJSON(c, &req) {
		return
	}
	cat, err := h.svc.Create(c.Request.Context(), req.Name)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, mappers.Category(cat))
}

// Delete is DELETE /admin/categories/{id}: 204 once the delete workflow has
// committed (its event goes to the audit log); 404, 409, or 503 when it has
// not answered in about 5 seconds.
func (h *Handler) Delete(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	if err := h.svc.Delete(c.Request.Context(), handlersv1.Caller(c).UserID, id); err != nil {
		httpx.Fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

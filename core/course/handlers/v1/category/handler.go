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

// Delete is DELETE /admin/categories/{id}: 202 {id, status: deleting} with
// Location GET /admin/categories/{id}, without waiting for the workflow; 404
// and 409 fallback_category at once.
func (h *Handler) Delete(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	if err := h.svc.Delete(c.Request.Context(), handlersv1.Caller(c).UserID, id); err != nil {
		httpx.Fail(c, err)
		return
	}
	httpx.Accepted(c, "/api/v1/admin/categories/"+id.String(), apiv1.CategoryDeleteAcceptedResponse{ID: id, Status: categorysvc.StatusDeleting})
}

// Status is GET /admin/categories/{id}, the status read of Delete: 200 active,
// deleting or deleted (a refusal is last_request); 404 for an id that never
// was a category.
func (h *Handler) Status(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	v, err := h.svc.Status(c.Request.Context(), id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, apiv1.CategoryStatusResponse{ID: id, Name: v.Category.Name, Status: v.Status, LastRequest: mappers.Request(v.LastRequest)})
}

// Package certificate holds the HTTP handlers of certificates.
package certificate

import (
	"net/http"

	"github.com/gin-gonic/gin"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	handlersv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// Handler serves the certificate routes.
type Handler struct{ svc *certificatesvc.Service }

// NewHandler returns the handlers.
func NewHandler(svc *certificatesvc.Service) *Handler { return &Handler{svc: svc} }

// List is GET /certificates.
func (h *Handler) List(c *gin.Context) {
	var cur certificatesvc.Cursor
	present, ok := handlersv1.DecodeCursor(c, &cur)
	if !ok {
		return
	}
	var after *certificatesvc.Cursor
	if present {
		after = &cur
	}
	limit := handlersv1.Limit(c)
	list, err := h.svc.List(c.Request.Context(), handlersv1.Caller(c).UserID, after, limit)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	out := apiv1.CertificatePageResponse{Items: make([]apiv1.CertificateResponse, 0, len(list))}
	for _, x := range list {
		out.Items = append(out.Items, mappers.Certificate(x))
	}
	if len(list) == limit {
		last := list[len(list)-1]
		out.NextCursor = handlersv1.EncodeCursor(certificatesvc.Cursor{IssuedAt: last.IssuedAt, ID: last.ID})
	}
	c.JSON(http.StatusOK, out)
}

// Get is GET /certificates/{id}.
func (h *Handler) Get(c *gin.Context) {
	id, ok := handlersv1.PathID(c, "id")
	if !ok {
		return
	}
	x, err := h.svc.Get(c.Request.Context(), handlersv1.Caller(c).UserID, id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.Certificate(x))
}

// Verify is GET /certificates/verify/{code} (public).
func (h *Handler) Verify(c *gin.Context) {
	x, err := h.svc.Verify(c.Request.Context(), c.Param("code"))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, apiv1.VerifyResponse{Valid: true, StudentName: x.StudentName, CourseTitle: x.CourseTitle, IssuedAt: x.IssuedAt})
}

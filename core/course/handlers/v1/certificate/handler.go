package certificate

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

type Handler struct{ svc *certificatesvc.Service }

// NewHandler builds the HTTP handlers over svc.
func NewHandler(svc *certificatesvc.Service) *Handler { return &Handler{svc: svc} }

func (h *Handler) ListMine(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	list, err := h.svc.ListMine(c.Request.Context(), id.UserID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	resp := make([]apiv1.CertificateResponse, 0, len(list))
	for i := range list {
		resp = append(resp, mappers.ToCertificateResponse(&list[i]))
	}
	c.JSON(http.StatusOK, gin.H{"items": resp})
}

func (h *Handler) GetByID(c *gin.Context) {
	id, _ := auth.FromContext(c.Request.Context())
	certID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return
	}
	cert, err := h.svc.GetByID(c.Request.Context(), id.UserID, certID)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.ToCertificateResponse(cert))
}

func (h *Handler) Verify(c *gin.Context) {
	cert, err := h.svc.Verify(c.Request.Context(), c.Param("code"))
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, mappers.ToVerificationResponse(cert))
}

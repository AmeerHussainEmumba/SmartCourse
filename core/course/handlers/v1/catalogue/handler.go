// Package catalogue holds the HTTP handlers of the public catalogue: browse,
// search and the course outline.
package catalogue

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	handlersv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	cataloguerepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/catalogue"
	cataloguesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/catalogue"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// Handler serves the catalogue.
type Handler struct{ svc *cataloguesvc.Service }

// NewHandler returns the handlers.
func NewHandler(svc *cataloguesvc.Service) *Handler { return &Handler{svc: svc} }

// filter reads ?category_id, ?level and ?limit.
func filter(c *gin.Context) (cataloguerepo.Filter, bool) {
	f := cataloguerepo.Filter{Limit: handlersv1.Limit(c)}
	if raw := c.Query("category_id"); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
			return f, false
		}
		f.CategoryID = &id
	}
	if raw := c.Query("level"); raw != "" {
		l := domain.Level(raw)
		if !l.Valid() {
			httpx.Fail(c, apperrors.ErrValidation)
			return f, false
		}
		f.Level = &l
	}
	return f, true
}

func page(c *gin.Context, p cataloguesvc.Page) {
	out := apiv1.PageResponse{Items: make([]apiv1.CardResponse, 0, len(p.Cards))}
	for _, card := range p.Cards {
		out.Items = append(out.Items, mappers.Card(card))
	}
	if p.Next != nil {
		out.NextCursor = handlersv1.EncodeCursor(p.Next)
	}
	c.JSON(http.StatusOK, out)
}

// List is GET /courses.
func (h *Handler) List(c *gin.Context) {
	f, ok := filter(c)
	if !ok {
		return
	}
	var cur cataloguerepo.ListCursor
	present, ok := handlersv1.DecodeCursor(c, &cur)
	if !ok {
		return
	}
	var after *cataloguerepo.ListCursor
	if present {
		after = &cur
	}
	p, err := h.svc.List(c.Request.Context(), f, after)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	page(c, p)
}

// Search is GET /courses/search.
func (h *Handler) Search(c *gin.Context) {
	f, ok := filter(c)
	if !ok {
		return
	}
	var cur cataloguerepo.SearchCursor
	present, ok := handlersv1.DecodeCursor(c, &cur)
	if !ok {
		return
	}
	var after *cataloguerepo.SearchCursor
	if present {
		after = &cur
	}
	p, err := h.svc.Search(c.Request.Context(), c.Query("q"), f, after)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	page(c, p)
}

// Detail is GET /courses/{slug}: public; lesson content only for enrolled
// students, the owner and admins (the route runs Authenticator.Optional).
func (h *Handler) Detail(c *gin.Context) {
	var viewer cataloguesvc.Viewer
	if id, ok := auth.FromContext(c.Request.Context()); ok {
		uid := id.UserID
		viewer = cataloguesvc.Viewer{UserID: &uid, Admin: id.Role == "admin"}
	}
	slug := c.Param("slug")
	if slug == "" {
		slug = c.Param("id")
	}
	d, err := h.svc.Outline(c.Request.Context(), slug, viewer)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, apiv1.DetailResponse{CardResponse: mappers.Card(d.Card), Modules: mappers.Modules(d.Outline.Modules, false)})
}

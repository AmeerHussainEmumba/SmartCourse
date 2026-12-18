// Package stats holds the dashboard handlers.
package stats

import (
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// Handler serves the dashboards.
type Handler struct{ svc *statssvc.Service }

// NewHandler returns the handlers.
func NewHandler(svc *statssvc.Service) *Handler { return &Handler{svc: svc} }

// Platform is GET /analytics/platform.
func (h *Handler) Platform(c *gin.Context) {
	p, err := h.svc.Platform(c.Request.Context())
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, p)
}

// Popular is GET /analytics/popular-courses?limit=.
func (h *Handler) Popular(c *gin.Context) {
	limit := 0
	if raw := c.Query("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > statssvc.MaxPopular {
			httpx.Fail(c, apperrors.ErrValidation)
			return
		}
		limit = n
	}
	items, err := h.svc.Popular(c.Request.Context(), limit)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items})
}

// course reads and checks the course id and the caller's right to read it.
func (h *Handler) course(c *gin.Context) (uuid.UUID, bool) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
		return uuid.Nil, false
	}
	who, _ := auth.FromContext(c.Request.Context())
	if err := h.svc.MayRead(c.Request.Context(), who, id); err != nil {
		httpx.Fail(c, err)
		return uuid.Nil, false
	}
	return id, true
}

// Course is GET /analytics/courses/{id} (the owner or an admin).
func (h *Handler) Course(c *gin.Context) {
	id, ok := h.course(c)
	if !ok {
		return
	}
	s, err := h.svc.Course(c.Request.Context(), id)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, s)
}

// dateRange reads ?from=YYYY-MM-DD&to=YYYY-MM-DD (to inclusive) in
// Asia/Karachi; to defaults to today and from to the 30 days before to.
func dateRange(c *gin.Context) (time.Time, time.Time, bool) {
	loc, err := time.LoadLocation("Asia/Karachi")
	if err != nil {
		loc = time.FixedZone("PKT", 5*3600)
	}
	today := time.Now().In(loc)
	to := time.Date(today.Year(), today.Month(), today.Day(), 0, 0, 0, 0, loc).AddDate(0, 0, 1)
	parse := func(name string, into *time.Time, add int) bool {
		raw := c.Query(name)
		if raw == "" {
			return true
		}
		d, err := time.ParseInLocation("2006-01-02", raw, loc)
		if err != nil {
			httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
			return false
		}
		*into = d.AddDate(0, 0, add)
		return true
	}
	if !parse("to", &to, 1) {
		return time.Time{}, time.Time{}, false
	}
	from := to.AddDate(0, 0, -30) // the default: the 30 days up to `to`
	if !parse("from", &from, 0) {
		return time.Time{}, time.Time{}, false
	}
	return from, to, true
}

// Daily is GET /analytics/courses/{id}/daily-enrollments?from=&to=.
func (h *Handler) Daily(c *gin.Context) {
	id, ok := h.course(c)
	if !ok {
		return
	}
	from, to, ok := dateRange(c)
	if !ok {
		return
	}
	days, err := h.svc.Daily(c.Request.Context(), id, from, to)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": days})
}

// Issues is GET /analytics/issues?from=&to= (admins).
func (h *Handler) Issues(c *gin.Context) {
	from, to, ok := dateRange(c)
	if !ok {
		return
	}
	out, err := h.svc.Issues(c.Request.Context(), from, to)
	if err != nil {
		httpx.Fail(c, err)
		return
	}
	c.JSON(http.StatusOK, out)
}

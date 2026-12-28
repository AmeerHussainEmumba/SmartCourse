package stats

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// What this file checks: the dashboard handlers reject bad input with 400
// validation_failed before they reach the service (the handler here has no
// service: a call to it would panic, so a 400 proves nothing was read).

func serve(t *testing.T, register func(r *gin.Engine, h *Handler), target string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	register(r, NewHandler(nil))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, target, nil))
	return w
}

func requireValidation(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	require.Equal(t, "validation_failed", body["code"])
}

func TestPopular_RejectsALimitOutOfRange(t *testing.T) {
	reg := func(r *gin.Engine, h *Handler) { r.GET("/p", h.Popular) }
	for _, q := range []string{"abc", "0", "-1", "51", "1.5"} {
		t.Run(q, func(t *testing.T) { requireValidation(t, serve(t, reg, "/p?limit="+q)) })
	}
}

func TestCourseRoutes_RejectANonUUIDID(t *testing.T) {
	reg := func(r *gin.Engine, h *Handler) {
		r.GET("/c/:id", h.Course)
		r.GET("/c/:id/daily", h.Daily)
	}
	requireValidation(t, serve(t, reg, "/c/not-a-uuid"))
	requireValidation(t, serve(t, reg, "/c/123/daily"))
}

func TestIssues_RejectsABadDate(t *testing.T) {
	reg := func(r *gin.Engine, h *Handler) { r.GET("/i", h.Issues) }
	requireValidation(t, serve(t, reg, "/i?from=2026-13-01"))
	requireValidation(t, serve(t, reg, "/i?to=yesterday"))
}

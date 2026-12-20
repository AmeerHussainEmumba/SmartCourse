package httpx

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// A 5xx answer must leave its cause in the log (with the request id and the
// route template); a 4xx answer must not log, and the response body never
// carries the cause.
func TestFail_LogsTheCauseOfServerErrorsOnly(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	cases := []struct {
		name    string
		err     error
		status  int
		wantLog bool
	}{
		{"wrapped 503", apperrors.ErrUnavailable.Wrap(errors.New("start EnrollWorkflow: namespace busy")), http.StatusServiceUnavailable, true},
		{"plain error is a 500", errors.New("db: connection reset"), http.StatusInternalServerError, true},
		{"404 is not logged", apperrors.ErrNotFound.Wrap(errors.New("no row")), http.StatusNotFound, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf.Reset()
			r := gin.New()
			r.Use(func(c *gin.Context) { c.Set("request_id", "req-1"); c.Next() })
			r.GET("/things/:id", func(c *gin.Context) { Fail(c, tc.err) })
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/things/42", nil))

			if w.Code != tc.status {
				t.Fatalf("status %d, want %d", w.Code, tc.status)
			}
			cause := tc.err.Error()
			if i := strings.Index(cause, ": "); i >= 0 {
				cause = cause[i+2:]
			}
			if strings.Contains(w.Body.String(), cause) {
				t.Errorf("response body carries the internal cause: %s", w.Body.String())
			}
			logged := buf.String()
			if !tc.wantLog {
				if logged != "" {
					t.Errorf("a 4xx was logged: %s", logged)
				}
				return
			}
			for _, want := range []string{`"msg":"request failed"`, `"request_id":"req-1"`, `"route":"/things/:id"`, cause} {
				if !strings.Contains(logged, want) {
					t.Errorf("log %s lacks %s", logged, want)
				}
			}
			if strings.Contains(logged, "/things/42") {
				t.Errorf("log carries the raw path: %s", logged)
			}
		})
	}
}

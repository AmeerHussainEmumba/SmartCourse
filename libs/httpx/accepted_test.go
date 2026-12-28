package httpx

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

// Accepted answers 202 with the body and the status read in Location; without
// a location there is no Location header.
func TestAccepted(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct{ location, want string }{
		{"/api/v1/enrollments/abc", "/api/v1/enrollments/abc"},
		{"", ""},
	} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		Accepted(c, tc.location, gin.H{"status": "pending"})
		if w.Code != http.StatusAccepted {
			t.Fatalf("code %d", w.Code)
		}
		if got := w.Header().Get("Location"); got != tc.want {
			t.Errorf("Location %q, want %q", got, tc.want)
		}
		if w.Body.String() != `{"status":"pending"}` {
			t.Errorf("body %s", w.Body.String())
		}
	}
}

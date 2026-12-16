package coursetest

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	coursecontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	identityauth "github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

func TestJWTCfg() config.JWTConfig {
	return config.JWTConfig{
		SigningKey:      "test-signing-key-at-least-32-bytes-long!!",
		AccessTokenTTL:  15 * time.Minute,
		RefreshTokenTTL: 7 * 24 * time.Hour,
		Issuer:          "smartcourse-test",
	}
}

// newTestEngine boots RegisterRoutes for real — the act of calling this is
// itself the regression test for the router-panic bug class: a conflicting
// route registration fails here with a panic, not a confusing assertion
// failure somewhere else.
func NewTestEngine(svc *coursesvc.Service) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	api := r.Group("/api/v1")
	coursecontroller.RegisterRoutes(api, svc, TestJWTCfg())
	return r
}

func BearerToken(t *testing.T, userID uuid.UUID, role string) string {
	t.Helper()
	tok, err := identityauth.IssueAccessToken(TestJWTCfg(), userID, role, 1)
	if err != nil {
		t.Fatalf("IssueAccessToken: %v", err)
	}
	return tok
}

func DoJSON(t *testing.T, r *gin.Engine, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode request body: %v", err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

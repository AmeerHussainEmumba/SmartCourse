package coursetest

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	coursecontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
)

// authRedis is the Redis the last engine reads authorization entries from;
// BearerToken writes them there. The tests run one Redis.
var authRedis *redis.Client

// Authenticator is the tests' authenticator over rdb (and remembers rdb for
// BearerToken).
func Authenticator(rdb *redis.Client) *auth.Authenticator {
	authRedis = rdb
	return authtest.Authenticator(rdb)
}

// newTestEngine boots RegisterRoutes for real — the act of calling this is
// itself the regression test for the router-panic bug class: a conflicting
// route registration fails here with a panic, not a confusing assertion
// failure somewhere else.
func NewTestEngine(svc *coursesvc.Service) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	api := r.Group("/api/v1")
	coursecontroller.RegisterRoutes(api, svc, Authenticator(svc.RDB()))
	return r
}

func BearerToken(t *testing.T, userID uuid.UUID, role string) string {
	t.Helper()
	if authRedis == nil {
		t.Fatal("coursetest: build the engine (Authenticator) before signing a user in")
	}
	return authtest.Token(t, authRedis, userID, role)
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

// IssueToken is BearerToken in the (token, error) shape of the older helpers.
func IssueToken(t *testing.T, userID uuid.UUID, role string) (string, error) {
	t.Helper()
	return BearerToken(t, userID, role), nil
}

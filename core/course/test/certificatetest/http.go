package certificatetest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func Get(r *gin.Engine, path, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

// issued seeds a completed enrollment, delivers its completion event, and
// returns the fixture with the certificate's id and code.
func Issued(t *testing.T, env *testenv.Env) (f Fixture, id, code string) {
	t.Helper()
	f = SeedCompletedEnrollment(t, env)
	if err := Deliver(t, env.DB, CompletedEvent(t, f.EnrollmentID, f.StudentID)); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if err := env.DB.Raw(`SELECT id::text, verification_code FROM certificates WHERE enrollment_id = ?`, f.EnrollmentID).
		Row().Scan(&id, &code); err != nil {
		t.Fatalf("read certificate: %v", err)
	}
	return f, id, code
}

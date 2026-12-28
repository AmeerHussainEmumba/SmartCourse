//go:build integration

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/consumers/aggregator"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
)

// What this file checks: the dashboard routes as analytics-api mounts them,
// over real Postgres and Redis. Every route needs a signed-in caller; a
// course's figures and daily enrollments are the owner's or an admin's (any
// other caller, and an unknown course, gets 404); query parameters are
// validated; and a database that fails answers 503 on every route.

func TestAnalyticsAPI_DashboardRoutes(t *testing.T) {
	pg := setup(t)
	ctx := context.Background()
	seq := int64(0)
	deliver := func(typ string, p map[string]any) {
		seq++
		raw, _ := json.Marshal(p)
		require.NoError(t, pg.DB.Transaction(func(tx *gorm.DB) error {
			return aggregator.Handlers()[0].Handle(ctx, tx, eventing.DecodedEvent{Seq: seq, EventID: uuid.New(), EventType: typ, Payload: raw, OccurredAt: time.Now()})
		}))
	}
	owner, student := uuid.New(), uuid.New()
	course := uuid.New()
	deliver("identity.user_activated", map[string]any{"user_id": owner, "role": "instructor", "status": "active"})
	deliver("identity.user_activated", map[string]any{"user_id": student, "role": "student", "status": "active"})
	deliver("course.course_published", map[string]any{"course_id": course, "instructor_id": owner})
	enrolledAt := time.Now().Add(-2 * 24 * time.Hour)
	deliver("enrollment.student_enrolled", map[string]any{"enrollment_id": uuid.New(), "student_id": student, "course_id": course, "enrolled_at": enrolledAt})

	gin.SetMode(gin.TestMode)
	r := gin.New()
	closeFn := registerRoutes(r, &infra.Dependencies{DB: pg.DB, Auth: pg.RDB, Queues: pg.RDB, Cache: pg.RDB}, cfgFor(""))
	t.Cleanup(func() { closeFn(ctx) })

	ownerTok := authtest.Token(t, pg.RDB, owner, "instructor")
	otherTok := authtest.Token(t, pg.RDB, uuid.New(), "instructor")
	adminTok := authtest.Token(t, pg.RDB, uuid.New(), "admin")
	studentTok := authtest.Token(t, pg.RDB, student, "student")
	get := func(h http.Handler, path, tok string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	base := "/api/v1/analytics"
	coursePath := base + "/courses/" + course.String()

	t.Run("a signed-in caller is required", func(t *testing.T) {
		require.Equal(t, http.StatusUnauthorized, get(r, base+"/platform", "").Code)
	})

	t.Run("platform and popular", func(t *testing.T) {
		w := get(r, base+"/platform", studentTok)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var p map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &p))
		require.EqualValues(t, 1, p["total_students"])
		require.EqualValues(t, 1, p["total_courses_published"])

		w = get(r, base+"/popular-courses?limit=1", studentTok)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var pop struct {
			Items []struct {
				CourseID    uuid.UUID `json:"course_id"`
				Enrollments int64     `json:"enrollments"`
			} `json:"items"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &pop))
		require.Len(t, pop.Items, 1)
		require.Equal(t, course, pop.Items[0].CourseID)
		require.Equal(t, http.StatusBadRequest, get(r, base+"/popular-courses?limit=0", studentTok).Code)
	})

	t.Run("a course's figures are the owner's or an admin's", func(t *testing.T) {
		for _, tok := range []string{ownerTok, adminTok} {
			w := get(r, coursePath, tok)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			var st map[string]any
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &st))
			require.EqualValues(t, 1, st["enrollments"])
		}
		require.Equal(t, http.StatusNotFound, get(r, coursePath, otherTok).Code)
		require.Equal(t, http.StatusNotFound, get(r, coursePath, studentTok).Code)
		require.Equal(t, http.StatusNotFound, get(r, base+"/courses/"+uuid.NewString(), ownerTok).Code)
		require.Equal(t, http.StatusBadRequest, get(r, base+"/courses/x", ownerTok).Code)
	})

	t.Run("daily enrollments", func(t *testing.T) {
		w := get(r, coursePath+"/daily-enrollments", ownerTok)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var d struct {
			Items []struct {
				Day         string `json:"day"`
				Enrollments int64  `json:"enrollments"`
			} `json:"items"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &d))
		require.Len(t, d.Items, 1, "the default range is the last 30 days")
		require.EqualValues(t, 1, d.Items[0].Enrollments)

		require.Equal(t, http.StatusNotFound, get(r, coursePath+"/daily-enrollments", otherTok).Code)
		require.Equal(t, http.StatusBadRequest, get(r, coursePath+"/daily-enrollments?from=2020-01-01&to=2026-01-01", ownerTok).Code, "over 366 days")
		require.Equal(t, http.StatusBadRequest, get(r, coursePath+"/daily-enrollments?from=2026-02-01&to=2026-01-01", ownerTok).Code, "from after to")
		require.Equal(t, http.StatusBadRequest, get(r, coursePath+"/daily-enrollments?from=x", ownerTok).Code)
	})

	t.Run("issues are an admin's", func(t *testing.T) {
		require.Equal(t, http.StatusForbidden, get(r, base+"/issues", ownerTok).Code)
		require.Equal(t, http.StatusOK, get(r, base+"/issues", adminTok).Code)
	})

	t.Run("a database that fails is a 503 on every route", func(t *testing.T) {
		broken := pg.ServiceDB(t, "analytics")
		sqlDB, err := broken.DB()
		require.NoError(t, err)
		require.NoError(t, sqlDB.Close())
		br := gin.New()
		// No cache, so nothing is answered from an earlier count.
		closeB := registerRoutes(br, &infra.Dependencies{DB: broken, Auth: pg.RDB, Queues: pg.RDB}, cfgFor(""))
		t.Cleanup(func() { closeB(ctx) })
		for _, c := range []struct{ path, tok string }{
			{base + "/platform", studentTok},
			{base + "/popular-courses", studentTok},
			{coursePath, ownerTok},
			{coursePath, adminTok},
			{coursePath + "/daily-enrollments", adminTok},
			{base + "/issues", adminTok},
		} {
			w := get(br, c.path, c.tok)
			require.Equal(t, http.StatusServiceUnavailable, w.Code, "%s: %s", c.path, w.Body.String())
		}
	})
}

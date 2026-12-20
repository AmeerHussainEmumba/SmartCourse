//go:build integration

package internalapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/consumers/aggregator"
	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/handlers/internalapi"
	checkrepo "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/repository/check"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// What this file checks: analytics' steps of the stats check over HTTP on a
// real database (the token check is libs/internalapi's and is not repeated
// here). A full page carries the cursor of its last row and the next page
// starts after it; a limit of zero or over the page size is the page size;
// the user counts carry their total; an empty delete deletes nothing; a bad
// body is 400; a database that fails is an error answer, never an empty page.

type result[T any] struct {
	Result T `json:"Result"`
}

func post[T any](t *testing.T, r http.Handler, path string, in any) (int, T) {
	t.Helper()
	var body []byte
	if in != nil {
		var err error
		body, err = json.Marshal(in)
		require.NoError(t, err)
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	var out result[T]
	if w.Code == http.StatusOK {
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out), w.Body.String())
	}
	return w.Code, out.Result
}

func engine(db *gorm.DB) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	internalapi.Register(r, checkrepo.New(db))
	return r
}

func TestInternalAPI_StatsCheckSteps(t *testing.T) {
	te := testenv.Setup(t)
	db := te.ServiceDB(t, "analytics")
	ctx := context.Background()
	seq := int64(0)
	deliver := func(typ string, p map[string]any) {
		seq++
		raw, _ := json.Marshal(p)
		require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
			return aggregator.Handlers()[0].Handle(ctx, tx, eventing.DecodedEvent{Seq: seq, EventID: uuid.New(), EventType: typ, Payload: raw, OccurredAt: time.Now()})
		}))
	}
	courses := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	sort.Slice(courses, func(i, j int) bool { return courses[i].String() < courses[j].String() })
	for _, c := range courses {
		deliver("course.course_published", map[string]any{"course_id": c, "instructor_id": uuid.New()})
	}
	enrollments := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	sort.Slice(enrollments, func(i, j int) bool { return enrollments[i].String() < enrollments[j].String() })
	for _, en := range enrollments {
		deliver("enrollment.student_enrolled", map[string]any{"enrollment_id": en, "student_id": uuid.New(), "course_id": courses[0], "enrolled_at": time.Now()})
	}
	deliver("identity.user_activated", map[string]any{"user_id": uuid.New(), "role": "student", "status": "active"})
	deliver("identity.user_activated", map[string]any{"user_id": uuid.New(), "role": "student", "status": "active"})
	deliver("identity.user_activated", map[string]any{"user_id": uuid.New(), "role": "instructor", "status": "suspended"})
	r := engine(db)

	t.Run("course pages follow the cursor", func(t *testing.T) {
		code, p1 := post[statsflow.Counts](t, r, statsflow.PathAnalyticsCoursePage, statsflow.PageInput{Limit: 2})
		require.Equal(t, http.StatusOK, code)
		require.Len(t, p1.Courses, 2)
		require.Equal(t, courses[0], p1.Courses[0].CourseID)
		require.EqualValues(t, 3, p1.Courses[0].Active)
		require.NotNil(t, p1.Next, "a full page has a next cursor")
		require.Equal(t, courses[1], *p1.Next)

		_, p2 := post[statsflow.Counts](t, r, statsflow.PathAnalyticsCoursePage, statsflow.PageInput{After: p1.Next, Limit: 2})
		require.Len(t, p2.Courses, 1)
		require.Equal(t, courses[2], p2.Courses[0].CourseID)
		require.Nil(t, p2.Next, "a short page is the last")

		// Zero and an oversized limit are the page size: everything in one page.
		for _, n := range []int{0, statsflow.Page + 1} {
			_, all := post[statsflow.Counts](t, r, statsflow.PathAnalyticsCoursePage, statsflow.PageInput{Limit: n})
			require.Len(t, all.Courses, 3)
			require.Nil(t, all.Next)
		}
	})

	t.Run("course counts name the missing ones", func(t *testing.T) {
		unknown := uuid.New()
		_, out := post[statsflow.Counts](t, r, statsflow.PathAnalyticsCourseCounts, statsflow.IDsInput{IDs: []uuid.UUID{courses[0], unknown}})
		require.Len(t, out.Courses, 2)
		require.Equal(t, "live", out.Courses[0].Status)
		require.Equal(t, "missing", out.Courses[1].Status)
		code, empty := post[statsflow.Counts](t, r, statsflow.PathAnalyticsCourseCounts, statsflow.IDsInput{})
		require.Equal(t, http.StatusOK, code)
		require.Empty(t, empty.Courses)
	})

	t.Run("enrollment rows follow the cursor", func(t *testing.T) {
		_, p1 := post[statsflow.Rows](t, r, statsflow.PathAnalyticsRows, statsflow.RowsInput{CourseID: courses[0], Limit: 2})
		require.Len(t, p1.Rows, 2)
		require.Equal(t, enrollments[1], *p1.Next)
		_, p2 := post[statsflow.Rows](t, r, statsflow.PathAnalyticsRows, statsflow.RowsInput{CourseID: courses[0], After: p1.Next, Limit: 2})
		require.Len(t, p2.Rows, 1)
		require.Equal(t, enrollments[2], p2.Rows[0].EnrollmentID)
		require.Equal(t, "active", p2.Rows[0].Status)
		require.Nil(t, p2.Next)
		_, none := post[statsflow.Rows](t, r, statsflow.PathAnalyticsRows, statsflow.RowsInput{CourseID: courses[1]})
		require.NotNil(t, none.Rows, "an empty page is an empty list, not null")
		require.Empty(t, none.Rows)
	})

	t.Run("delete removes only the named rows of the course", func(t *testing.T) {
		_, n := post[statsflow.Total](t, r, statsflow.PathAnalyticsDelete, statsflow.DeleteInput{CourseID: courses[0]})
		require.Zero(t, n.Total, "no ids, nothing deleted")
		_, n = post[statsflow.Total](t, r, statsflow.PathAnalyticsDelete, statsflow.DeleteInput{CourseID: courses[1], IDs: []uuid.UUID{enrollments[0]}})
		require.Zero(t, n.Total, "a row of another course is not deleted")
		_, n = post[statsflow.Total](t, r, statsflow.PathAnalyticsDelete, statsflow.DeleteInput{CourseID: courses[0], IDs: []uuid.UUID{enrollments[0]}})
		require.EqualValues(t, 1, n.Total)
	})

	t.Run("user counts carry their total", func(t *testing.T) {
		code, out := post[statsflow.UserCounts](t, r, statsflow.PathAnalyticsUsers, nil)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, map[string]int64{"student/active": 2, "instructor/suspended": 1}, out.Counts)
		require.EqualValues(t, 3, out.Total)
	})

	t.Run("a bad body is a validation error", func(t *testing.T) {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, statsflow.PathAnalyticsRows, bytes.NewReader([]byte(`{"course_id":"nope"}`)))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	})

	t.Run("a database that fails is an error answer", func(t *testing.T) {
		broken := te.ServiceDB(t, "analytics")
		sqlDB, err := broken.DB()
		require.NoError(t, err)
		require.NoError(t, sqlDB.Close())
		br := engine(broken)
		for path, in := range map[string]any{
			statsflow.PathAnalyticsCoursePage:   statsflow.PageInput{Limit: 1},
			statsflow.PathAnalyticsCourseCounts: statsflow.IDsInput{IDs: []uuid.UUID{courses[0]}},
			statsflow.PathAnalyticsRows:         statsflow.RowsInput{CourseID: courses[0]},
			statsflow.PathAnalyticsDelete:       statsflow.DeleteInput{CourseID: courses[0], IDs: []uuid.UUID{enrollments[1]}},
			statsflow.PathAnalyticsUsers:        nil,
		} {
			code, _ := post[json.RawMessage](t, br, path, in)
			require.GreaterOrEqual(t, code, 500, path)
		}
	})
}

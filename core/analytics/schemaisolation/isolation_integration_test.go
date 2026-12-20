//go:build integration

package schemaisolation_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/consumers/aggregator"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// analytics-api runs with POSTGRES_SEARCH_PATH=analytics,public: not even
// platform is visible. Its handlers (run by the worker) and its read service
// must both work on that.
func TestSchemaIsolation_AnalyticsHandlersAndReadsOnOwnSchemaOnly(t *testing.T) {
	env := testenv.Setup(t)
	conn := env.ServiceDB(t, "analytics") // svc_analytics, search_path analytics,public
	ctx := context.Background()

	for _, q := range []string{`SELECT 1 FROM courses`, `SELECT 1 FROM users`, `SELECT 1 FROM outbox`, `SELECT 1 FROM enrollments`} {
		if err := conn.Exec(q).Error; err == nil {
			t.Fatalf("%q succeeded on an analytics-only search_path; isolation harness is broken", q)
		}
	}

	deliver := func(id int64, typ string, payload map[string]any) {
		t.Helper()
		raw, _ := json.Marshal(payload)
		h := aggregator.Handlers()[0]
		if err := conn.Transaction(func(tx *gorm.DB) error {
			return h.Handle(ctx, tx, eventing.DecodedEvent{Seq: id, EventID: uuid.New(), EventType: typ, Payload: raw})
		}); err != nil {
			t.Fatalf("%s on analytics-only path: %v", typ, err)
		}
	}
	course, enr, stu := uuid.New(), uuid.New(), uuid.New()
	at := time.Now().UTC().Add(-time.Hour)
	deliver(1, "identity.user_activated", map[string]any{"user_id": stu, "role": "student", "status": "active"})
	deliver(2, "course.course_published", map[string]any{"course_id": course, "instructor_id": uuid.New()})
	deliver(3, "enrollment.student_enrolled", map[string]any{"enrollment_id": enr, "student_id": stu, "course_id": course, "enrolled_at": at})
	deliver(4, "progress.course_completed", map[string]any{"enrollment_id": enr, "student_id": stu, "course_id": course, "completed_at": at.Add(time.Minute)})

	svc := statssvc.NewService(conn, nil)
	p, err := svc.Platform(ctx)
	if err != nil || p.TotalStudents != 1 || p.PublishedCourses != 1 {
		t.Fatalf("platform: %v %+v", err, p)
	}
	st, err := svc.Course(ctx, course)
	if err != nil || st.Enrollments != 1 || st.Completed != 1 {
		t.Fatalf("course: %v %+v", err, st)
	}
	days, err := svc.Daily(ctx, course, at.Add(-24*time.Hour), at.Add(24*time.Hour))
	if err != nil || len(days) == 0 {
		t.Fatalf("daily: %v %+v", err, days)
	}
}

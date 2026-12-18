//go:build integration

package stats_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/consumers/aggregator"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

type env struct {
	db  *gorm.DB
	svc *statssvc.Service
	t   *testing.T
}

func (e env) deliver(seq int64, typ string, payload map[string]any) {
	e.t.Helper()
	raw, _ := json.Marshal(payload)
	require.NoError(e.t, e.db.Transaction(func(tx *gorm.DB) error {
		return aggregator.Handlers()[0].Handle(context.Background(), tx, eventing.DecodedEvent{Seq: seq, EventID: uuid.New(), EventType: typ, Payload: raw, OccurredAt: time.Now()})
	}))
}

func setup(t *testing.T) env {
	te := testenv.Setup(t)
	db := te.ServiceDB(t, "analytics")
	return env{db: db, svc: statssvc.NewService(db, te.RDB), t: t}
}

func TestMirrorsAndDashboards(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	inst, s1, s2, s3 := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	c1, c2 := uuid.New(), uuid.New()
	for i, u := range []uuid.UUID{s1, s2, s3} {
		e.deliver(int64(i+1), "identity.user_activated", map[string]any{"user_id": u, "role": "student", "status": "active"})
	}
	e.deliver(4, "identity.user_activated", map[string]any{"user_id": inst, "role": "instructor", "status": "active"})
	// A late, older event changes nothing; a suspension stops counting.
	e.deliver(10, "identity.user_role_changed", map[string]any{"user_id": s3, "role": "student", "status": "suspended"})
	e.deliver(9, "identity.user_role_changed", map[string]any{"user_id": s3, "role": "student", "status": "active"})

	e.deliver(20, "course.course_published", map[string]any{"course_id": c1, "instructor_id": inst})
	e.deliver(21, "course.course_published", map[string]any{"course_id": c2, "instructor_id": inst})
	day := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	enroll := func(seq int64, id, student, course uuid.UUID) {
		e.deliver(seq, "enrollment.student_enrolled", map[string]any{"enrollment_id": id, "student_id": student, "course_id": course, "enrolled_at": day})
	}
	en1, en2, en3 := uuid.New(), uuid.New(), uuid.New()
	enroll(30, en1, s1, c1)
	enroll(31, en2, s2, c1)
	enroll(32, en3, s1, c2)
	e.deliver(33, "progress.course_completed", map[string]any{"enrollment_id": en1, "student_id": s1, "course_id": c1, "completed_at": day.Add(time.Hour)})
	e.deliver(34, "enrollment.student_withdrawn", map[string]any{"enrollment_id": en2, "student_id": s2, "course_id": c1})
	enroll(31, en2, s2, c1) // a late enrolled event cannot undo the withdrawal

	p, err := e.svc.Platform(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, p.TotalStudents, "the suspended student does not count")
	require.EqualValues(t, 1, p.TotalInstructors)
	require.EqualValues(t, 2, p.PublishedCourses)
	require.InDelta(t, 1.0, p.AvgCoursesPerStudent, 0.001, "s1 has two courses, s2 withdrew")

	st, err := e.svc.Course(ctx, c1)
	require.NoError(t, err)
	require.EqualValues(t, 2, st.Enrollments)
	require.EqualValues(t, 1, st.Completed)
	require.EqualValues(t, 1, st.Withdrawn)
	require.InDelta(t, 1.0, st.CompletionRate, 0.001)
	require.NotNil(t, st.AvgSecondsToComplete)
	require.InDelta(t, 3600, *st.AvgSecondsToComplete, 1)

	days, err := e.svc.Daily(ctx, c1, day.Add(-48*time.Hour), day.Add(48*time.Hour))
	require.NoError(t, err)
	require.Len(t, days, 1)
	require.EqualValues(t, 2, days[0].Enrollments)
	_, err = e.svc.Daily(ctx, c1, day, day.Add(400*24*time.Hour))
	require.Error(t, err, "range too long")

	pop, err := e.svc.Popular(ctx, 10)
	require.NoError(t, err)
	require.Len(t, pop, 2)

	// Archive hides the course from the published count; the cache answers
	// for 10 s, so read a fresh service.
	e.deliver(40, "course.course_archived", map[string]any{"course_id": c2})
	fresh := statssvc.NewService(e.db, nil)
	p, err = fresh.Platform(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, p.PublishedCourses)
	e.deliver(41, "course.course_unarchived", map[string]any{"course_id": c2})
	p, _ = fresh.Platform(ctx)
	require.EqualValues(t, 2, p.PublishedCourses)

	// Delete: a tombstone, enrollment rows gone, late events ignored.
	e.deliver(50, "course.course_deleted", map[string]any{"course_id": c2})
	enroll(51, uuid.New(), s2, c2)
	e.deliver(49, "course.course_published", map[string]any{"course_id": c2, "instructor_id": inst})
	var n int64
	require.NoError(t, e.db.Raw(`SELECT count(*) FROM enrollment_mirror WHERE course_id = ?`, c2).Scan(&n).Error)
	require.Zero(t, n)
	var status string
	require.NoError(t, e.db.Raw(`SELECT status FROM course_mirror WHERE course_id = ?`, c2).Scan(&status).Error)
	require.Equal(t, "deleted", status)

	// Who may read a course's figures.
	require.NoError(t, fresh.MayRead(ctx, auth.Identity{UserID: inst, Role: "instructor"}, c1))
	require.NoError(t, fresh.MayRead(ctx, auth.Identity{UserID: uuid.New(), Role: "admin"}, c1))
	require.ErrorIs(t, fresh.MayRead(ctx, auth.Identity{UserID: uuid.New(), Role: "instructor"}, c1), apperrors.ErrNotFound)
	require.ErrorIs(t, fresh.MayRead(ctx, auth.Identity{UserID: inst, Role: "instructor"}, c2), apperrors.ErrNotFound, "a deleted course")
}

func TestWorkflowFailures(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	c := uuid.New()
	raw, _ := json.Marshal(map[string]any{"course_id": c, "failed_activity": "PublishValidate", "reason": "the course has no lessons", "failed_at": time.Now().UTC()})
	evt := eventing.DecodedEvent{Seq: 1, EventID: uuid.New(), EventType: "course.publish_failed", Payload: raw, OccurredAt: time.Now()}
	for range 2 { // a redelivery counts once
		require.NoError(t, e.db.Transaction(func(tx *gorm.DB) error { return aggregator.Handlers()[0].Handle(ctx, tx, evt) }))
	}
	out, err := e.svc.Issues(ctx, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, out.Failures, 1)
	require.Equal(t, "PublishValidate", out.Failures[0].FailedStep)
	require.EqualValues(t, 1, out.FailuresCount["publish"])
	require.Nil(t, out.FailedEvents, "no dead-letter store configured")
}

// Review fixes (PR 9a): out-of-order events keep every date; a course never
// published does not count when archived and unarchived; a replayed publish
// after a status event still names the owner.
func TestOutOfOrderEvents(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	c, inst, s1 := uuid.New(), uuid.New(), uuid.New()
	day := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	e.deliver(1, "course.course_published", map[string]any{"course_id": c, "instructor_id": inst})
	en := uuid.New()
	e.deliver(11, "progress.course_completed", map[string]any{"enrollment_id": en, "student_id": s1, "course_id": c, "completed_at": day.Add(time.Hour)})
	e.deliver(10, "enrollment.student_enrolled", map[string]any{"enrollment_id": en, "student_id": s1, "course_id": c, "enrolled_at": day})
	var status string
	var enrolledAt *time.Time
	require.NoError(t, e.db.Raw(`SELECT status, enrolled_at FROM enrollment_mirror WHERE enrollment_id = ?`, en).Row().Scan(&status, &enrolledAt))
	require.Equal(t, "completed", status)
	require.NotNil(t, enrolledAt, "the late enrolled event still brings the date")

	draftOnly := uuid.New()
	e.deliver(20, "course.course_archived", map[string]any{"course_id": draftOnly})
	e.deliver(21, "course.course_unarchived", map[string]any{"course_id": draftOnly})
	p, err := statssvc.NewService(e.db, nil).Platform(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, p.PublishedCourses, "a course never published does not count")

	c2, i2 := uuid.New(), uuid.New()
	e.deliver(30, "course.course_published", map[string]any{"course_id": c2})
	e.deliver(32, "course.course_archived", map[string]any{"course_id": c2})
	e.deliver(31, "course.course_published", map[string]any{"course_id": c2, "instructor_id": i2})
	require.NoError(t, statssvc.NewService(e.db, nil).MayRead(ctx, auth.Identity{UserID: i2, Role: "instructor"}, c2))
}

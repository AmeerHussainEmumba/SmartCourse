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
	mirrorrepo "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/repository/mirror"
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
	// Events newer than the deletion do not revive the tombstone either.
	e.deliver(52, "course.course_published", map[string]any{"course_id": c2, "instructor_id": inst})
	e.deliver(53, "course.course_unarchived", map[string]any{"course_id": c2})
	var n int64
	require.NoError(t, e.db.Raw(`SELECT count(*) FROM enrollment_mirror WHERE course_id = ?`, c2).Scan(&n).Error)
	require.Zero(t, n)
	var status string
	require.NoError(t, e.db.Raw(`SELECT status FROM course_mirror WHERE course_id = ?`, c2).Scan(&status).Error)
	require.Equal(t, "deleted", status)
	p, _ = fresh.Platform(ctx)
	require.EqualValues(t, 1, p.PublishedCourses, "the deleted course stays deleted")

	// Who may read a course's figures.
	require.NoError(t, fresh.MayRead(ctx, auth.Identity{UserID: inst, Role: "instructor"}, c1))
	require.NoError(t, fresh.MayRead(ctx, auth.Identity{UserID: uuid.New(), Role: "admin"}, c1))
	require.ErrorIs(t, fresh.MayRead(ctx, auth.Identity{UserID: uuid.New(), Role: "instructor"}, c1), apperrors.ErrNotFound)
	require.ErrorIs(t, fresh.MayRead(ctx, auth.Identity{UserID: inst, Role: "instructor"}, c2), apperrors.ErrNotFound, "a deleted course")
	admin := auth.Identity{UserID: uuid.New(), Role: "admin"}
	require.ErrorIs(t, fresh.MayRead(ctx, admin, c2), apperrors.ErrNotFound, "a deleted course, for an admin too")
	require.ErrorIs(t, fresh.MayRead(ctx, admin, uuid.New()), apperrors.ErrNotFound, "an unknown course, for an admin too")
	require.ErrorIs(t, fresh.MayRead(ctx, auth.Identity{UserID: inst, Role: "student"}, c1), apperrors.ErrNotFound,
		"the owner demoted to student no longer reads the course's figures")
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

// Review fixes (PR 9a, pre-merge): a status event that arrives before the
// course's publish is recorded, so the older publish cannot make the course
// live; a course never published does not count or answer even when its
// status says live.
func TestStatusBeforePublish(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	fresh := func() *statssvc.Service { return statssvc.NewService(e.db, nil) }
	row := func(id uuid.UUID) (status string, published bool) {
		t.Helper()
		require.NoError(t, e.db.Raw(`SELECT status, published FROM course_mirror WHERE course_id = ?`, id).Row().Scan(&status, &published))
		return status, published
	}
	admin := auth.Identity{UserID: uuid.New(), Role: "admin"}

	// archived(6) then the late published(5): the course ends archived, but
	// published and owned.
	c, inst := uuid.New(), uuid.New()
	e.deliver(6, "course.course_archived", map[string]any{"course_id": c})
	e.deliver(5, "course.course_published", map[string]any{"course_id": c, "instructor_id": inst})
	status, published := row(c)
	require.Equal(t, "archived", status)
	require.True(t, published)
	p, err := fresh().Platform(ctx)
	require.NoError(t, err)
	require.Zero(t, p.PublishedCourses, "an archived course is not live")
	require.NoError(t, fresh().MayRead(ctx, auth.Identity{UserID: inst, Role: "instructor"}, c))
	e.deliver(7, "course.course_unarchived", map[string]any{"course_id": c})
	p, _ = fresh().Platform(ctx)
	require.EqualValues(t, 1, p.PublishedCourses)

	// unarchived(4) before the late published(3): live and counted.
	c2 := uuid.New()
	e.deliver(4, "course.course_unarchived", map[string]any{"course_id": c2})
	e.deliver(3, "course.course_published", map[string]any{"course_id": c2, "instructor_id": inst})
	status, published = row(c2)
	require.Equal(t, "live", status)
	require.True(t, published)
	p, _ = fresh().Platform(ctx)
	require.EqualValues(t, 2, p.PublishedCourses)

	// A draft-only course archived and unarchived: recorded, never counted,
	// a 404 even for an admin; its first publish makes it live.
	draft := uuid.New()
	e.deliver(1, "course.course_archived", map[string]any{"course_id": draft})
	e.deliver(2, "course.course_unarchived", map[string]any{"course_id": draft})
	status, published = row(draft)
	require.Equal(t, "live", status)
	require.False(t, published)
	p, _ = fresh().Platform(ctx)
	require.EqualValues(t, 2, p.PublishedCourses, "a course never published does not count")
	pop, err := fresh().Popular(ctx, 10)
	require.NoError(t, err)
	for _, pc := range pop {
		require.NotEqual(t, draft, pc.CourseID)
	}
	require.ErrorIs(t, fresh().MayRead(ctx, admin, draft), apperrors.ErrNotFound)
	e.deliver(9, "course.course_published", map[string]any{"course_id": draft, "instructor_id": inst})
	p, _ = fresh().Platform(ctx)
	require.EqualValues(t, 3, p.PublishedCourses)
	require.NoError(t, fresh().MayRead(ctx, admin, draft))
}

// PruneTombstones deletes only tombstones older than the age.
func TestPruneTombstones(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	oldGone, newGone, oldLive := uuid.New(), uuid.New(), uuid.New()
	e.deliver(1, "course.course_deleted", map[string]any{"course_id": oldGone})
	e.deliver(1, "course.course_deleted", map[string]any{"course_id": newGone})
	e.deliver(1, "course.course_published", map[string]any{"course_id": oldLive})
	require.NoError(t, e.db.Exec(`UPDATE course_mirror SET updated_at = now() - interval '91 days' WHERE course_id IN (?, ?)`, oldGone, oldLive).Error)
	n, err := mirrorrepo.New(e.db).PruneTombstones(ctx, 90*24*time.Hour)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	var left []uuid.UUID
	require.NoError(t, e.db.Raw(`SELECT course_id FROM course_mirror WHERE course_id IN (?, ?, ?) ORDER BY course_id`, oldGone, newGone, oldLive).Scan(&left).Error)
	require.ElementsMatch(t, []uuid.UUID{newGone, oldLive}, left)
}

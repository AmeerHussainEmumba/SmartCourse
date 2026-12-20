package aggregator_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/consumers/aggregator"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// What this file checks: the aggregator's subscription, and that an event it
// cannot apply is an error (retried, then parked) before any SQL runs, so a
// malformed event never writes a half row. No database is needed: each case
// fails before the transaction is used (tx is nil).

func TestHandlers_OneConsumerOnEveryMirroredEventType(t *testing.T) {
	hs := aggregator.Handlers()
	require.Len(t, hs, 1)
	require.Equal(t, "analytics-aggregator", hs[0].ConsumerName)
	for _, typ := range []string{
		"identity.user_activated", "identity.user_role_changed", "resync.user_state",
		"course.course_published", "course.course_archived", "course.course_unarchived", "course.course_deleted", "course.publish_failed",
		"enrollment.student_enrolled", "enrollment.student_withdrawn", "progress.course_completed",
		"resync.course_state", "resync.enrollment_state",
	} {
		require.True(t, hs[0].Handles(typ), typ)
	}
	require.False(t, hs[0].Handles("identity.user_created"), "a type analytics does not mirror is not consumed")
}

func TestHandle_RejectsAnEventItCannotApply(t *testing.T) {
	course := uuid.New().String()
	cases := []struct {
		name, typ, payload, err string
	}{
		{"not JSON", "course.course_published", `{`, "decode course.course_published payload"},
		{"wrong field type", "identity.user_activated", `{"user_id":42}`, "decode identity.user_activated payload"},
		{"course event without a course", "course.course_archived", `{}`, "course.course_archived without a course id"},
		{"enrollment event without a course", "enrollment.student_enrolled", `{"enrollment_id":"` + uuid.NewString() + `"}`, "without a course id"},
		{"enrollment without its id", "enrollment.student_enrolled", `{"course_id":"` + course + `"}`, "enrollment.student_enrolled without an enrollment id"},
		{"withdrawal without its id", "enrollment.student_withdrawn", `{"course_id":"` + course + `"}`, "without an enrollment id"},
		{"completion without its id", "progress.course_completed", `{"course_id":"` + course + `"}`, "without an enrollment id"},
		{"resync row without its id", "resync.enrollment_state", `{"course_id":"` + course + `","status":"active"}`, "without an enrollment id"},
		{"user event without a user", "identity.user_role_changed", `{"role":"student","status":"active"}`, "identity.user_role_changed without a user id"},
		{"user resync without a user", "resync.user_state", `{}`, "resync.user_state without a user id"},
	}
	h := aggregator.Handlers()[0]
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := h.Handle(context.Background(), nil, eventing.DecodedEvent{EventID: uuid.New(), EventType: tc.typ, Payload: []byte(tc.payload), Seq: 1})
			require.ErrorContains(t, err, tc.err)
		})
	}
}

// A type the switch does not name (the subscription never delivers one) is a
// no-op, not an error, once its course id is present.
func TestHandle_AnUnlistedTypeWithACourseIsIgnored(t *testing.T) {
	err := aggregator.Handlers()[0].Handle(context.Background(), nil, eventing.DecodedEvent{
		EventID: uuid.New(), EventType: "course.lesson_added", Payload: []byte(`{"course_id":"` + uuid.NewString() + `"}`),
	})
	require.NoError(t, err)
}

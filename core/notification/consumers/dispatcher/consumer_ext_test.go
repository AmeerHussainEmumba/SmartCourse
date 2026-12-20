package dispatcher_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/consumers/dispatcher"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// What this file checks: the dispatcher's subscription, and the decisions it
// makes before touching the database (tx is nil here, so any SQL would
// panic): a malformed event or one without its recipient is an error (retried,
// then parked), and an event that causes no mail is a no-op.

func handle(typ, payload string) error {
	return dispatcher.Handlers()[0].Handle(context.Background(), nil, eventing.DecodedEvent{
		EventID: uuid.New(), EventType: typ, Payload: []byte(payload), Seq: 1, OccurredAt: time.Now(),
	})
}

func TestHandlers_OneConsumerOnEveryMailingEventType(t *testing.T) {
	hs := dispatcher.Handlers()
	require.Len(t, hs, 1)
	require.Equal(t, "notification-dispatcher", hs[0].ConsumerName)
	for _, typ := range []string{
		"identity.user_activated", "identity.user_role_changed", "resync.user_state",
		"enrollment.student_enrolled", "enrollment.student_withdrawn",
		"course.course_published", "course.publish_failed",
		"progress.course_completed", "progress.certificate_issued",
	} {
		require.True(t, hs[0].Handles(typ), typ)
	}
	require.False(t, hs[0].Handles("course.course_archived"))
}

func TestHandle_RejectsAnEventItCannotApply(t *testing.T) {
	require.ErrorContains(t, handle("identity.user_activated", `{`), "decode identity.user_activated payload")
	require.ErrorContains(t, handle("identity.user_role_changed", `{"status":"active"}`), "identity.user_role_changed without a user id")
	require.ErrorContains(t, handle("resync.user_state", `{}`), "resync.user_state without a user id")
	for _, typ := range []string{"enrollment.student_enrolled", "progress.course_completed", "progress.certificate_issued", "course.course_published", "course.publish_failed"} {
		require.ErrorContains(t, handle(typ, `{"course_title":"Go","title":"Go"}`), typ+" without a recipient")
	}
	require.ErrorContains(t, handle("enrollment.student_withdrawn", `{"reason":"removed"}`), "without a recipient")
}

func TestHandle_EventsThatMailNobody(t *testing.T) {
	student := uuid.NewString()
	// A withdrawal because the student was suspended or deleted mails nobody.
	require.NoError(t, handle("enrollment.student_withdrawn", `{"student_id":"`+student+`","reason":"suspended"}`))
	require.NoError(t, handle("enrollment.student_withdrawn", `{"student_id":"`+student+`","reason":"user_deleted"}`))
	// A type outside the switch (never delivered by the subscription) is ignored.
	require.NoError(t, handle("course.course_archived", `{"instructor_id":"`+student+`"}`))
}

//go:build integration

package directory

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	directoryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/directory"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

func event(t *testing.T, typ string, user uuid.UUID, name string, seq int64) eventing.DecodedEvent {
	payload, err := json.Marshal(map[string]any{"user_id": user, "full_name": name})
	require.NoError(t, err)
	return eventing.DecodedEvent{EventID: uuid.New(), EventType: typ, Payload: payload, Seq: seq}
}

// A newer event wins; a late older one changes nothing; bad payloads fail.
func TestHandle_NewestSeqWins(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	user := uuid.New()
	names := directoryrepo.New(env.DB)

	require.NoError(t, handle(ctx, env.DB, event(t, "identity.user_activated", user, "Ann", 5)))
	require.NoError(t, handle(ctx, env.DB, event(t, "identity.user_role_changed", user, "Ann B", 9)))
	require.NoError(t, handle(ctx, env.DB, event(t, "identity.user_activated", user, "Old", 7)))
	name, err := names.Name(ctx, user)
	require.NoError(t, err)
	require.Equal(t, "Ann B", name)
	name, err = names.Name(ctx, uuid.New())
	require.NoError(t, err)
	require.Empty(t, name)

	require.Error(t, handle(ctx, env.DB, eventing.DecodedEvent{EventType: "identity.user_activated", Payload: []byte("{bad")}))
	require.Error(t, handle(ctx, env.DB, event(t, "identity.user_activated", uuid.Nil, "x", 1)))
	require.Len(t, Handlers(), 1)
}

// identity's resend of a deleted user carries no name: the directory keeps
// the name it had (certificates need it) and still takes the event's seq, so
// an older event cannot come back.
func TestHandle_ResyncWithoutNameKeepsTheName(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	user := uuid.New()
	names := directoryrepo.New(env.DB)

	require.NoError(t, handle(ctx, env.DB, event(t, "identity.user_role_changed", user, "Ann", 5)))
	require.NoError(t, handle(ctx, env.DB, event(t, "resync.user_state", user, "", 9)))
	name, err := names.Name(ctx, user)
	require.NoError(t, err)
	require.Equal(t, "Ann", name)
	var seq int64
	require.NoError(t, env.DB.Raw(`SELECT last_event_seq FROM user_directory WHERE user_id = ?`, user).Scan(&seq).Error)
	require.EqualValues(t, 9, seq)
	require.NoError(t, handle(ctx, env.DB, event(t, "identity.user_activated", user, "Old", 7)))
	name, err = names.Name(ctx, user)
	require.NoError(t, err)
	require.Equal(t, "Ann", name)
}

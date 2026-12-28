package main

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
)

// The flows' events carry the signed-in user as actor_id; a request with no
// verified identity has no actor (a system event), never a zero UUID.
func TestRequestActor(t *testing.T) {
	if id, ok := requestActor(context.Background()); ok || id != uuid.Nil {
		t.Fatalf("no identity: got %v, %v", id, ok)
	}
	user := uuid.New()
	ctx := auth.WithIdentity(context.Background(), auth.Identity{UserID: user, SessionID: uuid.New(), Role: "admin"})
	if id, ok := requestActor(ctx); !ok || id != user {
		t.Fatalf("got %v, %v; want %v", id, ok, user)
	}
}

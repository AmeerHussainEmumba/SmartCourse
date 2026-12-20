//go:build integration

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// Against a real MongoDB: the background connection comes up, a job that
// gave up is parked in failed_events through it (and can be read back), and
// when the worker stops the connection is closed and the sink is "not
// parked" again.
func TestMongoConn_ParksThroughTheLiveConnectionAndClosesOnStop(t *testing.T) {
	m := testenv.SetupMongo(t)
	mc := &mongoConn{cfg: config.MongoConfig{URI: m.URI, Database: "identity_dl", ConnectTimeout: 5 * time.Second, ServerSelectionTimeout: 5 * time.Second, OpTimeout: 5 * time.Second}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mc.run(ctx, slog.New(slog.NewTextHandler(io.Discard, nil))) }()

	deadline := time.Now().Add(30 * time.Second)
	for mc.Ping(context.Background()) != nil {
		if time.Now().After(deadline) {
			t.Fatal("mongo connection not up")
		}
		time.Sleep(50 * time.Millisecond)
	}
	f := asynqx.FailedTask{Queue: "low", ID: "task-1", Type: "identity:cleanup-signups", Payload: []byte(`{}`), Retried: 4, Err: errors.New("db down")}
	if err := newParkSink(mc, nil).ParkJob(context.Background(), f); err != nil {
		t.Fatalf("ParkJob = %v", err)
	}
	store, err := mongostore.Open(context.Background(), mongostore.Config{URI: m.URI, Database: "identity_dl"})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	in := mongostore.JobParkInput(f.Queue, f.ID, f.Type, f.Payload, 5, "db down")
	got, err := store.GetFailedEvent(context.Background(), in.EventID, in.Consumer)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if got.Attempts != 5 || len(got.Errors) == 0 || got.Errors[len(got.Errors)-1].Message != "db down" {
		t.Fatalf("parked record = %+v", got)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("run did not return")
	}
	if _, err := mc.ParkFailedEvent(context.Background(), in); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("after stop: %v", err)
	}
}

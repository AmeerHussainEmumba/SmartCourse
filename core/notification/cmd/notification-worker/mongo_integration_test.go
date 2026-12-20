//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	notificationia "github.com/AmeerHussainEmumba/SmartCourse/core/notification/handlers/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// What this file checks: the dead-letter sink on a real MongoDB. run
// connects in the background and serves the store until the worker stops; an
// event is parked with its Kafka source and actor and counted; a job that used
// its whole retry budget is parked as a job record (attempts = retries + 1);
// after stop the sink is not ready again. Also the recipients step of the
// stats check counts the recipients copy.

func TestMongoSink_ParksEventsAndJobsOnARealMongo(t *testing.T) {
	mg := testenv.SetupMongo(t)
	cfg := config.MongoConfig{URI: mg.URI, Database: "sink_test", ConnectTimeout: 5 * time.Second, ServerSelectionTimeout: 5 * time.Second, OpTimeout: 5 * time.Second}
	reg := telemetry.NewRegistry()
	metrics, err := telemetry.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	m := newMongoSink(cfg, metrics)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.run(ctx, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	deadline := time.Now().Add(30 * time.Second)
	for m.Ping(context.Background()) != nil {
		if time.Now().After(deadline) {
			t.Fatal("the sink never connected")
		}
		time.Sleep(50 * time.Millisecond)
	}

	d := sampleDeadLetter()
	actor := uuid.New()
	d.Event.ActorID = &actor
	d.History = []error{errors.New("a1"), errors.New("a2")}
	src := eventing.WithSource(context.Background(), eventing.Source{Topic: "progress.events", SchemaID: 5})
	if err := m.Park(src, d); err != nil {
		t.Fatal(err)
	}
	job := asynqx.FailedTask{ID: "task-1", Type: "notification:deliver", Queue: "notification:default", Payload: []byte(`{"k":1}`), Retried: 2, Err: errors.New("smtp down")}
	if err := m.ParkJob(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	store, err := mongostore.Open(context.Background(), mongostore.Config{URI: mg.URI, Database: "sink_test", ConnectTimeout: 5 * time.Second, ServerSelectionTimeout: 5 * time.Second, OpTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	fe, err := store.GetFailedEvent(context.Background(), d.Event.EventID.String(), d.Consumer)
	if err != nil {
		t.Fatal(err)
	}
	if fe.Topic != "progress.events" || fe.SchemaID != 5 || fe.Attempts != 3 || len(fe.Errors) != 2 {
		t.Fatalf("parked event = %+v", fe)
	}
	jin := mongostore.JobParkInput(job.Queue, job.ID, job.Type, job.Payload, 3, "smtp down")
	jr, err := store.GetFailedEvent(context.Background(), jin.EventID, jin.Consumer)
	if err != nil {
		t.Fatal(err)
	}
	if jr.EventType != mongostore.JobEventType || jr.Attempts != 3 || jr.Topic != "notification:default" {
		t.Fatalf("parked job = %+v", jr)
	}
	var counted float64
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == "dead_letter_total" {
			for _, mm := range mf.GetMetric() {
				counted += mm.GetCounter().GetValue()
			}
		}
	}
	if counted != 2 {
		t.Fatalf("dead_letter_total = %v, want 2 (the event and the job)", counted)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after cancel")
	}
	if err := m.Park(context.Background(), sampleDeadLetter()); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("Park after stop = %v, want errMongoNotReady", err)
	}
}

func TestRecipientsStep_DigestsTheRecipientsCopy(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "notification")
	for i, status := range []string{"active", "suspended", "deleted"} {
		if err := db.Exec(`INSERT INTO recipients (user_id, email, full_name, status, last_event_seq) VALUES (?, ?, 'N', ?, ?)`,
			uuid.New(), uuid.NewString()[:8]+"@example.com", status, i+1).Error; err != nil {
			t.Fatal(err)
		}
	}
	gin.SetMode(gin.TestMode)
	call := func(r *gin.Engine) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, statsflow.PathRecipients, bytes.NewReader([]byte(`{"salt":"s","limit":10}`))))
		return w
	}
	r := gin.New()
	notificationia.Register(r, db)
	w := call(r)
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		Result statsflow.Digests `json:"Result"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Result.Rows) != 3 {
		t.Fatalf("rows = %d, want 3 (every recipient, whatever its status)", len(out.Result.Rows))
	}

	broken := env.ServiceDB(t, "notification")
	sqlDB, _ := broken.DB()
	_ = sqlDB.Close()
	br := gin.New()
	notificationia.Register(br, broken)
	if w := call(br); w.Code < 500 {
		t.Fatalf("a failing database answered %d, want an error", w.Code)
	}
}

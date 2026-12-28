package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeCourse answers the 202 contract (ADR-0048) for enroll and lesson
// completion: the POST answers 202 with a Location, and the status read says
// pending `polls` times before it shows the final state.
func fakeCourse(t *testing.T, final string, polls int32) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var reads atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/enrollments", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Idempotency-Key") == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Location", "/api/v1/enrollments/e1")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"id": "e1", "status": "pending"})
	})
	mux.HandleFunc("GET /api/v1/enrollments/e1", func(w http.ResponseWriter, r *http.Request) {
		st := "pending"
		if reads.Add(1) > polls {
			st = final
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"status": st, "reason": "course_full"})
	})
	mux.HandleFunc("POST /api/v1/enrollments/e1/lessons/{key}/complete", func(w http.ResponseWriter, r *http.Request) {
		st := "recorded"
		if r.PathValue("key") == "last" {
			st = "completing"
		}
		w.Header().Set("Location", "/api/v1/enrollments/e1/progress")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": st})
	})
	mux.HandleFunc("GET /api/v1/enrollments/e1/progress", func(w http.ResponseWriter, r *http.Request) {
		n := reads.Add(1)
		body := map[string]any{"status": "completing", "course_completed": false}
		if n > polls {
			switch final {
			case "completed":
				body = map[string]any{"status": "completed", "course_completed": true}
			default:
				body = map[string]any{"status": "active", "course_completed": false,
					"last_request": map[string]string{"status": final, "reason": "lessons_incomplete"}}
			}
		}
		_ = json.NewEncoder(w).Encode(body)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, &reads
}

func testWorld(base string) *world {
	return &world{
		cfg:    config{AsyncWait: 5 * time.Second, Poll: time.Millisecond},
		course: newClient(base, 5*time.Second),
		runID:  "t",
	}
}

func testOp() *op { return &op{st: newStageState(), start: time.Now()} }

func TestEnrollPollsTheLocationUntilActive(t *testing.T) {
	srv, reads := fakeCourse(t, "active", 3)
	w := testWorld(srv.URL)
	o := testOp()
	e, err := w.enroll(context.Background(), &account{id: "s1"}, &course{id: "c1"}, o)
	if err != nil {
		t.Fatal(err)
	}
	if e.id != "e1" {
		t.Fatalf("id %q, want e1 (from the 202 body)", e.id)
	}
	if reads.Load() != 4 {
		t.Fatalf("%d status reads, want 4 (3 pending, then active)", reads.Load())
	}
	if o.st.retries["enroll_status_pending"] != 3 {
		t.Fatalf("retries %v, want 3 pending polls", o.st.retries)
	}
	for _, m := range []string{"enroll.api", "enroll.e2e"} {
		if len(o.st.samples[m]) != 1 {
			t.Fatalf("%s samples %d, want 1", m, len(o.st.samples[m]))
		}
	}
}

func TestEnrollRejectedIsAnErrorWithItsReason(t *testing.T) {
	srv, _ := fakeCourse(t, "rejected", 1)
	w := testWorld(srv.URL)
	_, err := w.enroll(context.Background(), &account{id: "s1"}, &course{id: "c1"}, testOp())
	if got := errClass(err); got != "enroll_rejected:course_full" {
		t.Fatalf("class %q (err %v), want enroll_rejected:course_full", got, err)
	}
}

func TestOrdinaryLessonDoesNotPoll(t *testing.T) {
	srv, reads := fakeCourse(t, "completed", 0)
	w := testWorld(srv.URL)
	o := testOp()
	e := &enrollment{id: "e1", student: &account{}, course: &course{}}
	if err := w.completeLesson(context.Background(), e, "l1", false, o); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 0 {
		t.Fatalf("%d progress reads for an ordinary lesson, want 0", reads.Load())
	}
	if len(o.st.samples["lesson.api"]) != 1 {
		t.Fatalf("lesson.api not recorded: %v", o.st.samples)
	}
}

func TestLastLessonPollsProgressUntilCourseCompleted(t *testing.T) {
	srv, reads := fakeCourse(t, "completed", 2)
	w := testWorld(srv.URL)
	o := testOp()
	e := &enrollment{id: "e1", student: &account{}, course: &course{}}
	if err := w.completeLesson(context.Background(), e, "last", true, o); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 3 {
		t.Fatalf("%d progress reads, want 3", reads.Load())
	}
	for _, m := range []string{"complete.api", "complete.e2e"} {
		if len(o.st.samples[m]) != 1 {
			t.Fatalf("%s samples %d, want 1", m, len(o.st.samples[m]))
		}
	}
}

func TestLastLessonRefusedIsAnError(t *testing.T) {
	srv, _ := fakeCourse(t, "rejected", 1)
	w := testWorld(srv.URL)
	e := &enrollment{id: "e1", student: &account{}, course: &course{}}
	err := w.completeLesson(context.Background(), e, "last", true, testOp())
	if got := errClass(err); !strings.HasPrefix(got, "complete_rejected") {
		t.Fatalf("class %q (err %v), want complete_rejected:...", got, err)
	}
}

//go:build e2e

package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	temporalclient "go.temporal.io/sdk/client"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// Operational scenarios on the nine-binary harness. A publish is run by three
// binaries: course-api claims the draft and starts the workflow, the
// orchestrator runs the workflow (each step a call to course's internal API),
// and course-worker runs the stale-publish job. "The worker" of the old spec
// is the orchestrator.

// liveCourse is what the public GET /courses/{slug} serves. The public outline
// carries no version id; a version is told apart by its title and its content.
type liveCourse struct {
	Title   string
	Modules int
	Lessons int
}

func (l liveCourse) String() string {
	return fmt.Sprintf("%q with %d modules and %d lessons", l.Title, l.Modules, l.Lessons)
}

func fetchLive(courseURL, slug string) (liveCourse, error) {
	code, raw, err := harness.Do("GET", courseURL+"/api/v1/courses/"+slug, "", nil)
	return parseLive(code, raw, err)
}

func parseLive(code int, raw []byte, err error) (liveCourse, error) {
	if err != nil {
		return liveCourse{}, err
	}
	if code != http.StatusOK {
		return liveCourse{}, fmt.Errorf("HTTP %d %s", code, raw)
	}
	var d struct {
		Title   string `json:"title"`
		Modules []struct {
			Lessons []json.RawMessage `json:"lessons"`
		} `json:"modules"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return liveCourse{}, err
	}
	l := liveCourse{Title: d.Title, Modules: len(d.Modules)}
	for _, m := range d.Modules {
		l.Lessons += len(m.Lessons)
	}
	return l, nil
}

// publishStatus is GET /courses/{id}/publish-status.
type publishStatus struct {
	Status     string `json:"status"`
	FailedStep string `json:"failed_step"`
	Reason     string `json:"reason"`
}

func readPublishStatus(t *testing.T, s *harness.Stack, inst *harness.User, c *harness.Course) publishStatus {
	t.Helper()
	var st publishStatus
	if err := json.Unmarshal(mustGet(t, s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/publish-status", inst.Token), &st); err != nil {
		t.Fatal(err)
	}
	return st
}

// versionID reads the id of a course's version in slot (live or draft).
func versionID(t *testing.T, s *harness.Stack, c *harness.Course, slot string) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := s.DB().Raw(`SELECT id FROM course.course_versions WHERE course_id = ? AND slot = ?`, c.ID, slot).Row().Scan(&id); err != nil {
		t.Fatalf("the %s version of %s: %v", slot, c.Slug, err)
	}
	return id
}

// TestE2E_E12_PublishUnderFault is E12, matrix row E12 (sequence doc, flows 7
// and 8: the publish run and the stale-publish release).
//
// Steps:
//  1. Real Temporal (the shared container), the orchestrator a killable
//     subprocess. The instructor publishes the first version (two lessons) to
//     "live" and fetches GET /courses/{slug}.
//  2. A new draft is made through the API (POST /courses/{id}/draft copies the
//     live version, PATCH /courses/{id}/draft retitles it "... Version 2").
//  3. Fault A, a step failure with no hook in the product: both lessons are
//     deleted from the draft, so the Validate step (never retried) refuses it.
//     POST /courses/{id}/publish?confirm_removals=true (202); wait for
//     publish-status.
//  4. Fault B, a lost run: the draft is repaired through the API (a lesson is
//     added), the orchestrator is kill -9'd, publish is requested (202, the
//     workflow starts on Temporal with nobody to run it), a second click gets
//     the same run back (202 already_running), and the workflow is terminated
//     in Temporal. The draft stays claimed; the stale-publish job releases a
//     claim publishflow.ReleaseAfter (17 minutes) after it was taken, so the
//     test moves publish_started_at back 18 minutes instead of waiting. The
//     orchestrator starts again.
//  5. Fault C, a retry completes it: a second course; the orchestrator is
//     killed, a publish is requested, the orchestrator is started again, and
//     the workflow that waited on Temporal runs to completion.
//
// Assertions:
//   - After Fault A: publish-status is "failed" at the Validate step with the
//     step's own reason (not Temporal's wrapped text); GET /courses/{slug}
//     still serves the first version unchanged; one course.publish_failed event
//     (archived by audit) and no second course_published.
//   - After Fault B: within the job interval the stale claim is released
//     (publish-status failed at step "reconciler", no version claimed) and a
//     new POST /publish returns 202 with a new run; publish-status ends "live"
//     and GET /courses/{slug} now serves version 2.
//   - After Fault C: the course reaches "live" without a second request.
//   - Throughout, the live version was never absent or half-promoted: the
//     public GET is polled every 100 ms and each response is a complete
//     version 1 or a complete version 2 (the right title, module and lesson
//     counts).
func TestE2E_E12_PublishUnderFault(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	course := s.NewCourse(t, inst, 2, 100)
	s.StartPublish(t, inst, course)
	s.WaitPublished(t, inst, course)
	s.WaitSettled(t, time.Minute)

	v1, err := fetchLive(s.CourseURL, course.Slug)
	if err != nil || v1.Lessons != 2 || v1.Modules != 1 || v1.Title != course.Title {
		t.Fatalf("live course after the first publish: %v (err %v), want %q with one module and two lessons", v1, err, course.Title)
	}
	// The events of this course that reached a topic (published by the workflow's
	// last step), counted from the topics.
	eventsOfCourse := func(eventType string) (ids []string) {
		rows, err := s.EventRows()
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if r.EventType == eventType && r.Payload["course_id"] == course.ID.String() {
				ids = append(ids, r.EventID)
			}
		}
		return ids
	}
	publishedEvents := func() int64 { return int64(len(eventsOfCourse("course.course_published"))) }
	publishFailedEvents := func() int64 { return int64(len(eventsOfCourse("course.publish_failed"))) }
	// The event is published by the workflow after the state change committed, so
	// a count is polled until it reaches the wanted value and then held.
	expectEvents := func(label string, count func() int64, want int64) {
		t.Helper()
		harness.Eventually(t, time.Minute, label, func() error {
			if got := count(); got != want {
				return harness.Errf("%d events, want %d", got, want)
			}
			return nil
		})
	}
	expectEvents("course.course_published events after the first publish", publishedEvents, 1)

	// Step 2: a version 2 draft through the API.
	draft := newDraft(t, s, inst, course, "Version 2")

	// The poller: the live version is always a complete v1 or a complete v2.
	var mu sync.Mutex
	var seen = map[string]int{}
	var violations []string
	var v2Lessons = -1 // the lesson count v2 will have once published
	stopPoll := make(chan struct{})
	var poll sync.WaitGroup
	poll.Add(1)
	go func() {
		defer poll.Done()
		for {
			select {
			case <-stopPoll:
				return
			case <-time.After(100 * time.Millisecond):
			}
			l, err := fetchLive(s.CourseURL, course.Slug)
			mu.Lock()
			switch {
			case err != nil:
				violations = append(violations, "the live course was not served: "+err.Error())
			case l.Title == v1.Title:
				seen["v1"]++
				if l != v1 {
					violations = append(violations, "half-changed version 1: "+l.String())
				}
			default:
				seen["v2"]++
				if l.Modules != 1 || l.Lessons != v2Lessons || !strings.HasSuffix(l.Title, "Version 2") {
					violations = append(violations, fmt.Sprintf("incomplete version 2 (want 1 module, %d lessons): %s", v2Lessons, l))
				}
			}
			mu.Unlock()
		}
	}()
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			close(stopPoll)
			poll.Wait()
		})
	}
	defer stop()

	// Step 3: Fault A, no lessons in the draft.
	for _, l := range draft.Lessons {
		if code, body, err := harness.Do("DELETE", s.CourseURL+"/api/v1/lessons/"+l.String(), inst.Token, nil); err != nil || code != http.StatusNoContent {
			t.Fatalf("delete a draft lesson: HTTP %d %s (err %v), want 204", code, body, err)
		}
	}
	s.StartPublish(t, inst, course)
	var status publishStatus
	harness.Eventually(t, 2*time.Minute, "publish-status failed for the empty draft", func() error {
		status = readPublishStatus(t, s, inst, course)
		if status.Status != "failed" {
			return harness.Errf("publish-status %+v", status)
		}
		return nil
	})
	if !strings.Contains(status.Reason, "no lessons") || !strings.Contains(status.FailedStep, "Validate") {
		t.Errorf("publish-status %+v, want the Validate step's own reason (the course has no lessons)", status)
	}
	for _, noise := range []string{"activity error", "ActivityError", "scheduledEventID", "ApplicationError", "(type:"} {
		if strings.Contains(status.Reason, noise) {
			t.Errorf("publish-status reason carries Temporal's wrapper text %q: %s", noise, status.Reason)
		}
	}
	if l, err := fetchLive(s.CourseURL, course.Slug); err != nil || l != v1 {
		t.Errorf("after Fault A the live course is %v (err %v), want version 1 unchanged: %v", l, err, v1)
	}
	expectEvents("course.course_published events after Fault A (none for version 2)", publishedEvents, 1)
	// The failure is an event too (course.publish_failed, described by the
	// Release step), and it reaches the archive.
	var failedEventID string
	harness.Eventually(t, time.Minute, "one course.publish_failed event for the course", func() error {
		ids := eventsOfCourse("course.publish_failed")
		if len(ids) != 1 {
			return harness.Errf("%d publish_failed events on the topic, want 1", len(ids))
		}
		failedEventID = ids[0]
		return nil
	})
	harness.Eventually(t, time.Minute, "the publish_failed event to be archived", func() error {
		if n, err := s.Mongo.ArchivedEvents(failedEventID); err != nil || n != 1 {
			return harness.Errf("archived %d times (err %v), want 1", n, err)
		}
		return nil
	})

	// Step 4: Fault B. Repair the draft through the API, then lose the run.
	addLesson(t, s, inst, draft.Module, 0, "Lesson 1 (v2)")
	mu.Lock()
	v2Lessons = 1
	mu.Unlock()

	killPublishWorkers(s)
	workflowID := publishRaw(t, s, inst, course)
	if st := s.PublishState(t, inst, course); st != "publishing" {
		t.Fatalf("publish-status %q right after the claim with the worker dead, want publishing", st)
	}
	if again := publishRaw(t, s, inst, course); again != workflowID {
		t.Errorf("a second publish while the run holds the draft answered run %s, want the running %s", again, workflowID)
	}
	tc, err := temporalclient.Dial(temporalclient.Options{HostPort: s.TemporalAddr})
	if err != nil {
		t.Fatalf("dial temporal: %v", err)
	}
	defer tc.Close()
	if err := tc.TerminateWorkflow(context.Background(), workflowID, "", "e2e: the run was lost mid-publish"); err != nil {
		t.Fatalf("terminate workflow %s: %v", workflowID, err)
	}
	// The release waits publishflow.ReleaseAfter (17 minutes) from the claim;
	// move the claim back instead of waiting.
	if err := s.DB().Exec(`UPDATE course.course_versions SET publish_started_at = now() - interval '18 minutes' WHERE course_id = ? AND slot = 'draft' AND workflow_id = ?`, course.ID, workflowID).Error; err != nil {
		t.Fatalf("age the claim: %v", err)
	}
	startPublishWorkers(t, s)
	aged := time.Now()
	harness.Eventually(t, 4*time.Minute, "the stale-publish job to release the claim (failed at reconciler)", func() error {
		if st := readPublishStatus(t, s, inst, course); st.Status != "failed" || st.FailedStep != "reconciler" {
			return harness.Errf("publish-status %+v", st)
		}
		return nil
	})
	t.Logf("the stale claim was released %s after it was aged past the 17 minute limit", time.Since(aged).Round(time.Second))
	expectEvents("course.publish_failed events after the job's release (Fault A and the release)", publishFailedEvents, 2)
	if n := s.MustCount(t, `SELECT count(*) FROM course.course_versions WHERE course_id = ? AND workflow_id IS NOT NULL`, course.ID); n != 0 {
		t.Errorf("%d versions are still claimed by a run after the release", n)
	}
	var republished string
	harness.Eventually(t, time.Minute, "a republish to be accepted (202) after the release", func() error {
		code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/courses/"+course.ID.String()+"/publish?confirm_removals=true", inst.Token, nil)
		if err != nil || code != http.StatusAccepted {
			return harness.Errf("POST publish: HTTP %d %s (err %v), want 202", code, body, err)
		}
		var r struct {
			WorkflowID string `json:"workflow_id"`
		}
		_ = json.Unmarshal(body, &r)
		republished = r.WorkflowID
		return nil
	})
	if republished == workflowID {
		t.Errorf("the republish answered the released run %s, want a new run", workflowID)
	}
	s.WaitPublished(t, inst, course)
	harness.Eventually(t, 30*time.Second, "the live course to be version 2", func() error {
		l, err := fetchLive(s.CourseURL, course.Slug)
		if err != nil || !strings.HasSuffix(l.Title, "Version 2") || l.Lessons != 1 {
			return harness.Errf("live course %v (err %v), want the complete version 2", l, err)
		}
		return nil
	})
	expectEvents("course.course_published events after version 2", publishedEvents, 2)

	harness.Eventually(t, 15*time.Second, "the 100 ms poller to observe version 2 a few times", func() error {
		mu.Lock()
		defer mu.Unlock()
		if seen["v2"] < 5 {
			return harness.Errf("%d version 2 responses seen", seen["v2"])
		}
		return nil
	})
	stop()
	mu.Lock()
	t.Logf("live course polled every 100 ms: %d complete version 1 responses, %d complete version 2 responses", seen["v1"], seen["v2"])
	if len(violations) > 0 {
		t.Errorf("the live course was absent or half-promoted %d times; first: %s", len(violations), violations[0])
	}
	if seen["v1"] == 0 || seen["v2"] == 0 {
		t.Errorf("the poller saw %v: it must see both versions to prove the switch was whole", seen)
	}
	mu.Unlock()

	// Step 5: Fault C, the orchestrator is down when the publish is requested
	// and returns: the workflow waited on Temporal.
	other := s.NewCourse(t, inst, 1, 100)
	s.StartPublish(t, inst, other)
	s.WaitPublished(t, inst, other)
	otherDraft := newDraft(t, s, inst, other, "Retry")
	addLesson(t, s, inst, otherDraft.Module, 1, "Lesson 2 (v2)")
	killPublishWorkers(s)
	publishRaw(t, s, inst, other)
	harness.Never(t, 3*time.Second, "the course staying in publishing while no worker runs", func() error {
		if st := s.PublishState(t, inst, other); st != "publishing" {
			return harness.Errf("publish-status %q with the worker dead, want publishing", st)
		}
		return nil
	})
	startPublishWorkers(t, s)
	s.WaitPublished(t, inst, other)
	if l, err := fetchLive(s.CourseURL, other.Slug); err != nil || !strings.HasSuffix(l.Title, "Retry") || l.Lessons != 2 {
		t.Errorf("after Fault C the live course is %v (err %v), want the complete version 2 (two lessons)", l, err)
	}
}

// draftOf is a new draft: its version, its first module and that module's lessons.
type draftOf struct {
	Version uuid.UUID
	Module  uuid.UUID
	Lessons []uuid.UUID
}

// newDraft makes a draft of a live course through the API: POST
// /courses/{id}/draft copies the live version (keys kept), PATCH
// /courses/{id}/draft appends titleSuffix to the title.
func newDraft(t *testing.T, s *harness.Stack, inst *harness.User, c *harness.Course, titleSuffix string) draftOf {
	t.Helper()
	code, raw, err := harness.Do("POST", s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/draft", inst.Token, nil)
	if err != nil || code != http.StatusCreated {
		t.Fatalf("POST /courses/{id}/draft: HTTP %d %s (err %v), want 201", code, raw, err)
	}
	var v struct {
		ID          string `json:"id"`
		Title       string `json:"title"`
		Description string `json:"description"`
		Level       string `json:"level"`
		Modules     []struct {
			ID      string `json:"id"`
			Lessons []struct {
				ID string `json:"id"`
			} `json:"lessons"`
		} `json:"modules"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("draft %s: %v", raw, err)
	}
	// The 201 lists no modules (the response is not loaded with the copy);
	// the owner's view (GET /courses/{id}) has the copied content.
	var view struct {
		Draft *json.RawMessage `json:"draft"`
	}
	if err := json.Unmarshal(mustGet(t, s.CourseURL+"/api/v1/courses/"+c.ID.String(), inst.Token), &view); err != nil || view.Draft == nil {
		t.Fatalf("the owner's view has no draft (err %v)", err)
	}
	if err := json.Unmarshal(*view.Draft, &v); err != nil || len(v.Modules) == 0 {
		t.Fatalf("draft %s: no module (err %v)", *view.Draft, err)
	}
	d := draftOf{Version: uuid.MustParse(v.ID), Module: uuid.MustParse(v.Modules[0].ID)}
	for _, l := range v.Modules[0].Lessons {
		d.Lessons = append(d.Lessons, uuid.MustParse(l.ID))
	}
	if code, raw, err := harness.Do("PATCH", s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/draft", inst.Token, map[string]any{
		"title": v.Title + " " + titleSuffix, "description": v.Description, "level": v.Level,
	}); err != nil || code != http.StatusOK {
		t.Fatalf("PATCH /courses/{id}/draft: HTTP %d %s (err %v), want 200", code, raw, err)
	}
	return d
}

// addLesson adds a text lesson to a draft module at position (201).
func addLesson(t *testing.T, s *harness.Stack, inst *harness.User, module uuid.UUID, position int, title string) {
	t.Helper()
	code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/modules/"+module.String()+"/lessons", inst.Token, map[string]any{
		"title": title, "position": position, "content_type": "text", "content": map[string]string{"body": title},
	})
	if err != nil || code != http.StatusCreated {
		t.Fatalf("add lesson %q: HTTP %d %s (err %v), want 201", title, code, body, err)
	}
}

// publishRaw requests a publish, removals confirmed (202), and returns the
// workflow id (the running one on a second click).
func publishRaw(t *testing.T, s *harness.Stack, inst *harness.User, c *harness.Course) string {
	t.Helper()
	code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/courses/"+c.ID.String()+"/publish?confirm_removals=true", inst.Token, nil)
	if err != nil || code != http.StatusAccepted {
		t.Fatalf("POST publish: HTTP %d %s (err %v), want 202", code, body, err)
	}
	var r struct {
		WorkflowID string `json:"workflow_id"`
	}
	if err := json.Unmarshal(body, &r); err != nil || r.WorkflowID == "" {
		t.Fatalf("publish response %s: no workflow id (%v)", body, err)
	}
	return r.WorkflowID
}

func mustGet(t *testing.T, url, token string) []byte {
	t.Helper()
	code, raw, err := harness.Do("GET", url, token, nil)
	if err != nil || code != http.StatusOK {
		t.Fatalf("GET %s: HTTP %d %s (err %v)", url, code, raw, err)
	}
	return raw
}

// killPublishWorkers is the death of "the worker" of a publish: the orchestrator,
// which hosts the publish workflow and its steps (ADR-0039), with kill -9. The
// stale-publish release job runs in course-worker and keeps running; the release
// workflow it starts waits for the orchestrator.
func killPublishWorkers(s *harness.Stack) {
	s.Kill(harness.OrchestratorWorker)
}

// startPublishWorkers starts the orchestrator again.
func startPublishWorkers(t *testing.T, s *harness.Stack) {
	t.Helper()
	s.Start(t, harness.OrchestratorWorker)
}

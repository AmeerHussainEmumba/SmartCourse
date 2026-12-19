//go:build e2e

package e2e_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/events"
	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// asMap reads a nested BSON document whichever Go type the driver gave it.
func asMap(v any) map[string]any {
	switch d := v.(type) {
	case bson.M:
		return d
	case map[string]any:
		return d
	case bson.D:
		m := map[string]any{}
		for _, e := range d {
			m[e.Key] = e.Value
		}
		return m
	}
	return nil
}

// TestE2E_E13_ArchiveAndAudit is E13, matrix row E13 (Phase 4).
//
// Steps:
//  1. Stack as E01 including MongoDB and the audit-archiver (audit-worker), with a
//     retry budget of 12 attempts and 200 ms to 2 s backoff (about 19 s, long
//     enough to outlast the MongoDB outage in step 6 and short enough to park
//     the poison event of step 4 quickly).
//  2. Drive one example of every event type of the catalogue (events.Types())
//     that a service emits: UserActivated, UserRoleChanged, CoursePublished,
//     CoursePublishFailed (a draft whose lessons were deleted, so the Validate
//     step fails), CourseDeleted (a fourth course deleted), CourseArchived and
//     CourseUnarchived (the second course archived, which withdraws its
//     student, then unarchived), StudentEnrolled, StudentWithdrawn,
//     CourseCompleted, CertificateIssued, CategoryDeleted (an admin creates
//     and deletes a category). progress.lesson_completed is still in
//     the catalogue but no longer emitted (an ordinary lesson is one
//     transaction with no event): asserted absent.
//  3. Wait for every consumer group's lag to reach 0 and note the document
//     count of the events collection.
//  4. Replay by id (admin) a handled event (not parked: 404, nothing changes)
//     and a parked one (a poison event fixed and replayed: 202), and
//     re-produce one record twice.
//  5. Restart audit-worker gracefully (SIGTERM) and drive one more event.
//  6. Stop MongoDB, enroll a student, start MongoDB.
//
// Assertions:
//   - The MongoDB events collection has exactly one document per event id for
//     every published event (all eleven types are present), each with its schema id
//     (equal to the id in the Kafka record's frame, so it stays interpretable,
//     RFC 6.8), the aggregate id, the schema subject, and the actor id when the
//     event had one. The topic, key, partition and offset of the record are
//     asserted in their own subtest.
//   - audit_log follows audit-archiver's auditSpec: role change, publish,
//     publish failure, archive, unarchive, delete and certificate issuance
//     (and an instructor's removal of a student, not driven here). Each
//     driven one has an entry (the role change with the acting admin),
//     nothing else is audited from the events (not a student's own
//     withdrawal, not the withdrawal an archive causes), the category delete
//     is also on GET /admin/audit-log with the admin as actor, and the admin
//     replay has its own entry (own subtest).
//   - After step 4 the events document count is unchanged (replay and duplicate
//     delivery do not duplicate the archive).
//   - After a graceful restart of audit-worker the archive is complete and holds
//     the new event once.
//   - With MongoDB stopped, the enrollment is 201, analytics counts it, its
//     mail is delivered and only the audit-archiver's lag grows; after MongoDB
//     returns the archive catches up and holds the event once.
func TestE2E_E13_ArchiveAndAudit(t *testing.T) {
	const budget = 12
	s := harness.Start(t, harness.Options{WorkerEnv: map[string]string{
		"KAFKA_CONSUMER_MAX_ATTEMPTS": fmt.Sprint(budget),
		"KAFKA_CONSUMER_BACKOFF_BASE": "200ms",
		"KAFKA_CONSUMER_BACKOFF_MAX":  "2s",
	}})
	admin := s.Login(t, s.AdminEmail())
	inst := s.NewInstructor(t) // user_activated, user_role_changed (by the admin)
	a, b, c := s.NewStudentNamed(t, "Alice"), s.NewStudentNamed(t, "Bob"), s.NewStudentNamed(t, "Carol")
	course1 := s.PublishedCourse(t, inst, 1) // course_published
	course2 := s.PublishedCourse(t, inst, 1)
	// CoursePublishFailed: a published course gets a version 2 draft with no
	// lessons (the API cannot create one, see E12), and publishing it fails in
	// the validation activity.
	course3 := s.PublishedCourse(t, inst, 1)
	draft3 := newDraft(t, s, inst, course3, "Failing")
	for _, l := range draft3.Lessons {
		if code, body, err := harness.Do("DELETE", s.CourseURL+"/api/v1/lessons/"+l.String(), inst.Token, nil); err != nil || code != http.StatusNoContent {
			t.Fatalf("delete a draft lesson: HTTP %d %s (err %v), want 204", code, body, err)
		}
	}
	s.StartPublish(t, inst, course3)
	harness.Eventually(t, 2*time.Minute, "publish-status failed for the draft without lessons", func() error {
		if st := s.PublishState(t, inst, course3); !strings.HasPrefix(st, "failed") {
			return harness.Errf("publish-status %q", st)
		}
		return nil
	})
	// CourseDeleted: a fourth course is deleted.
	course4 := s.PublishedCourse(t, inst, 1)
	if code, body, err := harness.Do("DELETE", s.CourseURL+"/api/v1/courses/"+course4.ID.String(), inst.Token, nil); err != nil || code != http.StatusAccepted {
		t.Fatalf("delete course: HTTP %d %s (err %v), want 202", code, body, err)
	}
	harness.Eventually(t, 2*time.Minute, "the deleted course's row to be gone", func() error {
		if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ?`, course4.ID); n != 0 {
			return harness.Errf("course row still there")
		}
		return nil
	})
	// CategoryDeleted: the admin creates a category and deletes it (DR-031).
	var category struct{ ID string }
	if code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/admin/categories", admin.Token, map[string]string{"name": "E13 " + uuid.NewString()[:8]}); err != nil || code != http.StatusCreated {
		t.Fatalf("create category: HTTP %d %s (err %v), want 201", code, body, err)
	} else if err := json.Unmarshal(body, &category); err != nil || category.ID == "" {
		t.Fatalf("create category answer %s (err %v)", body, err)
	}
	if code, body, err := harness.Do("DELETE", s.CourseURL+"/api/v1/admin/categories/"+category.ID, admin.Token, nil); err != nil || code != http.StatusNoContent {
		t.Fatalf("delete category: HTTP %d %s (err %v), want 204", code, body, err)
	}
	s.WaitSettled(t, time.Minute)
	enrA := s.Enroll(t, a, course1)
	s.CompleteAll(t, a, enrA) // course_completed
	enrB := s.Enroll(t, b, course1)
	s.Withdraw(t, b, enrB) // student_withdrawn
	s.Enroll(t, c, course2)
	if code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/courses/"+course2.ID.String()+"/archive", inst.Token, nil); err != nil || code != http.StatusAccepted {
		t.Fatalf("archive course: HTTP %d %s (err %v), want 202", code, body, err) // course_archived, then the archive run withdraws C
	}
	// The archive run withdraws the course's students (StudentWithdrawn, reason
	// archived) after course_archived.
	harness.Eventually(t, time.Minute, "the withdrawal caused by the archive", func() error {
		if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ? AND withdrawn_at IS NOT NULL`, course2.ID); n != 1 {
			return harness.Errf("%d withdrawn enrollments in the archived course, want 1", n)
		}
		return nil
	})
	// CourseUnarchived: once the archive run has let go of the course (409 until then).
	harness.Eventually(t, time.Minute, "the unarchive to answer 200", func() error {
		code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/courses/"+course2.ID.String()+"/unarchive", inst.Token, nil)
		if err != nil || code != http.StatusOK {
			return harness.Errf("HTTP %d %s (err %v)", code, body, err)
		}
		return nil
	})
	s.WaitSettled(t, time.Minute)

	type eventRow struct {
		EventID, EventType, AggregateID string
		ActorID                         *string
	}
	readEvents := func() []eventRow {
		recs, err := s.EventRows()
		if err != nil {
			t.Fatal(err)
		}
		var rows []eventRow
		for _, r := range recs {
			row := eventRow{EventID: r.EventID, EventType: r.EventType, AggregateID: r.AggregateID}
			if r.ActorID != "" {
				a := r.ActorID
				row.ActorID = &a
			}
			rows = append(rows, row)
		}
		return rows
	}
	rows := readEvents()
	eventIDs := func() []string {
		var ids []string
		for _, r := range readEvents() {
			ids = append(ids, r.EventID)
		}
		return ids
	}
	harness.Eventually(t, time.Minute, "every event archived exactly once", archiveCompleteWith(s, eventIDs))

	t.Run("one document per event with its schema id", func(t *testing.T) {
		recs, err := s.ReadTopics(harness.EventTopics...)
		if err != nil {
			t.Fatal(err)
		}
		byEvent := map[string]harness.KRecord{}
		for _, r := range recs {
			byEvent[r.EventID()] = r
		}
		types := map[string]int{}
		for _, r := range rows {
			types[r.EventType]++
			docs, err := s.Mongo.Find("events", bson.M{"_id": r.EventID})
			if err != nil || len(docs) != 1 {
				t.Errorf("event %s (%s): %d archive documents (err %v), want 1", r.EventID, r.EventType, len(docs), err)
				continue
			}
			doc := docs[0]
			if doc["event_type"] != r.EventType {
				t.Errorf("event %s archived as %v, want %s", r.EventID, doc["event_type"], r.EventType)
			}
			if doc["aggregate_id"] != r.AggregateID {
				t.Errorf("event %s: aggregate_id %v, want %s", r.EventID, doc["aggregate_id"], r.AggregateID)
			}
			_, frameID, err := byEvent[r.EventID].Envelope()
			if err != nil {
				t.Errorf("event %s: %v", r.EventID, err)
				continue
			}
			if schemaID, _ := doc["schema_id"].(int32); schemaID == 0 || uint32(schemaID) != frameID {
				t.Errorf("event %s (%s): archived schema_id %v, the record's frame carries %d", r.EventID, r.EventType, doc["schema_id"], frameID)
			}
			h := asMap(doc["headers"])
			if want, ok := events.Lookup(r.EventType); ok && h["schema_subject"] != want.Subject() {
				t.Errorf("event %s: schema_subject %v, want %s", r.EventID, h["schema_subject"], want.Subject())
			}
			if r.ActorID != nil && h["actor_id"] != *r.ActorID {
				t.Errorf("event %s (%s): actor_id %v, want %s", r.EventID, r.EventType, h["actor_id"], *r.ActorID)
			}
		}
		for _, ty := range events.Types() {
			if ty.EventType == "progress.lesson_completed" {
				// Still in the catalogue, but the redesign emits no event for an
				// ordinary lesson (core/course/README.md, Enrollment: "no event").
				if types[ty.EventType] != 0 {
					t.Errorf("%d progress.lesson_completed events on the topics, want none", types[ty.EventType])
				}
				continue
			}
			if strings.HasPrefix(ty.EventType, "resync.") {
				// Repair copies sent only by the stats check (E08), and the
				// audit-archiver does not archive them (core/audit/README.md).
				continue
			}
			if types[ty.EventType] == 0 {
				t.Errorf("the catalogue type %s was not driven or is not on a topic", ty.EventType)
			}
		}
	})

	t.Run("kafka coordinates", func(t *testing.T) {
		docs, err := s.Mongo.Find("events", bson.M{"_id": rows[0].EventID})
		if err != nil || len(docs) != 1 {
			t.Fatalf("archive document: %d (err %v)", len(docs), err)
		}
		h := asMap(docs[0]["headers"])
		var missing []string
		for _, f := range []string{"topic", "key", "partition", "offset"} {
			_, top := docs[0][f]
			_, hdr := h[f]
			if !top && !hdr {
				missing = append(missing, f)
			}
		}
		if len(missing) > 0 {
			t.Errorf("PRODUCT DEFECT: the archive document has no %s of the Kafka record (core/audit/archive eventDoc); E13's spec and RFC 6.8 ask for the topic, key, partition and offset. Document keys: %v, headers: %v", strings.Join(missing, ", "), keysOf(docs[0]), keysOf(h))
		}
	})

	t.Run("audit_log", func(t *testing.T) {
		// The audited event types (core/audit/README.md, "What is audited").
		// enrollment.student_withdrawn is audited only with reason "removed"
		// (an instructor removing a student), which this scenario does not
		// drive: B's own withdrawal and the one the archive causes are not
		// audited (TestE2E_E15_AuditLogEndpoint covers the removal).
		audited := []string{
			"identity.user_role_changed", "course.course_published", "course.course_archived",
			"course.course_unarchived", "course.course_deleted",
			"course.publish_failed", "progress.certificate_issued", "course.category_deleted",
		}
		var auditable int64
		for _, action := range audited {
			var want int64
			for _, r := range rows {
				if r.EventType == action {
					want++
				}
			}
			if want == 0 {
				t.Errorf("the scenario drove no %s event", action)
			}
			auditable += want
			harness.Eventually(t, 30*time.Second, "audit_log entries for "+action, func() error {
				docs, err := s.Mongo.Find("audit_log", bson.M{"action": action})
				if err != nil || int64(len(docs)) != want {
					return harness.Errf("%d audit entries for %s (err %v), want %d", len(docs), action, err, want)
				}
				return nil
			})
		}
		if docs, err := s.Mongo.Find("audit_log", bson.M{"action": "identity.user_role_changed", "resource_id": inst.ID.String()}); err != nil || len(docs) != 1 {
			t.Errorf("%d audit entries for the instructor's role change (err %v), want 1", len(docs), err)
		} else if got := docs[0]["actor_id"]; got != admin.ID.String() {
			t.Errorf("role change audited with actor %v, want the admin %s", got, admin.ID)
		}
		for _, want := range []struct{ action, resource string }{
			{"course.course_published", course1.ID.String()},
			{"course.course_archived", course2.ID.String()},
			{"course.publish_failed", course3.ID.String()},
			{"course.course_unarchived", course2.ID.String()},
			{"course.course_deleted", course4.ID.String()},
			{"course.category_deleted", category.ID},
		} {
			if docs, err := s.Mongo.Find("audit_log", bson.M{"action": want.action, "resource_id": want.resource}); err != nil || len(docs) != 1 {
				t.Errorf("%d audit entries for %s of %s (err %v), want 1", len(docs), want.action, want.resource, err)
			}
		}
		if docs, err := s.Mongo.Find("audit_log", bson.M{"action": "course.category_deleted", "resource_id": category.ID}); err == nil && len(docs) == 1 && docs[0]["actor_id"] != admin.ID.String() {
			t.Errorf("category delete audited with actor %v, want the admin %s", docs[0]["actor_id"], admin.ID)
		}
		// The admin's audit-log endpoint shows the category delete too.
		if code, items, _, raw := auditPage(t, s, admin.Token, "resource="+category.ID); code != http.StatusOK || len(items) != 1 ||
			items[0].Action != "course.category_deleted" || items[0].ActorID != admin.ID.String() {
			t.Errorf("GET /admin/audit-log?resource=<category>: HTTP %d %s, want one course.category_deleted by the admin", code, raw)
		}
		// Every other event type is archived only: nothing else is audited.
		if n, err := s.Mongo.Count("audit_log", nil); err != nil || n != auditable {
			t.Errorf("audit_log holds %d entries (err %v), want %d (one per role change, publish, publish failure, archive, unarchive, delete and certificate)", n, err, auditable)
		}
	})

	// Step 4: replay and duplicate delivery change nothing in the archive.
	producer := s.NewEventProducer(t)
	poison := producePoisonCompletion(t, s, producer, enrA, course1.ID)
	poisonID := poison.EventID
	harness.Eventually(t, time.Minute, "the poison event parked", func() error {
		if docs, err := s.Mongo.FailedEvents(poisonID); err != nil || len(docs) != 1 {
			return harness.Errf("%d failed_events documents (err %v), want 1", len(docs), err)
		}
		return nil
	})
	s.WaitSettled(t, time.Minute)
	rows = readEvents() // the poison event was produced by the test: it is archived too
	harness.Eventually(t, time.Minute, "the poison event archived once", func() error {
		if n, err := s.Mongo.ArchivedEvents(poisonID); err != nil || n != 1 {
			return harness.Errf("poison event archived %d times (err %v), want 1", n, err)
		}
		return nil
	})
	before, err := s.Mongo.Count("events", nil)
	if err != nil {
		t.Fatal(err)
	}
	if code, _, raw := s.ReplayFailedEvent(t, rows[0].EventID); code != http.StatusNotFound {
		t.Errorf("replay of a handled (never parked) event: HTTP %d %s, want 404", code, raw)
	}
	poison.Fix(t, s)
	if code, res, raw := s.ReplayFailedEvent(t, poisonID); code != http.StatusAccepted || res == nil || !res.Replayed {
		t.Fatalf("replay of the parked event: HTTP %d %s, want 202 replayed", code, raw)
	}
	recs, err := s.ReadTopic("enrollment.events")
	if err != nil || len(recs) == 0 {
		t.Fatalf("read enrollment.events: %d records (err %v)", len(recs), err)
	}
	producer.Redeliver(t, recs[0])
	producer.Redeliver(t, recs[0])
	s.WaitSettled(t, time.Minute)
	harness.Never(t, 3*time.Second, "the archive count after replay and duplicate delivery", func() error {
		if n, err := s.Mongo.Count("events", nil); err != nil || n != before {
			return harness.Errf("events collection holds %d documents (err %v), was %d before the replay and the duplicates", n, err, before)
		}
		return nil
	})
	t.Run("the admin replay is audited", func(t *testing.T) {
		docs, err := s.Mongo.Find("audit_log", bson.M{"action": "failed_event_replayed", "resource_id": poisonID})
		if err != nil {
			t.Fatal(err)
		}
		if len(docs) == 0 {
			t.Errorf("PRODUCT DEFECT: the admin replay of %s left no audit_log entry (audit-api writes failed_event_replayed per attempt and consumer); E13 asks for an entry for each administrative action driven, role change and replay", poisonID)
		}
	})

	// Step 5: a graceful restart, then one more event.
	s.Stop(harness.AuditWorker)
	if s.Proc(harness.AuditWorker).Running() {
		t.Fatal("audit-worker did not stop on SIGTERM")
	}
	s.Start(t, harness.AuditWorker)
	d := s.NewStudentNamed(t, "Dora")
	enrD := s.Enroll(t, d, course1)
	harness.Eventually(t, 5*time.Minute, "the restarted audit-worker to archive the new events", func() error {
		return archiveCompleteWith(s, eventIDs, poisonID)()
	})
	evD, err := s.EventIDFor("enrollment.student_enrolled", "enrollment_id", enrD.String())
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.Mongo.ArchivedEvents(evD); err != nil || n != 1 {
		t.Errorf("the event after the restart is archived %d times (err %v), want 1", n, err)
	}
	s.WaitSettled(t, 2*time.Minute)

	// Step 6: MongoDB down, then up.
	e := s.NewStudentNamed(t, "Erin")
	s.WaitSettled(t, time.Minute)
	statsBefore := s.CourseStatsFor(t, inst, course1)
	s.StopMongo(t)
	enrE := s.Enroll(t, e, course1) // 201 with MongoDB down
	var evE string
	harness.Eventually(t, time.Minute, "the StudentEnrolled event on its topic", func() error {
		var err error
		evE, err = s.EventIDFor("enrollment.student_enrolled", "enrollment_id", enrE.String())
		return err
	})
	harness.Eventually(t, time.Minute, "analytics and Mailpit to process the enrollment with MongoDB down", func() error {
		if cs := s.CourseStatsFor(t, inst, course1); cs.TotalEnrollments != statsBefore.TotalEnrollments+1 {
			return harness.Errf("course stats %+v, want %d enrollments", cs, statsBefore.TotalEnrollments+1)
		}
		if msgs, err := s.Mailpit.MessagesToWithSubject(e.Email, "enrolled"); err != nil || len(msgs) != 1 {
			return harness.Errf("%d enrollment mails (err %v), want 1", len(msgs), err)
		}
		return nil
	})
	harness.Eventually(t, time.Minute, "the audit-archiver's lag to grow while the others are at 0", func() error {
		lag, err := s.ConsumerLag("audit-archiver")
		if err != nil || lag < 1 {
			return harness.Errf("audit-archiver lag %d (err %v), want at least 1", lag, err)
		}
		for _, g := range []string{"analytics-aggregator", "notification-dispatcher"} {
			if l, err := s.ConsumerLag(g); err != nil || l != 0 {
				return harness.Errf("group %s lag %d (err %v), want 0", g, l, err)
			}
		}
		return nil
	})
	s.StartMongo(t)
	harness.Eventually(t, 3*time.Minute, "the archive to catch up after MongoDB returned", func() error {
		if n, err := s.Mongo.ArchivedEvents(evE); err != nil || n != 1 {
			return harness.Errf("the event from the outage is archived %d times (err %v), want 1", n, err)
		}
		return nil
	})
	s.WaitSettled(t, 2*time.Minute)
	harness.Eventually(t, time.Minute, "the archive to be complete and single", archiveCompleteWith(s, eventIDs, poisonID))
}

// auditItem is one item of GET /api/v1/admin/audit-log.
type auditItem struct {
	ID           string         `json:"id"`
	ActorID      string         `json:"actor_id"`
	Action       string         `json:"action"`
	ResourceType string         `json:"resource_type"`
	ResourceID   string         `json:"resource_id"`
	At           time.Time      `json:"at"`
	After        map[string]any `json:"after"`
	EventID      string         `json:"event_id"`
}

// auditPage reads one page of the audit log as token; query is the raw query
// string. It returns the status, the items and the next cursor.
func auditPage(t *testing.T, s *harness.Stack, token, query string) (int, []auditItem, string, []byte) {
	t.Helper()
	code, raw, err := harness.Do("GET", s.AuditURL+"/api/v1/admin/audit-log?"+query, token, nil)
	if err != nil {
		t.Fatalf("GET audit-log?%s: %v", query, err)
	}
	if code != http.StatusOK {
		return code, nil, "", raw
	}
	var page struct {
		Items      []auditItem `json:"items"`
		NextCursor string      `json:"next_cursor"`
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatalf("decode audit-log page %s: %v", raw, err)
	}
	return code, page.Items, page.NextCursor, raw
}

// TestE2E_E15_AuditLogEndpoint covers GET /api/v1/admin/audit-log (audit-api,
// redesign PR 10).
//
// Steps:
//  1. Stack as E01. The admin promotes a newly registered user (with a
//     unique full name) to instructor: identity.user_role_changed.
//  2. The instructor publishes a course: course.course_published.
//  3. Two students enroll; the instructor removes the first
//     (DELETE /courses/{id}/students/{studentId}: student_withdrawn with
//     reason removed); the second withdraws on their own.
//  4. Wait until every consumer group is at lag 0 (audit-worker writes the
//     records asynchronously).
//
// Assertions:
//   - actor=<admin>: the role change of the instructor, resource type user,
//     its event id; its after holds the role but no email and no full name.
//   - actor=<instructor>: exactly the removal (newest) and the publish, newest
//     first; resource=<course> holds the publish, resource=<removed
//     enrollment> the removal (resource type enrollment, reason removed).
//   - The self-withdrawal is not audited: nothing for actor=<second student>
//     or resource=<its enrollment>.
//   - limit=1 pages through the instructor's two records: two pages, one item
//     each, distinct, newest first, then nothing.
//   - A student and an instructor get 403 forbidden.
func TestE2E_E15_AuditLogEndpoint(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	admin := s.Login(t, s.AdminEmail())

	// Step 1: a role change by the admin, of a user with a unique name.
	fullName := "Auditee " + uuid.NewString()[:8]
	email := fmt.Sprintf("auditee-%s@e2e.example.test", uuid.NewString()[:8])
	s.Register(t, email, fullName)
	u := s.Login(t, email)
	if code, body, err := harness.Do("PATCH", s.IdentityURL+"/api/v1/admin/users/"+u.ID.String()+"/role", admin.Token,
		map[string]string{"role": "instructor", "status": "active"}); err != nil || code != http.StatusOK {
		t.Fatalf("promote to instructor: HTTP %d %s (err %v)", code, body, err)
	}
	inst := s.Login(t, email)

	// Steps 2 and 3.
	course := s.PublishedCourse(t, inst, 1)
	removed, leaver := s.NewStudentNamed(t, "Removed"), s.NewStudentNamed(t, "Leaver")
	enrRemoved := s.Enroll(t, removed, course)
	enrLeaver := s.Enroll(t, leaver, course)
	s.WaitSettled(t, time.Minute)
	if code, body, err := harness.Do("DELETE", s.CourseURL+"/api/v1/courses/"+course.ID.String()+"/students/"+removed.ID.String(), inst.Token, nil); err != nil || code != http.StatusOK {
		t.Fatalf("the instructor removes a student: HTTP %d %s (err %v), want 200", code, body, err)
	}
	s.Withdraw(t, leaver, enrLeaver)
	s.WaitSettled(t, 2*time.Minute)

	// The admin's role change (polled: audit-worker writes it asynchronously).
	var roleChange auditItem
	harness.Eventually(t, time.Minute, "the role change in the audit log", func() error {
		code, items, _, raw := auditPage(t, s, admin.Token, "actor="+admin.ID.String()+"&limit=100")
		if code != http.StatusOK {
			return harness.Errf("HTTP %d %s", code, raw)
		}
		for _, it := range items {
			if it.Action == "identity.user_role_changed" && it.ResourceID == inst.ID.String() {
				roleChange = it
				return nil
			}
		}
		return harness.Errf("no role change of %s among %d records", inst.ID, len(items))
	})
	if roleChange.ActorID != admin.ID.String() || roleChange.ResourceType != "user" || roleChange.EventID == "" || roleChange.At.IsZero() {
		t.Errorf("role change record %+v, want actor %s, resource type user, an event id and a time", roleChange, admin.ID)
	}
	if roleChange.After["role"] != "instructor" {
		t.Errorf("role change after %v, want role instructor", roleChange.After)
	}
	afterJSON, _ := json.Marshal(roleChange.After)
	for _, k := range []string{"email", "full_name"} {
		if _, ok := roleChange.After[k]; ok {
			t.Errorf("role change after holds %q: %s", k, afterJSON)
		}
	}
	if strings.Contains(string(afterJSON), email) || strings.Contains(string(afterJSON), fullName) {
		t.Errorf("role change after holds the user's email or full name: %s", afterJSON)
	}

	// The instructor's records: the removal and the publish, newest first.
	var instItems []auditItem
	harness.Eventually(t, time.Minute, "the instructor's publish and removal in the audit log", func() error {
		code, items, _, raw := auditPage(t, s, admin.Token, "actor="+inst.ID.String()+"&limit=100")
		if code != http.StatusOK {
			return harness.Errf("HTTP %d %s", code, raw)
		}
		instItems = items
		if len(items) != 2 {
			return harness.Errf("%d records for the instructor, want 2: %s", len(items), raw)
		}
		return nil
	})
	if a := instItems[0]; a.Action != "enrollment.student_withdrawn" || a.ResourceType != "enrollment" || a.ResourceID != enrRemoved.String() || a.After["reason"] != "removed" {
		t.Errorf("newest instructor record %+v, want the removal of enrollment %s (reason removed)", a, enrRemoved)
	}
	if a := instItems[1]; a.Action != "course.course_published" || a.ResourceType != "course" || a.ResourceID != course.ID.String() {
		t.Errorf("older instructor record %+v, want the publish of course %s", a, course.ID)
	}
	if len(instItems) == 2 && instItems[0].At.Before(instItems[1].At) {
		t.Errorf("records not newest first: %v then %v", instItems[0].At, instItems[1].At)
	}
	for _, r := range instItems {
		if b, _ := json.Marshal(r.After); strings.Contains(string(b), "email") || strings.Contains(string(b), "full_name") {
			t.Errorf("%s after holds personal fields: %s", r.Action, b)
		}
	}

	// Filter by resource.
	for _, want := range []struct{ resource, action string }{
		{course.ID.String(), "course.course_published"},
		{enrRemoved.String(), "enrollment.student_withdrawn"},
	} {
		code, items, _, raw := auditPage(t, s, admin.Token, "resource="+want.resource)
		if code != http.StatusOK {
			t.Errorf("resource=%s: HTTP %d %s", want.resource, code, raw)
			continue
		}
		found := false
		for _, it := range items {
			if it.ResourceID != want.resource {
				t.Errorf("resource=%s returned a record about %s", want.resource, it.ResourceID)
			}
			found = found || it.Action == want.action
		}
		if !found {
			t.Errorf("resource=%s: no %s record in %s", want.resource, want.action, raw)
		}
	}

	// The student's own withdrawal is not audited (the stack is settled).
	for _, q := range []string{"actor=" + leaver.ID.String(), "resource=" + enrLeaver.String()} {
		if code, items, _, raw := auditPage(t, s, admin.Token, q); code != http.StatusOK || len(items) != 0 {
			t.Errorf("%s: HTTP %d %s, want 200 with no records (a self-withdrawal is not audited)", q, code, raw)
		}
	}

	// Paging with limit=1 through the instructor's two records.
	t.Run("paging", func(t *testing.T) {
		var got []auditItem
		cursor := ""
		for page := 0; page < 4; page++ {
			q := "actor=" + inst.ID.String() + "&limit=1"
			if cursor != "" {
				q += "&cursor=" + url.QueryEscape(cursor)
			}
			code, items, next, raw := auditPage(t, s, admin.Token, q)
			if code != http.StatusOK || len(items) > 1 {
				t.Fatalf("page %d: HTTP %d %s, want 200 with at most one item", page+1, code, raw)
			}
			got = append(got, items...)
			if next == "" {
				break
			}
			cursor = next
		}
		if len(got) != 2 || got[0].ID == got[1].ID || got[0].ID != instItems[0].ID || got[1].ID != instItems[1].ID {
			t.Errorf("paging with limit=1 returned %+v, want the two records %+v in that order", got, instItems)
		}
	})

	t.Run("non-admins are refused", func(t *testing.T) {
		for _, who := range []*harness.User{removed, inst} {
			code, raw, err := harness.Do("GET", s.AuditURL+"/api/v1/admin/audit-log", who.Token, nil)
			if err != nil || code != http.StatusForbidden || !strings.Contains(string(raw), `"forbidden"`) {
				t.Errorf("audit-log as %s: HTTP %d %s (err %v), want 403 forbidden", who.Email, code, raw, err)
			}
		}
	})
}

// archiveCompleteWith asserts that every event on the topics, and the extra ids
// (events the test produced itself), is archived once and that the collection holds
// nothing else.
func archiveCompleteWith(s *harness.Stack, eventIDs func() []string, extra ...string) func() error {
	return func() error {
		// The extra ids are produced straight onto a topic by the test, so they are
		// on the topics too: count each id once.
		var ids []string
		seen := map[string]bool{}
		for _, id := range append(eventIDs(), extra...) {
			if !seen[id] {
				seen[id] = true
				ids = append(ids, id)
			}
		}
		for _, id := range ids {
			if n, err := s.Mongo.ArchivedEvents(id); err != nil || n != 1 {
				return harness.Errf("event %s archived %d times (err %v), want 1", id, n, err)
			}
		}
		if total, err := s.Mongo.Count("events", nil); err != nil || total != int64(len(ids)) {
			return harness.Errf("events collection holds %d documents (err %v), want %d", total, err, len(ids))
		}
		return nil
	}
}

// TestE2E_E16_DemotionArchivesPromotionUnarchives covers DR-036: an admin's
// demotion of an active instructor archives their live courses as the system,
// and a promotion back unarchives exactly those.
//
// Steps:
//  1. Stack as E01. An instructor publishes two courses, Live and Own; a
//     student enrolls in Live. The instructor archives Own themselves.
//  2. The admin demotes the instructor to student
//     (PATCH /admin/users/{id}/role, status active).
//  3. The admin promotes the user back to instructor.
//  4. The admin replays a parked course side of the old demotion.
//
// Assertions:
//   - After the demotion: Live is archived with archive_cause demoted and its
//     claim cleared, it is gone from the catalogue (outline 404, not in
//     GET /courses), the student's enrollment is withdrawn, with one
//     student_withdrawn of reason archived, and Live has one course_archived.
//     Own is still archived with no archive_cause.
//   - After the promotion: Live is unarchived (archive_cause cleared, outline
//     200, back in GET /courses, one course_unarchived); the student stays
//     withdrawn (enrollment status withdrawn, still one withdrawal); Own stays
//     archived (outline 404, no course_unarchived, still one course_archived).
//   - Step 4: a parked course side of the old demotion (a failed_events
//     record as the orchestrator writes it after an hour of held courses) is
//     replayed by the admin: 202 replayed naming role-change-courses-<user>,
//     the rerun is a new run (its run id differs from the promotion's course
//     side) and completes in Temporal, the record is replayed and audited
//     with the workflow id, and Live stays live (the older change stops).
func TestE2E_E16_DemotionArchivesPromotionUnarchives(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	admin := s.Login(t, s.AdminEmail())
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	live := s.PublishedCourse(t, inst, 1)
	own := s.PublishedCourse(t, inst, 1)
	enr := s.Enroll(t, student, live)
	s.Archive(t, inst, own)

	// outline answers the public outline's status for c.
	outline := func(c *harness.Course) int {
		code, _, err := harness.Do("GET", s.CourseURL+"/api/v1/courses/"+c.Slug, "", nil)
		if err != nil {
			t.Fatalf("GET outline of %s: %v", c.ID, err)
		}
		return code
	}
	// listed says whether c is on the first catalogue page (the stack holds
	// only this scenario's two courses).
	listed := func(c *harness.Course) bool {
		code, raw, err := harness.Do("GET", s.CourseURL+"/api/v1/courses?limit=100", "", nil)
		if err != nil || code != http.StatusOK {
			t.Fatalf("GET /courses: HTTP %d %s (err %v)", code, raw, err)
		}
		var p struct {
			Items []struct {
				ID string `json:"id"`
			} `json:"items"`
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			t.Fatalf("decode /courses %s: %v", raw, err)
		}
		for _, it := range p.Items {
			if it.ID == c.ID.String() {
				return true
			}
		}
		return false
	}
	// state reads a course's archive columns: archived, its cause ("" for
	// NULL), and whether a lifecycle run still claims it.
	state := func(c *harness.Course) (archived bool, cause string, claimed bool) {
		var row struct {
			Archived bool
			Cause    *string
			Claimed  bool
		}
		if err := s.DB().Raw(`SELECT archived_at IS NOT NULL AS archived, archive_cause AS cause, lifecycle_workflow_id IS NOT NULL AS claimed
			FROM course.courses WHERE id = ?`, c.ID).Scan(&row).Error; err != nil {
			t.Fatalf("read course %s: %v", c.ID, err)
		}
		if row.Cause != nil {
			cause = *row.Cause
		}
		return row.Archived, cause, row.Claimed
	}
	harness.Eventually(t, time.Minute, "the owner's archive to finish", func() error {
		if archived, cause, claimed := state(own); !archived || cause != "" || claimed {
			return harness.Errf("own course: archived %v cause %q claimed %v", archived, cause, claimed)
		}
		return nil
	})
	s.WaitSettled(t, time.Minute)

	// Step 2: the demotion.
	changeRole(t, s, admin.Token, inst.ID, "student", "active")
	harness.Eventually(t, 3*time.Minute, "the demotion to archive the live course", func() error {
		if archived, cause, claimed := state(live); !archived || cause != "demoted" || claimed {
			return harness.Errf("live course: archived %v cause %q claimed %v, want archived, demoted, unclaimed", archived, cause, claimed)
		}
		if outline(live) != http.StatusNotFound || listed(live) {
			return harness.Errf("live course still in the catalogue")
		}
		return nil
	})
	s.WaitEnrollment(t, student, enr, "withdrawn")
	s.WaitSettled(t, time.Minute)
	if w := eventsOf(t, s, "enrollment.student_withdrawn", "student_id", student.ID.String()); len(w) != 1 || w[0].Payload["reason"] != "archived" {
		t.Errorf("the student's withdrawals after the demotion: %+v, want one with reason archived", w)
	}
	if n := len(eventsOf(t, s, "course.course_archived", "course_id", live.ID.String())); n != 1 {
		t.Errorf("%d course_archived events for the live course, want 1", n)
	}
	if archived, cause, _ := state(own); !archived || cause != "" {
		t.Errorf("own course after the demotion: archived %v cause %q, want archived with no cause", archived, cause)
	}

	// Step 3: the promotion back.
	changeRole(t, s, admin.Token, inst.ID, "instructor", "active")
	harness.Eventually(t, 3*time.Minute, "the promotion to unarchive the live course", func() error {
		if archived, cause, claimed := state(live); archived || cause != "" || claimed {
			return harness.Errf("live course: archived %v cause %q claimed %v, want live, no cause, unclaimed", archived, cause, claimed)
		}
		if outline(live) != http.StatusOK || !listed(live) {
			return harness.Errf("live course not back in the catalogue")
		}
		return nil
	})
	s.WaitSettled(t, time.Minute)
	if n := len(eventsOf(t, s, "course.course_unarchived", "course_id", live.ID.String())); n != 1 {
		t.Errorf("%d course_unarchived events for the live course, want 1", n)
	}
	if st, err := s.EnrollmentStatus(student, enr); err != nil || st.Status != "withdrawn" {
		t.Errorf("the student's enrollment after the promotion: %+v (err %v), want withdrawn", st, err)
	}
	if w := eventsOf(t, s, "enrollment.student_withdrawn", "student_id", student.ID.String()); len(w) != 1 {
		t.Errorf("%d withdrawals of the student after the promotion, want 1", len(w))
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE id = ? AND withdrawn_at IS NOT NULL`, enr); n != 1 {
		t.Errorf("the student's enrollment row is not withdrawn after the promotion")
	}
	if archived, cause, _ := state(own); !archived || cause != "" {
		t.Errorf("own course after the promotion: archived %v cause %q, want still archived with no cause", archived, cause)
	}
	if outline(own) != http.StatusNotFound || listed(own) {
		t.Errorf("own course is back in the catalogue after the promotion")
	}
	if n := len(eventsOf(t, s, "course.course_unarchived", "course_id", own.ID.String())); n != 0 {
		t.Errorf("%d course_unarchived events for the course the instructor archived, want 0", n)
	}
	if n := len(eventsOf(t, s, "course.course_archived", "course_id", own.ID.String())); n != 1 {
		t.Errorf("%d course_archived events for the course the instructor archived, want 1", n)
	}

	// Step 4 (owner decision 2026-12-19): a course side parked after an hour
	// of held courses is rerun by an admin's replay. The record is the one
	// the orchestrator would write for the old demotion (seq 1, older than the
	// promotion): audit-api starts role-change-courses-<user> again with that
	// input through the real Temporal and payload codec, and the rerun stops
	// at its first step, so the newer promotion is not undone.
	parked := s.ParkCourseSide(t, inst.ID, map[string]any{
		"UserID": inst.ID.String(), "Kind": "demoted", "Status": "active", "Role": "student",
		"RoleChangeWorkflow": "e2e-parked-demotion", "Seq": int64(1), "Pass": 0,
	})
	wantRun := harness.CourseStepsWorkflowID(inst.ID)
	// The promotion's course side, so the replay's run can be told from it.
	promotionRun := s.LatestRunID(t, wantRun)
	var replay *harness.ReplayResult
	harness.Eventually(t, time.Minute, "the replay of the parked course side", func() error {
		code, res, raw := s.ReplayFailedEvent(t, parked)
		if code == http.StatusConflict { // the promotion's run is still closing
			return harness.Errf("HTTP 409 %s", raw)
		}
		if code != http.StatusAccepted {
			t.Fatalf("replay of a parked course side: HTTP %d %s", code, raw)
		}
		replay = res
		return nil
	})
	if !replay.Replayed || len(replay.Outcomes) != 1 || replay.Outcomes[0].Status != "replayed" || replay.Outcomes[0].WorkflowID != wantRun {
		t.Fatalf("replay = %+v, want one replayed outcome naming %s", replay, wantRun)
	}
	// 4 minutes: a run that stops at its first step still sleeps out one
	// pass (2 minutes) unless the stop ends the passes, so the wait keeps a
	// margin above that either way.
	st, rerun := s.WaitWorkflowClosed(t, wantRun, 4*time.Minute)
	if st != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("the rerun course side closed %s, want Completed", st)
	}
	if rerun == promotionRun {
		t.Errorf("the latest run of %s is still the promotion's (%s): the replay started no new run", wantRun, rerun)
	}
	if docs, err := s.Mongo.FailedEvents(parked); err != nil || len(docs) != 1 || docs[0]["status"] != "replayed" {
		t.Errorf("parked record after the replay: %v (err %v), want replayed", docs, err)
	}
	if n, err := s.Mongo.Count("audit_log", bson.M{"action": "failed_event_replayed", "resource_id": parked, "after.workflow_id": wantRun}); err != nil || n != 1 {
		t.Errorf("audit entries of the replay naming the run: %d (err %v), want 1", n, err)
	}
	if archived, cause, _ := state(live); archived || cause != "" {
		t.Errorf("live course after replaying the old demotion: archived %v cause %q, want still live (the older change stops)", archived, cause)
	}
	if n := len(eventsOf(t, s, "course.course_archived", "course_id", live.ID.String())); n != 1 {
		t.Errorf("%d course_archived events for the live course after the replay, want still 1", n)
	}
}

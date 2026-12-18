//go:build e2e

package e2e_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// TestAdversarial_CertificateNeedsNameMirror_SurvivesAMirrorStall
//
// This one HELD in the run recorded in the register (a 90 s stall; not bisected
// further): it is a regression guard, not a defect reproducer.
//
// The certificate is a permanent copy and carries the student's name, read
// from course.user_directory, which course-worker's consumer
// (course-user-directory) fills from identity.events. Nothing orders that
// consumer before the student's last lesson: after any worker downtime the
// directory can lag behind the student.
//
// The completion step (CompleteCourseWorkflow, run by the orchestrator) treats
// a missing name as retryable (enrollment.ErrNameNotKnown) and its retry has no
// attempt limit (eventflow.ChangeRetry). The test holds the directory back for
// 90 s (an uncommitted conflicting row makes the consumer's insert wait), which
// a lagging group, a slow query or a restart reproduces without help. While it
// waits, the last lesson answers 503 (course-api waits 5 s for the workflow);
// the same click again joins the same workflow.
//
// Expected: once the directory has the student the certificate is issued
// without operator action, carrying the student's real name.
// Run: cd test/e2e && GOWORK=off go test -tags=e2e -count=1 -v -run TestAdversarial_CertificateNeedsNameMirror .
func TestAdversarial_CertificateNeedsNameMirror_SurvivesAMirrorStall(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	course := s.PublishedCourse(t, inst, 1)
	s.WaitSettled(t, time.Minute)

	// course-worker (the directory consumer) is down while the student
	// registers (an identity flow), so the consumer has the student's event
	// waiting for it when course-worker returns; its insert is then held back.
	// The course flows (enroll, complete) run in the orchestrator and do not
	// need course-worker.
	s.Kill(harness.CourseWorker)
	student := s.NewStudent(t)
	// The directory's insert for this student will wait on this uncommitted row.
	lock := s.HoldRowLock(t, `INSERT INTO course.user_directory (user_id, full_name, last_event_seq) VALUES (?, 'held', 0) RETURNING 1`, student.ID)
	s.Start(t, harness.CourseWorker)
	enrollment := s.Enroll(t, student, course)
	keys := s.LessonKeys(t, student, enrollment)
	if r, err := s.TryCompleteLesson(student, enrollment, keys[0]); err != nil || r.HTTP == http.StatusOK {
		t.Logf("the last lesson answered %+v (err %v) with the directory held back; expected 503 while the step waits for the name", r, err)
	}
	time.Sleep(90 * time.Second)
	lock.Release() // the directory catches up now

	s.CompleteLesson(t, student, enrollment, keys[0]) // the same workflow, joined
	harness.Eventually(t, 2*time.Minute, "the student's certificate without operator action", func() error {
		certs := s.Certificates(t, student)
		if len(certs) != 1 {
			return harness.Errf("%d certificates", len(certs))
		}
		if certs[0]["student_name"] != student.Name {
			return harness.Errf("certificate name %v, want %q", certs[0]["student_name"], student.Name)
		}
		return nil
	})
}

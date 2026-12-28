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
// The completion step (CompleteCourseWorkflow, run by the orchestrator)
// retries a missing name (name_pending) a few times, about 15 s, and then
// ends refused with name_pending, writing nothing. The test holds the
// directory back for 90 s (an uncommitted conflicting row makes the
// consumer's insert wait), which a lagging group, a slow query or a restart
// reproduces without help. The last lesson answers 202 completing at once;
// while the name is missing the progress read (its Location) says completing
// and then shows last_request rejected name_pending. The student's next click
// on the last lesson starts the completion again (a refused run can be re-run).
//
// Expected: once the directory has the student, the next click completes the
// course (202, then progress course_completed) and the certificate is issued,
// carrying the student's real name.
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
	if r, err := s.TryCompleteLesson(student, enrollment, keys[0]); err != nil || r.HTTP != http.StatusAccepted || r.Status != "completing" {
		t.Errorf("the last lesson with the directory held back: %+v (err %v), want 202 completing", r, err)
	}
	// The completion cannot finish without the name: progress never reads
	// course_completed while the directory is held, and the run ends refused
	// with name_pending (logged, not asserted: the retry window may change).
	time.Sleep(90 * time.Second)
	if p, err := s.ReadProgress(student, enrollment); err != nil || p.CourseCompleted {
		t.Errorf("progress with the directory held back: %+v (err %v), want not completed", p, err)
	} else {
		t.Logf("progress with the directory held back: status %q last_request %s", p.Status, p.LastRequest)
	}
	lock.Release() // the directory catches up now
	harness.Eventually(t, time.Minute, "the student's name in the directory", func() error {
		if n := s.MustCount(t, `SELECT count(*) FROM course.user_directory WHERE user_id = ? AND full_name <> 'held'`, student.ID); n != 1 {
			return harness.Errf("no directory row yet")
		}
		return nil
	})

	s.CompleteLesson(t, student, enrollment, keys[0]) // the next click: 202, then course_completed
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

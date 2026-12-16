//go:build integration

// What this file checks, through the consumer's handler and the certificate
// workflow run in process: a progress.course_completed event becomes one
// certificate; the same event redelivered, and many events for the same
// enrollment under different event ids (so only the UNIQUE constraint can help)
// still yield one; and events for an unknown or withdrawn enrollment are
// skipped without failing the handler, so the stream behind them keeps moving.
package certificate_test

import (
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func TestFlow_CompletionEvent_IssuesOnceAndRedeliveryIsNoOp(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	f := seedCompletedEnrollment(t, env)
	evt := completedEvent(t, f.enrollmentID, f.studentID)

	for range 2 {
		if err := deliver(t, env.DB, evt); err != nil {
			t.Fatal(err)
		}
	}
	if n := countCertificates(t, env.DB, `enrollment_id = ?`, f.enrollmentID); n != 1 {
		t.Fatalf("expected 1 certificate after a redelivery, got %d", n)
	}
	// A different event id for the same enrollment is a new workflow: UNIQUE alone
	// must hold the line.
	if err := deliver(t, env.DB, completedEvent(t, f.enrollmentID, f.studentID)); err != nil {
		t.Fatal(err)
	}
	if n := countCertificates(t, env.DB, `enrollment_id = ?`, f.enrollmentID); n != 1 {
		t.Fatalf("a second event id produced %d certificates", n)
	}
}

func TestFlow_ManyDuplicateEventsAcrossWorkers_OneCertificate(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	f := seedCompletedEnrollment(t, env)
	var wg sync.WaitGroup
	for range 20 {
		evt := completedEvent(t, f.enrollmentID, f.studentID) // 20 distinct event ids, one enrollment
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := deliver(t, env.DB, evt); err != nil {
				t.Errorf("deliver: %v", err)
			}
		}()
	}
	wg.Wait()
	if n := countCertificates(t, env.DB, `enrollment_id = ?`, f.enrollmentID); n != 1 {
		t.Fatalf("expected exactly 1 certificate from 20 duplicate events, got %d", n)
	}
	if n := len(issuedEvents(t, env.DB, f.enrollmentID)); n != 1 {
		t.Fatalf("expected exactly 1 certificate_issued event, got %d", n)
	}
}

func TestFlow_UnknownAndWithdrawnEnrollmentDoNotBlockTheStream(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	withdrawn := seedEnrollment(t, env, "withdrawn", "Ada Lovelace")
	good := seedCompletedEnrollment(t, env)

	for _, e := range []struct{ enrollment, student uuid.UUID }{
		{uuid.New(), uuid.New()}, {withdrawn.enrollmentID, withdrawn.studentID}, {good.enrollmentID, good.studentID},
	} {
		if err := deliver(t, env.DB, completedEvent(t, e.enrollment, e.student)); err != nil {
			t.Fatalf("a skipped event must be acknowledged, not failed: %v", err)
		}
	}
	if n := countCertificates(t, env.DB, `enrollment_id = ?`, good.enrollmentID); n != 1 {
		t.Fatalf("the valid event behind the skipped ones must still be issued, got %d", n)
	}
	if n := countCertificates(t, env.DB, `true`); n != 1 {
		t.Fatalf("only the valid enrollment may get a certificate, got %d in total", n)
	}
}

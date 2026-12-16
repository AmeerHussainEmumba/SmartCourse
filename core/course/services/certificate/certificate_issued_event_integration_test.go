//go:build integration

// What this file checks, against real Postgres and the certificate workflow run
// in process: progress.certificate_issued is described in the same transaction as
// the certificate row and only when the outcome is `issued`: a replay, a
// concurrent delivery that lost the race and a skipped event produce none. The
// payload carries no verification code.
package certificate_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	certificaterepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/certificate"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/certificatetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// issuedEvents are the certificate_issued events the workflows produced for the
// enrollment (the aggregate id), as recorded by the in-process runner.
func issuedEvents(t *testing.T, db *gorm.DB, enrollmentID uuid.UUID) []eventflow.EventInput {
	t.Helper()
	var out []eventflow.EventInput
	for _, e := range certificatetest.RunnerFor(db).Events() {
		if e.EventType == domain.EventCertificateIssued && e.AggregateID == enrollmentID {
			out = append(out, e)
		}
	}
	return out
}

func TestIssue_WritesCertificateIssuedWithTheCertificate(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	f := certificatetest.SeedCompletedEnrollment(t, env)
	if err := certificatetest.Deliver(t, env.DB, certificatetest.CompletedEvent(t, f.EnrollmentID, f.StudentID)); err != nil {
		t.Fatal(err)
	}
	evs := issuedEvents(t, env.DB, f.EnrollmentID)
	if len(evs) != 1 {
		t.Fatalf("certificate_issued events: %d, want 1", len(evs))
	}
	raw := []byte(evs[0].Payload)
	if evs[0].AggregateType != "enrollment" || evs[0].Seq == 0 || evs[0].EventID == uuid.Nil {
		t.Errorf("event envelope = %+v, want aggregate enrollment, an ordering number and an id", evs[0])
	}
	var p domain.CertificateIssuedPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	list, err := certificatesvc.NewService(certificaterepo.NewRepository(env.DB)).ListMine(context.Background(), f.StudentID)
	if err != nil || len(list) != 1 {
		t.Fatalf("certificates: %d (err %v)", len(list), err)
	}
	c := list[0]
	if p.CertificateID != c.ID || p.EnrollmentID != f.EnrollmentID || p.StudentID != f.StudentID || p.CourseID != f.CourseID ||
		p.CourseTitle != "Go Concurrency" || !p.IssuedAt.Equal(c.IssuedAt) {
		t.Errorf("payload %+v does not match certificate %+v", p, c)
	}
	if strings.Contains(string(raw), c.VerificationCode) || strings.Contains(string(raw), "verification") {
		t.Errorf("payload leaks the verification code: %s", raw)
	}
}

func TestIssue_ReplayAndSkippedEventsWriteNoCertificateIssued(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	f := certificatetest.SeedCompletedEnrollment(t, env)
	evt := certificatetest.CompletedEvent(t, f.EnrollmentID, f.StudentID)
	for range 3 {
		if err := certificatetest.Deliver(t, env.DB, evt); err != nil {
			t.Fatal(err)
		}
	}
	// A producer-side duplicate with a new event id is also a no-op.
	if err := certificatetest.Deliver(t, env.DB, certificatetest.CompletedEvent(t, f.EnrollmentID, f.StudentID)); err != nil {
		t.Fatal(err)
	}
	if n := len(issuedEvents(t, env.DB, f.EnrollmentID)); n != 1 {
		t.Fatalf("certificate_issued events after 4 deliveries: %d, want 1", n)
	}

	w := certificatetest.SeedEnrollment(t, env, "withdrawn", "Grace Hopper")
	if err := certificatetest.Deliver(t, env.DB, certificatetest.CompletedEvent(t, w.EnrollmentID, w.StudentID)); err != nil {
		t.Fatal(err)
	}
	if err := certificatetest.Deliver(t, env.DB, certificatetest.CompletedEvent(t, uuid.New(), uuid.New())); err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, e := range certificatetest.RunnerFor(env.DB).Events() {
		if e.EventType == domain.EventCertificateIssued {
			total++
		}
	}
	if total != 1 {
		t.Fatalf("certificate_issued events produced: %d, want 1 (skipped events must produce none)", total)
	}
}

func TestIssue_TwentyConcurrentDeliveriesWriteOneCertificateIssued(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	f := certificatetest.SeedCompletedEnrollment(t, env)
	evt := certificatetest.CompletedEvent(t, f.EnrollmentID, f.StudentID)

	const n = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := certificatetest.Deliver(t, env.DB, evt); err != nil {
				t.Errorf("deliver: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := len(issuedEvents(t, env.DB, f.EnrollmentID)); got != 1 {
		t.Fatalf("certificate_issued events from %d concurrent deliveries: %d, want 1", n, got)
	}
}

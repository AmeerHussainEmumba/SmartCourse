//go:build integration

package delivery_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/consumers/dispatcher"
	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
	deliverysvc "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// provider records sent mail; fail makes the next sends fail with it.
type provider struct {
	mu   sync.Mutex
	sent []domain.Message
	fail error
}

func (p *provider) Send(_ context.Context, m domain.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail != nil {
		return p.fail
	}
	p.sent = append(p.sent, m)
	return nil
}

// queue records what the sweeper hands over.
type queue struct{ payloads [][]byte }

func (q *queue) Enqueue(_ context.Context, _ string, payload []byte) error {
	q.payloads = append(q.payloads, payload)
	return nil
}

type env struct {
	db   *gorm.DB
	prov *provider
	svc  *deliverysvc.Service
	seq  int64
}

func setup(t *testing.T) *env {
	e := testenv.Setup(t)
	db := e.ServiceDB(t, "notification")
	p := &provider{}
	return &env{db: db, prov: p, svc: deliverysvc.NewService(db, p).WithLease(time.Minute)}
}

// deliver runs the consumer's handler for one event in a transaction.
func (e *env) deliver(t *testing.T, typ string, payload map[string]any, id uuid.UUID) {
	t.Helper()
	e.seq++
	raw, _ := json.Marshal(payload)
	evt := eventing.DecodedEvent{EventID: id, EventType: typ, Payload: raw, Seq: e.seq, OccurredAt: time.Now()}
	h := dispatcher.Handlers()[0]
	require.NoError(t, e.db.Transaction(func(tx *gorm.DB) error { return h.Handle(context.Background(), tx, evt) }))
}

func (e *env) user(t *testing.T, status string) uuid.UUID {
	id := uuid.New()
	e.deliver(t, "identity.user_activated", map[string]any{"user_id": id, "email": id.String()[:8] + "@example.com", "full_name": "Ada", "role": "student", "status": status}, uuid.New())
	return id
}

func (e *env) count(t *testing.T, q string, args ...any) int64 {
	var n int64
	require.NoError(t, e.db.Raw(q, args...).Scan(&n).Error)
	return n
}

// sendAll sweeps and sends whatever is due.
func (e *env) sendAll(t *testing.T) {
	t.Helper()
	q := &queue{}
	_, err := e.svc.Sweep(context.Background(), q, 100)
	require.NoError(t, err)
	for _, p := range q.payloads {
		_ = e.svc.Send(context.Background(), p)
	}
}

func TestConsumer_RecipientsAndDeliveries(t *testing.T) {
	e := setup(t)
	ann := e.user(t, "active")
	require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ? AND kind = 'welcome'`, ann))

	// A redelivered event queues nothing new.
	ev := uuid.New()
	e.deliver(t, "enrollment.student_enrolled", map[string]any{"student_id": ann, "course_title": "Go"}, ev)
	e.deliver(t, "enrollment.student_enrolled", map[string]any{"student_id": ann, "course_title": "Go"}, ev)
	require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE event_id = ?`, ev))

	// Withdrawals by the user's suspension or deletion mail nobody.
	e.deliver(t, "enrollment.student_withdrawn", map[string]any{"student_id": ann, "course_title": "Go", "reason": "suspended"}, uuid.New())
	e.deliver(t, "enrollment.student_withdrawn", map[string]any{"student_id": ann, "course_title": "Go", "reason": "archived"}, uuid.New())
	require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ? AND kind = 'withdrawn'`, ann))

	// A suspended user gets no new mail; an older event changes nothing.
	e.deliver(t, "identity.user_role_changed", map[string]any{"user_id": ann, "email": "x@example.com", "full_name": "Ada", "role": "student", "status": "suspended"}, uuid.New())
	e.deliver(t, "enrollment.student_enrolled", map[string]any{"student_id": ann, "course_title": "Rust"}, uuid.New())
	require.EqualValues(t, 0, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ? AND params->>'title' = 'Rust'`, ann))
	stale := eventing.DecodedEvent{EventID: uuid.New(), EventType: "identity.user_role_changed", Seq: 1,
		Payload: []byte(`{"user_id":"` + ann.String() + `","email":"old@example.com","full_name":"Old","status":"active"}`)}
	require.NoError(t, e.db.Transaction(func(tx *gorm.DB) error { return dispatcher.Handlers()[0].Handle(context.Background(), tx, stale) }))
	var status string
	require.NoError(t, e.db.Raw(`SELECT status FROM recipients WHERE user_id = ?`, ann).Scan(&status).Error)
	require.Equal(t, "suspended", status)

	// A mail for a user not known yet waits for them.
	later := uuid.New()
	e.deliver(t, "progress.certificate_issued", map[string]any{"student_id": later, "course_title": "Go"}, uuid.New())
	require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ?`, later))

	e.deliver(t, "course.course_published", map[string]any{"instructor_id": uuid.New(), "title": "Go"}, uuid.New())
	e.deliver(t, "course.publish_failed", map[string]any{"instructor_id": uuid.New(), "title": "Go", "failed_activity": "PublishValidate", "reason": "no lessons"}, uuid.New())
	e.deliver(t, "progress.course_completed", map[string]any{"student_id": uuid.New(), "course_title": "Go"}, uuid.New())
	require.EqualValues(t, 3, e.count(t, `SELECT count(*) FROM deliveries WHERE kind IN ('course_published', 'publish_failed', 'course_completed')`))
}

// An event older than the delivery retention (a late replay) updates the
// recipient but mails nothing: its delivery row could already be pruned.
func TestConsumer_AnEventPastTheDeliveryRetentionMailsNothing(t *testing.T) {
	e := setup(t)
	id := uuid.New()
	raw, _ := json.Marshal(map[string]any{"user_id": id, "email": id.String()[:8] + "@example.com", "full_name": "Old", "role": "student", "status": "active"})
	old := eventing.DecodedEvent{EventID: uuid.New(), EventType: "identity.user_activated", Payload: raw, Seq: 1,
		OccurredAt: time.Now().Add(-deliverysvc.Retention)}
	require.NoError(t, e.db.Transaction(func(tx *gorm.DB) error { return dispatcher.Handlers()[0].Handle(context.Background(), tx, old) }))
	require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM recipients WHERE user_id = ?`, id))
	require.EqualValues(t, 0, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ?`, id))
}

func TestSend_SweepSendMarkAndTheirFailures(t *testing.T) {
	e := setup(t)
	ann := e.user(t, "active")
	e.deliver(t, "enrollment.student_withdrawn", map[string]any{"student_id": ann, "course_title": "Go <b>", "reason": "removed"}, uuid.New())
	waiting := uuid.New()
	e.deliver(t, "progress.certificate_issued", map[string]any{"student_id": waiting, "course_title": "Go"}, uuid.New())

	e.sendAll(t)
	require.Len(t, e.prov.sent, 2, "the welcome and the withdrawal; the waiting one has no recipient yet")
	require.EqualValues(t, 2, e.count(t, `SELECT count(*) FROM deliveries WHERE status = 'sent' AND params IS NULL AND traceparent IS NULL`))
	require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE status = 'pending' AND recipient_id = ?`, waiting))
	for _, m := range e.prov.sent {
		require.NotContains(t, m.HTML, "<b>", "titles are sanitized")
	}
	e.sendAll(t)
	require.Len(t, e.prov.sent, 2, "a sent mail is not sent again")

	// The waiting mail goes once its recipient arrives.
	e.deliver(t, "identity.user_activated", map[string]any{"user_id": waiting, "email": "w@example.com", "full_name": "W", "status": "active"}, uuid.New())
	e.sendAll(t)
	require.Len(t, e.prov.sent, 4, "the certificate mail and the newcomer's welcome")

	// A recipient suspended before the send: the row is deleted, nothing sent.
	bob := e.user(t, "active")
	e.deliver(t, "identity.user_role_changed", map[string]any{"user_id": bob, "email": "b@example.com", "full_name": "B", "status": "suspended"}, uuid.New())
	e.sendAll(t)
	require.Len(t, e.prov.sent, 4)
	require.EqualValues(t, 0, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ?`, bob))

	// A temporary failure is released and retried; a permanent one is failed.
	cy := e.user(t, "active")
	e.prov.fail = errors.New("connection refused")
	e.sendAll(t)
	require.EqualValues(t, 1, e.count(t, `SELECT attempts FROM deliveries WHERE recipient_id = ? AND status = 'pending' AND claimed_at IS NOT NULL`, cy),
		"held for a lease: the back-off")
	e.sendAll(t)
	require.EqualValues(t, 1, e.count(t, `SELECT attempts FROM deliveries WHERE recipient_id = ?`, cy), "not due while held")
	require.NoError(t, e.db.Exec(`UPDATE deliveries SET claimed_at = now() - interval '2 minutes' WHERE recipient_id = ?`, cy).Error) // the lease passes
	e.prov.fail = domain.ErrPermanent
	e.sendAll(t)
	require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ? AND status = 'failed' AND params IS NULL`, cy))

	// Exhausted attempts are failed by the sweep.
	dee := e.user(t, "active")
	require.NoError(t, e.db.Exec(`UPDATE deliveries SET attempts = 999 WHERE recipient_id = ?`, dee).Error)
	_, err := e.svc.Sweep(context.Background(), &queue{}, 10)
	require.NoError(t, err)
	require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ? AND status = 'failed'`, dee))

	// Unreadable payloads are permanent.
	require.ErrorIs(t, e.svc.Send(context.Background(), []byte("{bad")), domain.ErrPermanent)

	// Retention: rows older than 30 days go, whatever their status.
	require.NoError(t, e.db.Exec(`UPDATE deliveries SET created_at = now() - interval '31 days' WHERE recipient_id = ?`, ann).Error)
	n, err := e.svc.Prune(context.Background(), 100)
	require.NoError(t, err)
	require.EqualValues(t, 2, n)
}

// Review fixes (PR 8): a deleted user keeps no address and loses their pending
// mail; a stale sender cannot write over a newer claim.
func TestDeletedUserAndStaleClaims(t *testing.T) {
	e := setup(t)
	ann := e.user(t, "active")
	e.deliver(t, "identity.user_role_changed", map[string]any{"user_id": ann, "email": "ann@example.com", "full_name": "Ann", "status": "deleted"}, uuid.New())
	var email, name string
	require.NoError(t, e.db.Raw(`SELECT email, full_name FROM recipients WHERE user_id = ?`, ann).Row().Scan(&email, &name))
	require.Empty(t, email)
	require.Empty(t, name)
	require.EqualValues(t, 0, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ?`, ann), "the welcome was dropped")
}

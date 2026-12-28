//go:build integration

package delivery_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/consumers/dispatcher"
	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
	deliveryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/notification/repository/delivery"
	deliverysvc "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// provider records sent mail; fail makes the next sends fail with it. Like the
// SMTP client it calls BeforeSend once it is ready to send: waiting runs before
// that (a send waiting for a pool slot), onWire after it (the SMTP exchange).
type provider struct {
	mu      sync.Mutex
	sent    []domain.Message
	fail    error
	waiting func()
	onWire  func()
}

func (p *provider) Send(ctx context.Context, m domain.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail != nil {
		return p.fail
	}
	if p.waiting != nil {
		p.waiting()
	}
	if m.BeforeSend != nil {
		if err := m.BeforeSend(ctx); err != nil {
			return err
		}
	}
	if p.onWire != nil {
		p.onWire()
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

// A stale sender (its claim taken over after its lease) writes nothing: every
// claimed write matches claimed_at.
func TestStaleClaimWritesNothing(t *testing.T) {
	e := setup(t)
	ann := e.user(t, "active")
	repo := deliveryrepo.New(e.db)
	var k domain.Key
	require.NoError(t, e.db.Raw(`SELECT event_id, kind, recipient_id FROM deliveries WHERE recipient_id = ?`, ann).Row().Scan(&k.EventID, &k.Kind, &k.RecipientID))
	ctx := context.Background()

	stale, ok, err := repo.Claim(ctx, k, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.db.Exec(`UPDATE deliveries SET claimed_at = now() - interval '2 minutes' WHERE recipient_id = ?`, ann).Error) // the lease passes
	fresh, ok, err := repo.Claim(ctx, k, time.Minute)
	require.NoError(t, err)
	require.True(t, ok, "the expired claim is taken over")

	marked, err := repo.MarkSent(ctx, stale)
	require.NoError(t, err)
	require.False(t, marked)
	require.NoError(t, repo.MarkFailed(ctx, stale))
	require.NoError(t, repo.Release(ctx, stale))
	require.NoError(t, repo.Delete(ctx, stale))
	var status string
	var claimedAt time.Time
	require.NoError(t, e.db.Raw(`SELECT status, claimed_at FROM deliveries WHERE recipient_id = ?`, ann).Row().Scan(&status, &claimedAt))
	require.Equal(t, "pending", status)
	require.WithinDuration(t, fresh.ClaimedAt, claimedAt, time.Microsecond, "the newer claim still holds the row")

	marked, err = repo.MarkSent(ctx, fresh)
	require.NoError(t, err)
	require.True(t, marked)
}

// A pending row for a recipient who is already suspended (the enrollment
// insert and the suspension come from different topics, so the insert can
// land after it): Send's own status check deletes the row and sends nothing.
func TestSend_RowForAnAlreadySuspendedRecipient(t *testing.T) {
	e := setup(t)
	bob := e.user(t, "active")
	e.sendAll(t) // the welcome
	e.deliver(t, "identity.user_role_changed", map[string]any{"user_id": bob, "email": "b@example.com", "full_name": "B", "status": "suspended"}, uuid.New())
	k := domain.Key{EventID: uuid.New(), Kind: domain.KindEnrollmentConfirm, RecipientID: bob}
	require.NoError(t, e.db.Exec(`INSERT INTO deliveries (event_id, kind, recipient_id, params) VALUES (?, ?, ?, '{"title":"Go"}')`, k.EventID, k.Kind, k.RecipientID).Error)

	require.NoError(t, e.svc.Send(context.Background(), deliverysvc.Payload(k)))
	require.Len(t, e.prov.sent, 1, "only the welcome")
	require.EqualValues(t, 0, e.count(t, `SELECT count(*) FROM deliveries WHERE event_id = ?`, k.EventID))
}

// The recipient is suspended while the send waits for the provider (a pool
// slot): the re-read right before the send stops it.
func TestSend_SuspendedWhileWaitingForTheProvider(t *testing.T) {
	e := setup(t)
	bob := e.user(t, "active")
	e.prov.waiting = func() {
		e.deliver(t, "identity.user_role_changed", map[string]any{"user_id": bob, "email": "b@example.com", "full_name": "B", "status": "suspended"}, uuid.New())
	}
	e.sendAll(t)
	require.Empty(t, e.prov.sent)
	require.EqualValues(t, 0, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ?`, bob))
}

// A suspension committed inside the SMTP exchange is the remaining window
// (DR-041): the mail goes, and MarkSent finds the row gone and says so.
func TestSend_SuspendedOnTheWireIsLogged(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	e := setup(t)
	bob := e.user(t, "active")
	e.prov.onWire = func() {
		e.deliver(t, "identity.user_role_changed", map[string]any{"user_id": bob, "email": "b@example.com", "full_name": "B", "status": "suspended"}, uuid.New())
	}
	e.sendAll(t)
	require.Len(t, e.prov.sent, 1)
	require.EqualValues(t, 0, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ?`, bob))
	require.Contains(t, logs.String(), "delivery row was gone")
	require.Contains(t, logs.String(), bob.String())
}

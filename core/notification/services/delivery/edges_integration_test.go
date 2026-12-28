//go:build integration

package delivery_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
	notificationjobs "github.com/AmeerHussainEmumba/SmartCourse/core/notification/jobs"
	deliveryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/notification/repository/delivery"
	deliverysvc "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// What this file checks: the send paths the sweep never takes on its own (a
// task for a delivery whose recipient has not arrived is released at once; a
// recipient who stopped being active has the row deleted; a kind with no
// template is failed for good; a task for a row that is gone is a no-op), a
// mail sent but not marked sent is an error after three tries, the sweep's
// enqueue and database failures, the sweeper loop, and the retention job.

type failingQueue struct{ calls int }

func (q *failingQueue) Enqueue(context.Context, string, []byte) error {
	q.calls++
	return errors.New("redis down")
}

func TestSend_EdgePaths(t *testing.T) {
	te := testenv.Setup(t)
	db := te.ServiceDB(t, "notification")
	p := &provider{}
	e := &env{db: db, prov: p, svc: deliverysvc.NewService(db, p).WithLease(time.Minute)}
	ctx := context.Background()
	repo := deliveryrepo.New(db)

	t.Run("a row that is gone is a no-op", func(t *testing.T) {
		require.NoError(t, e.svc.Send(ctx, deliverysvc.Payload(domain.Key{EventID: uuid.New(), Kind: domain.KindWelcome, RecipientID: uuid.New()})))
		require.Empty(t, p.sent)
	})

	t.Run("a recipient not arrived releases the claim at once", func(t *testing.T) {
		k := domain.Key{EventID: uuid.New(), Kind: domain.KindCertificateIssued, RecipientID: uuid.New()}
		added, err := repo.Insert(ctx, k, map[string]string{"title": "Go"}, "")
		require.NoError(t, err)
		require.True(t, added)
		require.NoError(t, e.svc.Send(ctx, deliverysvc.Payload(k)))
		require.Empty(t, p.sent)
		require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE event_id = ? AND status = 'pending' AND claimed_at IS NULL AND attempts = 1`, k.EventID),
			"released (not held for a lease), the attempt counted")
	})

	t.Run("a recipient no longer active has the row deleted", func(t *testing.T) {
		u := e.user(t, "active")
		// The consumer deletes pending rows when the status event arrives; here
		// the status changes between the sweep and the send.
		require.NoError(t, db.Exec(`UPDATE recipients SET status = 'suspended' WHERE user_id = ?`, u).Error)
		require.NoError(t, e.svc.Send(ctx, deliverysvc.Payload(domain.Key{EventID: lastEvent(t, e, u), Kind: domain.KindWelcome, RecipientID: u})))
		require.Empty(t, p.sent)
		require.EqualValues(t, 0, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ?`, u))
	})

	t.Run("a kind with no template fails for good", func(t *testing.T) {
		u := e.user(t, "active")
		k := domain.Key{EventID: uuid.New(), Kind: "no_such_kind", RecipientID: u}
		_, err := repo.Insert(ctx, k, map[string]string{}, "")
		require.NoError(t, err)
		require.ErrorIs(t, e.svc.Send(ctx, deliverysvc.Payload(k)), domain.ErrPermanent)
		require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE event_id = ? AND status = 'failed'`, k.EventID))
	})

	t.Run("a payload without a kind is permanent and no provider is an error", func(t *testing.T) {
		require.ErrorIs(t, e.svc.Send(ctx, []byte(`{"event_id":"`+uuid.NewString()+`"}`)), domain.ErrPermanent)
		err := deliverysvc.NewService(db, nil).Send(ctx, deliverysvc.Payload(domain.Key{EventID: uuid.New(), Kind: domain.KindWelcome, RecipientID: uuid.New()}))
		require.ErrorContains(t, err, "no mail provider")
	})

	t.Run("the sweep reports enqueue failures and keeps the rows due", func(t *testing.T) {
		u := e.user(t, "active")
		q := &failingQueue{}
		n, err := e.svc.Sweep(ctx, q, 100)
		require.ErrorContains(t, err, "redis down")
		require.Zero(t, n)
		require.GreaterOrEqual(t, q.calls, 1)
		require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ? AND status = 'pending' AND claimed_at IS NULL`, u))
	})

	t.Run("the sweeper loop stops with its context", func(t *testing.T) {
		sctx, cancel := context.WithCancel(ctx)
		q := &queue{}
		done := make(chan struct{})
		go func() { e.svc.RunSweeper(sctx, q, 10*time.Millisecond, 100); close(done) }()
		time.Sleep(50 * time.Millisecond)
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("RunSweeper did not return")
		}
		require.NotEmpty(t, q.payloads, "the loop swept the pending rows")
	})

	t.Run("a mail sent but not marked is an error", func(t *testing.T) {
		broken := te.ServiceDB(t, "notification")
		svc := deliverysvc.NewService(broken, closeOnSend{db: broken}).WithLease(time.Minute)
		u := e.user(t, "active")
		start := time.Now()
		err := svc.Send(ctx, deliverysvc.Payload(domain.Key{EventID: lastEvent(t, e, u), Kind: domain.KindWelcome, RecipientID: u}))
		require.ErrorContains(t, err, "mark sent")
		require.GreaterOrEqual(t, time.Since(start), 500*time.Millisecond, "three tries with a pause between")
	})

	t.Run("a database that fails is an error, never a silent skip", func(t *testing.T) {
		broken := te.ServiceDB(t, "notification")
		sqlDB, err := broken.DB()
		require.NoError(t, err)
		require.NoError(t, sqlDB.Close())
		svc := deliverysvc.NewService(broken, p)
		_, err = svc.Sweep(ctx, &queue{}, 10)
		require.ErrorContains(t, err, "fail exhausted")
		err = svc.Send(ctx, deliverysvc.Payload(domain.Key{EventID: uuid.New(), Kind: domain.KindWelcome, RecipientID: uuid.New()}))
		require.ErrorContains(t, err, "claim delivery")
		sctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		svc.RunSweeper(sctx, &queue{}, 10*time.Millisecond, 10) // logs each failure, returns at the deadline
		js, err := notificationjobs.Build(&config.Config{Jobs: config.JobsConfig{PruneInterval: time.Hour}}, svc)
		require.NoError(t, err)
		require.Error(t, js[0].Run(ctx))
	})

	t.Run("the retention job deletes old rows of any status", func(t *testing.T) {
		require.NoError(t, db.Exec(`UPDATE deliveries SET created_at = now() - interval '31 days'`).Error)
		u := e.user(t, "active") // a fresh row stays
		js, err := notificationjobs.Build(&config.Config{Jobs: config.JobsConfig{PruneInterval: time.Hour}}, e.svc)
		require.NoError(t, err)
		require.Len(t, js, 1)
		require.Equal(t, notificationjobs.TypePruneDeliveries, js[0].Name)
		require.NoError(t, js[0].Run(ctx))
		require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries`))
		require.EqualValues(t, 1, e.count(t, `SELECT count(*) FROM deliveries WHERE recipient_id = ?`, u))
		require.NoError(t, js[0].Run(ctx), "nothing to prune")
		_, err = notificationjobs.Build(&config.Config{Jobs: config.JobsConfig{PruneInterval: 7 * time.Minute}}, e.svc)
		require.Error(t, err, "an interval with no cron tick")
	})
}

// lastEvent is the event id of the user's welcome delivery.
func lastEvent(t *testing.T, e *env, u uuid.UUID) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	require.NoError(t, e.db.Raw(`SELECT event_id FROM deliveries WHERE recipient_id = ? AND kind = 'welcome'`, u).Row().Scan(&id))
	require.NotEqual(t, uuid.Nil, id)
	return id
}

// closeOnSend "sends" the mail and then closes the database the service
// uses, so marking it sent fails.
type closeOnSend struct{ db *gorm.DB }

func (c closeOnSend) Send(context.Context, domain.Message) error {
	sqlDB, err := c.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

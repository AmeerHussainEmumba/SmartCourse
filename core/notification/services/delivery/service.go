// Package delivery sends the queued mail: the sweeper hands pending deliveries
// to Asynq, and one task sends one delivery.
package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
	deliveryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/notification/repository/delivery"
	recipientrepo "github.com/AmeerHussainEmumba/SmartCourse/core/notification/repository/recipient"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp/sanitize"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// TaskType is the Asynq task that sends one delivery.
const TaskType = "notification:deliver"

// Defaults.
//
// A send that fails for a reason that may pass (an SMTP outage) keeps its
// claim, so the row is held for one lease before it is due again: the lease
// is the back-off, and DefaultMaxAttempts at one a lease covers a day.
const (
	DefaultLease       = 5 * time.Minute
	DefaultMaxAttempts = 288
	Retention          = 30 * 24 * time.Hour
)

// Enqueuer hands a task to Asynq.
type Enqueuer interface {
	Enqueue(ctx context.Context, taskType string, payload []byte) error
}

// Service sends deliveries.
type Service struct {
	deliveries  *deliveryrepo.Repository
	recipients  *recipientrepo.Repository
	provider    domain.Provider
	lease       time.Duration
	maxAttempts int
}

// NewService returns the service on db; provider may be nil (nothing is sent).
func NewService(db *gorm.DB, provider domain.Provider) *Service {
	return &Service{
		deliveries: deliveryrepo.New(db), recipients: recipientrepo.New(db), provider: provider,
		lease: DefaultLease, maxAttempts: DefaultMaxAttempts,
	}
}

// WithLease sets how long a send holds its delivery.
func (s *Service) WithLease(d time.Duration) *Service {
	if d > 0 {
		s.lease = d
	}
	return s
}

// Lease reports how long a send holds its delivery.
func (s *Service) Lease() time.Duration { return s.lease }

// errRecipientGone stops a send whose recipient stopped being active while it
// waited for the provider.
var errRecipientGone = errors.New("notification: recipient no longer active")

// Payload is a task's payload: the delivery's key.
func Payload(k domain.Key) []byte {
	b, _ := json.Marshal(k)
	return b
}

// Sweep marks failed the deliveries that used their attempts, then hands up
// to batch pending deliveries to the queue (their recipient must have
// arrived). The task id is deterministic per delivery and time bucket, so a
// delivery is queued at most once per bucket.
func (s *Service) Sweep(ctx context.Context, enq Enqueuer, batch int) (int, error) {
	if n, err := s.deliveries.FailExhausted(ctx, s.maxAttempts, s.lease); err != nil {
		return 0, fmt.Errorf("fail exhausted: %w", err)
	} else if n > 0 {
		slog.ErrorContext(ctx, "notification deliveries failed for good after their attempts", slog.Int64("count", n))
	}
	due, err := s.deliveries.Due(ctx, s.lease, batch)
	if err != nil {
		return 0, err
	}
	var errs []error
	n := 0
	for _, d := range due {
		tp := ""
		if d.Traceparent != nil {
			tp = *d.Traceparent
		}
		if err := enq.Enqueue(telemetry.ContinueFromEvent(ctx, tp), TaskType, Payload(d.Key)); err != nil {
			errs = append(errs, err)
			continue
		}
		n++
	}
	return n, errors.Join(errs...)
}

// RunSweeper sweeps every interval until ctx ends.
func (s *Service) RunSweeper(ctx context.Context, enq Enqueuer, interval time.Duration, batch int) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if _, err := s.Sweep(ctx, enq, batch); err != nil && !errors.Is(err, context.Canceled) {
			slog.ErrorContext(ctx, "notification sweep failed", slog.Any("error", err))
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Send is one task: it claims the delivery, re-reads the recipient (one who is
// no longer active has the row deleted), renders and sends the mail, and
// marks it sent (clearing params and traceparent). A send that fails is
// held for one lease, then due again; a permanent failure marks it failed.
//
// The provider re-reads the recipient once more through Message.BeforeSend,
// after its pool-slot wait and dial, so a suspension or deletion that lands
// while the send waits still stops it. What is left is the one SMTP exchange
// (MAIL, RCPT, DATA) after that read: a suspension committed inside it does not
// stop the mail, and MarkSent then finds the row gone and logs it (DR-041).
func (s *Service) Send(ctx context.Context, payload []byte) error {
	var k domain.Key
	if err := json.Unmarshal(payload, &k); err != nil || k.Kind == "" {
		return fmt.Errorf("%w: unreadable delivery payload", domain.ErrPermanent)
	}
	if s.provider == nil {
		return errors.New("notification: no mail provider configured")
	}
	c, ok, err := s.deliveries.Claim(ctx, k, s.lease)
	if err != nil {
		return fmt.Errorf("claim delivery: %w", err)
	}
	if !ok {
		return nil // sent, failed, deleted, or another sender holds it
	}
	rcpt, found, err := s.recipients.Get(ctx, k.RecipientID)
	if err != nil {
		return fmt.Errorf("read recipient: %w", err) // held for a lease, then due again
	}
	if !found {
		s.release(c) // the sweeper waits for the recipient
		return nil
	}
	if rcpt.Status != domain.StatusActive {
		return s.deliveries.Delete(context.WithoutCancel(ctx), c)
	}
	subject, text, html, err := Render(k.Kind, TemplateData{
		Name: rcpt.FullName, CourseTitle: c.Params["title"], WithdrawReason: c.Params["reason"],
		FailedActivity: c.Params["failed_activity"], Reason: c.Params["failure_reason"],
	})
	if err != nil {
		_ = s.deliveries.MarkFailed(context.WithoutCancel(ctx), c)
		return err
	}
	msgID := k.EventID.String() + "." + k.Kind + "." + k.RecipientID.String()
	if err := s.provider.Send(ctx, domain.Message{
		ID: msgID, To: rcpt.Email, ToName: sanitize.DisplayName(rcpt.FullName), Subject: subject, Text: text, HTML: html,
		BeforeSend: func(ctx context.Context) error { return s.stillActive(ctx, k) },
	}); err != nil {
		if errors.Is(err, errRecipientGone) {
			return s.deliveries.Delete(context.WithoutCancel(ctx), c)
		}
		if errors.Is(err, domain.ErrPermanent) {
			_ = s.deliveries.MarkFailed(context.WithoutCancel(ctx), c)
			return err
		}
		// Held for one lease (the back-off); the sweeper queues it again then.
		slog.WarnContext(ctx, "mail not sent; retried after the lease", slog.Int("attempt", c.Attempts), slog.Any("error", err))
		return nil
	}
	mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var markErr error
	for attempt := 0; attempt < 3; attempt++ {
		var marked bool
		if marked, markErr = s.deliveries.MarkSent(mctx, c); markErr == nil {
			if !marked {
				// The row went while the mail was on the wire: the recipient
				// was suspended or deleted inside the last SMTP exchange
				// (DR-041), or this claim outlived its lease.
				slog.WarnContext(ctx, "mail sent but its delivery row was gone; the recipient stopped being active during the send, or the claim expired",
					slog.String("kind", k.Kind), slog.String("recipient_id", k.RecipientID.String()), slog.String("event_id", k.EventID.String()))
			}
			return nil
		}
		time.Sleep(time.Duration(attempt+1) * 100 * time.Millisecond)
	}
	slog.ErrorContext(ctx, "mail sent but not marked sent; it may be sent again once the lease expires", slog.Any("error", markErr))
	return fmt.Errorf("mark sent: %w", markErr)
}

// stillActive re-reads the recipient right before the provider sends: the
// first read can be a pool-slot wait old.
func (s *Service) stillActive(ctx context.Context, k domain.Key) error {
	rcpt, found, err := s.recipients.Get(ctx, k.RecipientID)
	if err != nil {
		return fmt.Errorf("re-read recipient: %w", err) // held for a lease, then due again
	}
	if !found || rcpt.Status != domain.StatusActive {
		return errRecipientGone
	}
	return nil
}

func (s *Service) release(c deliveryrepo.Claimed) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.deliveries.Release(ctx, c); err != nil {
		slog.Error("notification: release failed", slog.Any("error", err))
	}
}

// Prune deletes deliveries older than Retention, batch rows a call.
func (s *Service) Prune(ctx context.Context, batch int) (int64, error) {
	return s.deliveries.Prune(ctx, Retention, batch)
}

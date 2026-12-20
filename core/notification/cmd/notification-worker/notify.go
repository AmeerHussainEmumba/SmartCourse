package main

import (
	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
	deliverysvc "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp"

	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// deliveryTimeout bounds one delivery attempt. It must stay below the claim
// lease (deliveryLease, never under minDeliveryLease), so a live attempt is
// never mistaken for an abandoned one.
const deliveryTimeout = 2 * time.Minute

// sweepInterval is how often pending deliveries are (re-)enqueued. Handlers
// only write delivery rows; the sweep is the single enqueue path, which is also
// what repairs a crash between commit and enqueue or a flushed Redis.
const sweepInterval = 2 * time.Second

// sweepBatch bounds the deliveries one sweep queues.
const sweepBatch = 100

// One task ID stays the same for one delivery for a bucket of
// NOTIFICATION_REQUEUE_AFTER (cfg.Jobs.NotificationRequeueAfter, default 5m),
// the same value the sweep's RequeueAfter uses: inside the window a second
// enqueue of the same row is a harmless duplicate, and after it a fresh ID lets
// the sweep re-enqueue a row whose earlier task was archived (an Asynq task ID
// keeps existing while the task sits in the archive, so a fixed ID would make
// every later enqueue a silent duplicate and the row would stay pending).

// newProvider builds the mail provider from cfg, or returns nil when SMTP_HOST
// is unset (deliveries then stay pending and a warning says so). The local
// stack points it at Mailpit; no real mail provider is integrated by decision.
func newProvider(logger *slog.Logger, cfg *config.Config) domain.Provider {
	if !cfg.SMTP.Configured() {
		return nil
	}
	p, err := smtp.New(cfg.SMTP)
	if err != nil {
		logger.Error("smtp provider not built; notification deliveries will stay pending", slog.Any("error", err))
		return nil
	}
	return p
}

// registerDelivery registers the delivery task on the critical queue. It must
// run before the servers start (Register is refused afterwards). With a nil
// provider nothing is registered and a warning says deliveries stay pending.
// It reports whether the task was registered.
func registerDelivery(logger *slog.Logger, servers *asynqx.Servers, svc *deliverysvc.Service, haveProvider bool) (bool, error) {
	if !haveProvider {
		logger.Warn("notification delivery not wired: no mail provider (set SMTP_HOST); deliveries stay pending")
		return false, nil
	}
	err := servers.Register(deliverysvc.TaskType, asynqx.QueueCritical, func(ctx context.Context, payload []byte) error {
		err := svc.Send(ctx, payload)
		if errors.Is(err, domain.ErrPermanent) {
			// Retrying cannot help a permanent failure (a 5xx reply, a bad address).
			return fmt.Errorf("%w: %w", asynqx.SkipRetry, err)
		}
		return err
	})
	if err != nil {
		return false, fmt.Errorf("register notification delivery task: %w", err)
	}
	return true, nil
}

// deliveryTaskID derives the Asynq task ID from the payload and the current
// time bucket of length bucket. A bucket under a second (a config built
// without NOTIFICATION_REQUEUE_AFTER) falls back to defaultRequeueAfter rather
// than dividing by zero.
func deliveryTaskID(taskType string, payload []byte, now time.Time, bucket time.Duration) string {
	if bucket < time.Second {
		bucket = defaultRequeueAfter
	}
	return asynqx.DeterministicID(taskType, string(payload), strconv.FormatInt(now.Unix()/int64(bucket/time.Second), 10))
}

// defaultRequeueAfter is NOTIFICATION_REQUEUE_AFTER's default (libs/config),
// used when a config carries no value (tests that build config.Config by hand).
const defaultRequeueAfter = 5 * time.Minute

// requeueAfter is cfg's NOTIFICATION_REQUEUE_AFTER, or its default.
func requeueAfter(cfg *config.Config) time.Duration {
	if d := cfg.Jobs.NotificationRequeueAfter; d > 0 {
		return d
	}
	return defaultRequeueAfter
}

// minDeliveryLease keeps the claim lease above one delivery attempt
// (deliveryTimeout) plus a margin for the mark-sent write, so a live attempt
// is never taken for an abandoned one.
const minDeliveryLease = deliveryTimeout + 30*time.Second

// deliveryLease is how long a send holds its delivery: NOTIFICATION_REQUEUE_AFTER,
// so a delivery whose task was lost mid-send is retried on the same clock as
// one whose task was lost before it ran, but never below minDeliveryLease.
func deliveryLease(cfg *config.Config) time.Duration {
	return max(requeueAfter(cfg), minDeliveryLease)
}

// newDeliveryService builds the delivery service with the configured lease.
func newDeliveryService(db *gorm.DB, provider domain.Provider, cfg *config.Config) *deliverysvc.Service {
	return deliverysvc.NewService(db, provider).WithLease(deliveryLease(cfg))
}

// notificationEnqueuer adapts asynqx.Client to notification.Enqueuer. Enqueuing
// a row the sweep already queued within the same time bucket is a no-op that
// asynqx reports as a duplicate, not an error.
type notificationEnqueuer struct {
	c      *asynqx.Client
	bucket time.Duration // cfg.Jobs.NotificationRequeueAfter
}

func (e notificationEnqueuer) Enqueue(ctx context.Context, taskType string, payload []byte) error {
	_, err := e.c.Enqueue(ctx, asynqx.Job{
		Type:    taskType,
		Payload: payload,
		ID:      deliveryTaskID(taskType, payload, time.Now(), e.bucket),
		Queue:   asynqx.QueueCritical,
		Timeout: deliveryTimeout,
	})
	return err
}

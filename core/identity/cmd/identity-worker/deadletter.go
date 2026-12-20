package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// The dead-letter path of the jobs (RFC §6.9, ADR-0031). An Asynq task that used
// its whole retry budget is parked in MongoDB `failed_events`; audit-api lists it.
// A job record is not replayable: the jobs recur on their next scheduled run.
// Events are not parked here any more: identity-worker publishes none (the
// orchestrator owns the Kafka producer and parks an unpublishable event, ADR-0039).
// With MONGO_URI unset a job that gave up is logged and dropped.

const (
	// parkTimeout bounds one Park call, as the old worker's deadletter.Sink did.
	parkTimeout = 5 * time.Second
	// maxErrorLen caps one stored error message, like the relay's last_error.
	maxErrorLen = 2000
)

var errMongoNotReady = errors.New("mongodb is not connected")

// parker is the part of *mongostore.Store the sink uses.
type parker interface {
	ParkFailedEvent(ctx context.Context, in mongostore.ParkInput) (*mongostore.FailedEvent, error)
}

// mongoConn holds the background MongoDB connection. MongoDB is off every
// synchronous path (ADR-0004): it connects in the background and the worker
// never waits for it. Until it is up every call returns errMongoNotReady, which
// the sink reports as "not parked" so the transport keeps the event retryable.
type mongoConn struct {
	cfg   config.MongoConfig
	store atomic.Pointer[mongostore.Store]
}

func (m *mongoConn) get() (*mongostore.Store, error) {
	if s := m.store.Load(); s != nil {
		return s, nil
	}
	return nil, errMongoNotReady
}

// ParkFailedEvent implements parker over the live store.
func (m *mongoConn) ParkFailedEvent(ctx context.Context, in mongostore.ParkInput) (*mongostore.FailedEvent, error) {
	s, err := m.get()
	if err != nil {
		return nil, err
	}
	return s.ParkFailedEvent(ctx, in)
}

// Ping is the optional readiness probe.
func (m *mongoConn) Ping(ctx context.Context) error {
	s, err := m.get()
	if err != nil {
		return err
	}
	return s.Ping(ctx)
}

// run connects, retrying with capped backoff while MongoDB is down, then holds
// the connection until ctx is cancelled and closes it.
func (m *mongoConn) run(ctx context.Context, logger *slog.Logger) error {
	backoff := time.Second
	const maxBackoff = 30 * time.Second
	for {
		s, err := mongostore.Open(ctx, mongostore.Config{
			URI: m.cfg.URI, Database: m.cfg.Database, ConnectTimeout: m.cfg.ConnectTimeout,
			ServerSelectionTimeout: m.cfg.ServerSelectionTimeout, OpTimeout: m.cfg.OpTimeout,
		})
		if err == nil {
			m.store.Store(s)
			logger.Info("mongodb connected", slog.String("database", m.cfg.Database))
			<-ctx.Done()
			m.store.Store(nil)
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = s.Close(closeCtx)
			return nil
		}
		// err comes from mongostore and never contains the URI.
		logger.Error("mongodb unavailable: dead-letter parking is degraded; the relay keeps running",
			slog.Any("error", err), slog.Duration("retry_in", backoff))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// parkSink parks the jobs that gave up, over a parker. A non-nil error from ParkJob
// means "not parked".
type parkSink struct {
	store   parker
	metrics *telemetry.Metrics // counts dead_letter_total{consumer}; nil when metrics are off
	timeout time.Duration
}

func newParkSink(store parker, m *telemetry.Metrics) *parkSink {
	return &parkSink{store: store, metrics: m, timeout: parkTimeout}
}

// ParkJob records an Asynq task that used its whole retry budget in failed_events
// (RFC §6.9); a link mail is parked redacted (no token, no address). It is detached from ctx's cancellation and bounded by the timeout,
// bounded by parkTimeout. A job record is visible to audit-api but is not replayable: the
// jobs recur on their next scheduled run.
func (s *parkSink) ParkJob(ctx context.Context, f asynqx.FailedTask) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("deadletter: panic parking job: %v", r)
		}
	}()
	if s == nil || s.store == nil {
		return errMongoNotReady
	}
	payload, msg := f.Payload, errMessage(f.Err)
	if f.Type == linkmail.TaskSendLink {
		// The payload is a live link (the raw token) and an address: park
		// only the kind of link, and an error without either.
		payload, msg = linkmail.Redact(f.Payload), linkmail.Scrub(f.Payload, msg)
	}
	in := mongostore.JobParkInput(f.Queue, f.ID, f.Type, payload, f.Retried+1, msg)
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
	defer cancel()
	if _, err := s.store.ParkFailedEvent(pctx, in); err != nil {
		return fmt.Errorf("deadletter: park job %s (%s): %w", f.ID, f.Type, err)
	}
	if s.metrics != nil {
		s.metrics.DeadLettered(in.Consumer)
	}
	return nil
}

func errMessage(err error) string {
	if err == nil {
		return "unknown error"
	}
	msg := strings.ToValidUTF8(err.Error(), "")
	if len(msg) > maxErrorLen {
		msg = strings.ToValidUTF8(msg[:maxErrorLen], "")
	}
	return msg
}

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	temporalworker "go.temporal.io/sdk/worker"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/activities"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identityflow"
)

// flowRegistry is what registerFlows needs of a Temporal worker.
type flowRegistry interface {
	identityflow.Registry
	eventflow.Registry
}

// registerFlows puts the identity workflows and all of their activities, and the
// publish workflow and activity they hand events to, on one worker: they share a
// task queue, so one worker must answer to all of them. Activities are
// registered under the NAME the contract gives them, not the Go method name: the
// workflows call them by those strings, so a renamed method must not silently
// change what answers to them.
func registerFlows(r flowRegistry, a *activities.Activities, ev *eventflow.Activities) {
	identityflow.Register(r)
	for _, e := range []struct {
		name string
		fn   any
	}{
		{identityflow.ActivityActivateUser, a.ActivateUser},
		{identityflow.ActivityChangeRole, a.ChangeRole},
		{identityflow.ActivityUpdateProfile, a.UpdateProfile},
		{identityflow.ActivitySetSessionVersion, a.SetTokenVersion},
	} {
		r.RegisterActivityWithOptions(e.fn, activity.RegisterOptions{Name: e.name})
	}
	eventflow.Register(r, ev)
}

// temporalState is the connected client, once the worker has started on it. It
// backs the non-fatal "temporal" readiness check: the process is up and serving
// when Temporal is down, it only cannot run workflows yet.
type temporalState struct {
	mu sync.RWMutex
	c  temporalclient.Client
}

func (s *temporalState) set(c temporalclient.Client) { s.mu.Lock(); s.c = c; s.mu.Unlock() }

func (s *temporalState) check(ctx context.Context) error {
	s.mu.RLock()
	c := s.c
	s.mu.RUnlock()
	if c == nil {
		return errors.New("temporal worker not started")
	}
	_, err := c.CheckHealth(ctx, &temporalclient.CheckHealthRequest{})
	return err
}

// runTemporal runs the Temporal worker until ctx is cancelled: the identity
// workflows and their activities on cfg.Temporal.IdentityTaskQueue, at most
// cfg.Temporal.MaxConcurrentActivities at a time. It builds a fresh client and
// worker on every attempt and retries with capped exponential backoff rather than
// giving up after one failure: Start can fail on Temporal being reachable yet its
// namespace not existing yet (temporalio/auto-setup takes real time to create it
// while the stack comes up), and a client that already failed can keep reporting
// the same stale "connection refused" after the server is back.
//
// It returns an error only for a configuration that can never work (a bad
// HostPort or Namespace string). It is registered as a critical component for
// that reason: a permanent misconfiguration must not leave registration and role
// changes silently dead behind a healthy readiness probe.
func runTemporal(ctx context.Context, logger *slog.Logger, deps *infra.Dependencies, cfg *config.Config, ts *temporalState, ev *eventflow.Activities) error {
	backoff := time.Second
	const maxBackoff = 30 * time.Second
	for {
		tc, err := libtemporal.Connect(cfg)
		if err != nil {
			return fmt.Errorf("build temporal client: %w", err)
		}
		w := temporalworker.New(tc, cfg.Temporal.IdentityTaskQueue, temporalworker.Options{MaxConcurrentActivityExecutionSize: cfg.Temporal.MaxConcurrentActivities})
		registerFlows(w, activities.New(newService(deps, cfg)), ev)

		if err := w.Start(); err != nil {
			tc.Close()
			logger.Error("temporal worker failed to start, will retry", slog.Any("error", err), slog.Duration("retry_in", backoff))
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}
		ts.set(tc)
		logger.Info("temporal worker started", slog.String("task_queue", cfg.Temporal.IdentityTaskQueue))
		<-ctx.Done()
		w.Stop()
		ts.set(nil)
		tc.Close()
		return nil
	}
}

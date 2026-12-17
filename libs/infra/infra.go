// Package infra opens the shared infrastructure clients (Postgres, Redis)
// every service binary needs. It deliberately imports no domain module and no
// Temporal code: each service's cmd/<binary>/wire.go does its own module wiring, so a
// binary only links the modules it actually runs (RFC §4.4; the Week 2
// review's point that every binary used to build every module through the
// old shared bootstrap package).
package infra

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/cache"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/db"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/router"
)

// Dependencies holds the shared infrastructure clients — connecting to
// Postgres/Redis is identical work for every service binary, so it lives here
// once instead of being duplicated across main.go files that would
// inevitably drift.
type Dependencies struct {
	DB *gorm.DB
	// Auth, Queues and Cache are the three Redis instances (config.RedisConfig):
	// authorization entries and login limits, Asynq queues, and the cache.
	Auth   *redis.Client
	Queues *redis.Client
	Cache  *redis.Client
}

func Connect(cfg *config.Config) (*Dependencies, error) {
	gdb, err := db.Open(cfg.Postgres)
	if err != nil {
		return nil, fmt.Errorf("connect to postgres: %w", err)
	}
	d := &Dependencies{DB: gdb}
	for _, r := range []struct {
		name string
		ep   config.RedisEndpoint
		dst  **redis.Client
	}{{"auth", cfg.Redis.Auth, &d.Auth}, {"queues", cfg.Redis.Queues, &d.Queues}, {"cache", cfg.Redis.Cache, &d.Cache}} {
		c, err := cache.Open(r.ep)
		if err != nil {
			d.Close()
			return nil, fmt.Errorf("connect to the %s redis: %w", r.name, err)
		}
		*r.dst = c
	}
	return d, nil
}

// HealthCheckers returns the dependency checks for /health/ready
// (libs/router). Shared because every service has the same
// dependencies; libs/runtime serves them on each binary's internal listener.
func (d *Dependencies) HealthCheckers() map[string]router.Checker {
	return map[string]router.Checker{
		"postgres":     func(ctx context.Context) error { return db.Ping(ctx, d.DB) },
		"redis-auth":   func(ctx context.Context) error { return d.Auth.Ping(ctx).Err() },
		"redis-queues": func(ctx context.Context) error { return d.Queues.Ping(ctx).Err() },
		"redis-cache":  func(ctx context.Context) error { return d.Cache.Ping(ctx).Err() },
	}
}

// ReadinessChecks is HealthCheckers in the plain func shape libs/runtime adds to
// /health/ready, so runtime needs neither this package nor libs/router.
func (d *Dependencies) ReadinessChecks() map[string]func(context.Context) error {
	checks := map[string]func(context.Context) error{}
	for name, c := range d.HealthCheckers() {
		checks[name] = c
	}
	return checks
}

// Close releases the connections. Safe on a nil receiver.
func (d *Dependencies) Close() {
	if d == nil {
		return
	}
	if d.DB != nil {
		if sqlDB, err := d.DB.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
	for _, c := range []*redis.Client{d.Auth, d.Queues, d.Cache} {
		if c != nil {
			_ = c.Close()
		}
	}
}

// Of returns the Dependencies a binary handed to runtime.WithDependencies(Connect)
// (runtime.Process.Deps holds it as an interface so libs/runtime does not link
// this package), or nil when d is nil or something else.
func Of(d any) *Dependencies {
	deps, _ := d.(*Dependencies)
	return deps
}

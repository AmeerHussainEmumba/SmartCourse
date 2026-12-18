package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	analyticsia "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/handlers/internalapi"
	checkrepo "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/repository/check"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/plain"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/token"

	"github.com/gin-gonic/gin"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/clients/failedevents"
	statscontroller "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/controllers/v1/stats"
	statshandler "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/handlers/v1/stats"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/router"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
)

// shutdownTimeout bounds the HTTP server's drain.
const shutdownTimeout = 15 * time.Second

// buildRouter builds the public engine: health and the analytics routes. It
// deliberately does not mount /metrics: that is served only on the internal
// listener (METRICS_HTTP_ADDR) that libs/runtime starts (design §6).
func buildRouter(cfg *config.Config, deps *infra.Dependencies, obs *infra.Observability) (*gin.Engine, func(context.Context), error) {
	r, err := router.NewWithOptions(router.Options{
		Env:            cfg.Env,
		AllowedOrigins: cfg.CORSAllowedOrigins,
		TrustedProxies: cfg.TrustedProxies,
		MaxBodyBytes:   cfg.MaxBodyBytes,
		HSTS:           cfg.EnableHSTS,
		Observe:        obs.Middleware(),
	})
	if err != nil {
		return nil, nil, fmt.Errorf("invalid router configuration: %w", err)
	}
	router.RegisterHealth(r, deps.HealthCheckers())
	closeRoutes := registerRoutes(r, deps, cfg)
	return r, closeRoutes, nil
}

// wire registers the HTTP server as the one critical component.
func wire(p *runtime.Process) error {
	r, closeRoutes, err := buildRouter(p.Config, infra.Of(p.Deps), p.Obs)
	if err != nil {
		return err
	}
	cfg := p.Config
	srv := router.NewServer(fmt.Sprintf(":%d", cfg.HTTPPort), r, router.ServerOptions{
		ReadTimeout:  cfg.HTTPReadTimeout,
		WriteTimeout: cfg.HTTPWriteTimeout,
		IdleTimeout:  cfg.HTTPIdleTimeout,
	})
	p.OnShutdown("routes", func(ctx context.Context) error { closeRoutes(ctx); return nil })
	p.Go("http", func(ctx context.Context) error {
		errc := make(chan error, 1)
		go func() { errc <- srv.ListenAndServe() }()
		p.Logger.Info("analytics-api listening", slog.Int("port", cfg.HTTPPort))
		select {
		case err := <-errc:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case <-ctx.Done():
			sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()
			return srv.Shutdown(sctx)
		}
	}, runtime.Critical())

	isrv, err := newInternalServer(p)
	if err != nil {
		return err
	}
	p.Go("internal-api", func(ctx context.Context) error {
		errc := make(chan error, 1)
		go func() { errc <- isrv.ListenAndServe() }()
		select {
		case err := <-errc:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case <-ctx.Done():
			sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()
			return isrv.Shutdown(sctx)
		}
	}, runtime.Critical())
	return nil
}

// registerRoutes wires core/analytics/analytics's HTTP routes onto r. Read-only
// and already decoupled — analytics learns about the rest of the system
// through the relay/outbox, never a direct call into another module's
// service layer, which made it the lowest-risk candidate to split out first
// (ADR-0023). The returned func releases what the routes hold (the MongoDB
// connection); call it on shutdown.
func registerRoutes(r *gin.Engine, deps *infra.Dependencies, cfg *config.Config) (closeFn func(context.Context)) {
	api := r.Group("/api/v1")
	svc := statssvc.NewService(deps.DB, deps.Cache)
	closeFn = func(context.Context) {}
	if cfg.Mongo.Configured() {
		lazy := failedevents.NewLazyStore(mongostore.Config{
			URI: cfg.Mongo.URI, Database: cfg.Mongo.Database, ConnectTimeout: cfg.Mongo.ConnectTimeout,
			ServerSelectionTimeout: cfg.Mongo.ServerSelectionTimeout, OpTimeout: cfg.Mongo.OpTimeout,
		})
		svc = svc.WithFailedEvents(failedevents.NewSource(lazy))
		closeFn = func(ctx context.Context) { _ = lazy.Close(ctx) }
	}
	statscontroller.RegisterRoutes(api, statshandler.NewHandler(svc), auth.NewAuthenticator(cfg.JWT, auth.NewEntries(deps.Auth, cfg.AuthRedis)))
	return closeFn
}

const internalMaxBody = 4 << 20

// newInternalServer builds the internal listener (INTERNAL_API_ADDR, default
// :8192): the steps of the twice-daily stats check, behind the service token,
// never published to the host.
func newInternalServer(p *runtime.Process) (*http.Server, error) {
	cfg := p.Config
	ring := token.KeyRing{CurrentID: cfg.InternalAPI.KeyID, Current: cfg.InternalAPI.SigningKey, Previous: cfg.InternalAPI.PreviousKeys}
	v, err := token.NewVerifier("analytics", ring, cfg.InternalAPI.Issuers...)
	if err != nil {
		return nil, fmt.Errorf("internal API: %w", err)
	}
	r, err := router.NewWithOptions(router.Options{Env: cfg.Env, MaxBodyBytes: internalMaxBody, Observe: p.Obs.Middleware()})
	if err != nil {
		return nil, fmt.Errorf("invalid internal router configuration: %w", err)
	}
	analyticsia.Register(r.Group("/", plain.RequireToken(v)), checkrepo.New(infra.Of(p.Deps).DB))
	return router.NewServer(cfg.InternalAPI.Addr, r, router.ServerOptions{
		ReadTimeout: 10 * time.Second, WriteTimeout: 25 * time.Second, IdleTimeout: 60 * time.Second,
	}), nil
}

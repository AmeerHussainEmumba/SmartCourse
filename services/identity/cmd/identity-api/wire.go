package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/router"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identity"
)

// shutdownGrace bounds the drain of in-flight requests (inside runtime's shutdown timeout).
const shutdownGrace = 15 * time.Second

// wire registers the one component identity-api runs: the public HTTP server.
// Its failure is critical (an API that is not serving must not look alive). The
// token-version re-seeder is NOT here: it runs in identity-worker.
func wire(p *runtime.Process) error {
	// A lazy Temporal client: building it never fails because Temporal is down. A
	// request that needs a workflow answers 503 until it is reachable. The tracing
	// interceptor makes StartWorkflow a span the workflow run continues in
	// identity-worker; added only when tracing is on.
	libtemporal.Observe(libtemporal.Observability{Tracing: p.Obs.TracingEnabled()})
	tc, err := libtemporal.Connect(p.Config)
	if err != nil {
		return fmt.Errorf("build temporal client: %w", err)
	}
	p.OnShutdown("temporal-client", func(context.Context) error { tc.Close(); return nil })
	r, err := newRouter(p.Config, infra.Of(p.Deps), p.Obs, eventflow.TemporalRunner{Client: tc, Queue: p.Config.Temporal.IdentityTaskQueue, Actor: requestActor})
	if err != nil {
		return err
	}
	srv := router.NewServer(fmt.Sprintf(":%d", p.Config.HTTPPort), r, router.ServerOptions{
		ReadTimeout:  p.Config.HTTPReadTimeout,
		WriteTimeout: p.Config.HTTPWriteTimeout,
		IdleTimeout:  p.Config.HTTPIdleTimeout,
	})
	p.Go("http", func(ctx context.Context) error { return serve(ctx, p.Logger, srv) }, runtime.Critical())
	return nil
}

// serve runs srv until ctx is cancelled, then drains in-flight requests.
func serve(ctx context.Context, logger *slog.Logger, srv *http.Server) error {
	errc := make(chan error, 1)
	go func() {
		logger.Info("identity-api listening", slog.String("addr", srv.Addr))
		errc <- srv.ListenAndServe()
	}()
	select {
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		// ctx is already cancelled; the drain gets its own bound.
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
}

// newRouter builds the public router: the identity routes and the public
// health routes, with tracing and request metrics recorded by obs. It does not
// mount /metrics: that is served by the internal listener (libs/runtime).
func newRouter(cfg *config.Config, deps *infra.Dependencies, obs *infra.Observability, runner eventflow.Runner) (*gin.Engine, error) {
	r, err := router.NewWithOptions(router.Options{
		Env:            cfg.Env,
		AllowedOrigins: cfg.CORSAllowedOrigins,
		TrustedProxies: cfg.TrustedProxies,
		MaxBodyBytes:   cfg.MaxBodyBytes,
		HSTS:           cfg.EnableHSTS,
		Observe:        obs.Middleware(),
	})
	if err != nil {
		return nil, fmt.Errorf("invalid router configuration: %w", err)
	}
	router.RegisterHealth(r, deps.HealthCheckers())
	registerRoutes(r, deps, cfg, runner)
	return r, nil
}

// registerRoutes wires services/identity/identity's HTTP routes onto r. Fully
// self-contained: no other module reads identity's tables directly; everyone
// else gets the caller's identity from the JWT claims (auth.FromContext), never
// a lookup into `users`. See ADR-0023.
func registerRoutes(r *gin.Engine, deps *infra.Dependencies, cfg *config.Config, runner eventflow.Runner) {
	api := r.Group("/api/v1")

	identityRepo := identity.NewRepository(deps.DB)
	identitySvc := identity.NewService(identityRepo, deps.RDB, cfg.JWT, cfg.Argon, identity.LoggingEmailSender{}).
		WithRunner(runner)
	identity.RegisterRoutes(api, identitySvc, cfg.JWT, deps.RDB)
}

// requestActor is the authenticated user of the request, which the flows' events
// carry as actor_id (eventflow.ActorPropagator).
func requestActor(ctx context.Context) (uuid.UUID, bool) {
	id, ok := auth.FromContext(ctx)
	return id.UserID, ok
}

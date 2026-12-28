package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/gin-gonic/gin"

	authroutes "github.com/AmeerHussainEmumba/SmartCourse/core/identity/controllers/v1/auth"
	userroutes "github.com/AmeerHussainEmumba/SmartCourse/core/identity/controllers/v1/user"
	identityia "github.com/AmeerHussainEmumba/SmartCourse/core/identity/handlers/internalapi"
	authhandler "github.com/AmeerHussainEmumba/SmartCourse/core/identity/handlers/v1/auth"
	userhandler "github.com/AmeerHussainEmumba/SmartCourse/core/identity/handlers/v1/user"
	linkmail "github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	accountsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/account"
	sessionsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/session"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/stats"
	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	iaserver "github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/ratelimit"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/router"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
)

// shutdownGrace bounds the drain of in-flight requests (inside runtime's shutdown timeout).
const shutdownGrace = 15 * time.Second

// asynqNamespace prefixes identity's queues (identity-worker runs them).
const asynqNamespace = "identity"

// wire registers the two components identity-api runs: the public HTTP server and
// the internal listener the orchestrator calls (ADR-0039). Both are critical (an
// API that is not serving must not look alive). The scheduled jobs are NOT
// here: they run in identity-worker.
func wire(p *runtime.Process) error {
	// A lazy Temporal client: building it never fails because Temporal is down. A
	// request that needs a workflow answers 503 until it is reachable. The tracing
	// interceptor makes StartWorkflow a span the workflow run continues in
	// orchestrator; added only when tracing is on.
	libtemporal.Observe(libtemporal.Observability{Tracing: p.Obs.TracingEnabled()})
	tc, err := libtemporal.Connect(p.Config)
	if err != nil {
		return fmt.Errorf("build temporal client: %w", err)
	}
	p.OnShutdown("temporal-client", func(context.Context) error { tc.Close(); return nil })
	// No request waits for its workflow (owner decision 2026-12-28): the
	// activation and the role change answer 202, and the role change's status
	// read looks the run up. The converter is the client's, so Lookup can read
	// the memo when the payload codec is on.
	conv, err := libtemporal.DataConverter(p.Config)
	if err != nil {
		return fmt.Errorf("temporal data converter: %w", err)
	}
	runner := eventflow.TemporalRunner{Client: tc, Queue: p.Config.Temporal.IdentityTaskQueue, Actor: requestActor, Converter: conv}
	queue := asynqx.NewClient(asynqx.RedisClient(p.Config.Redis.Queues.Addr, p.Config.Redis.Queues.Password, p.Config.Redis.Queues.DB), asynqx.WithNamespace(asynqNamespace))
	p.OnShutdown("asynq-client", func(context.Context) error { return queue.Close() })
	if err := p.Obs.Register(ratelimit.FailOpen); err != nil {
		return fmt.Errorf("register rate-limit metrics: %w", err)
	}
	r, err := newRouter(p.Config, infra.Of(p.Deps), p.Obs, runner, queue)
	if err != nil {
		return err
	}
	srv := router.NewServer(fmt.Sprintf(":%d", p.Config.HTTPPort), r, router.ServerOptions{
		ReadTimeout:  p.Config.HTTPReadTimeout,
		WriteTimeout: p.Config.HTTPWriteTimeout,
		IdleTimeout:  p.Config.HTTPIdleTimeout,
	})
	p.Go("http", func(ctx context.Context) error { return serve(ctx, p.Logger, srv) }, runtime.Critical())

	// The internal listener: the steps the orchestrator calls to run the identity
	// flows. A separate address, never published to the host, behind the service
	// token; a bind failure is a configuration error, so it is critical.
	deps := infra.Of(p.Deps)
	isrv, err := newInternalServer(p, usersvc.NewService(deps.DB, auth.NewEntries(deps.Auth, p.Config.AuthRedis), nil))
	if err != nil {
		return err
	}
	p.Go("internal-api", func(ctx context.Context) error { return serve(ctx, p.Logger, isrv) }, runtime.Critical())
	return nil
}

// internalMaxBody caps a request to the internal API: its bodies are a few ids.
const internalMaxBody = 1 << 20

// newInternalServer builds the internal listener: the same hardened router as the
// public one, with the service token required on every route, and only the
// service's internal routes on it.
func newInternalServer(p *runtime.Process, svc *usersvc.Service) (*http.Server, error) {
	cfg := p.Config
	ring := internalapi.KeyRing{CurrentID: cfg.InternalAPI.KeyID, Current: cfg.InternalAPI.SigningKey, Previous: cfg.InternalAPI.PreviousKeys}
	v, err := internalapi.NewVerifier("identity", ring, cfg.InternalAPI.Issuers...)
	if err != nil {
		return nil, fmt.Errorf("internal API: %w", err)
	}
	r, err := router.NewWithOptions(router.Options{
		Env:          cfg.Env,
		MaxBodyBytes: internalMaxBody,
		Observe:      p.Obs.Middleware(),
	})
	if err != nil {
		return nil, fmt.Errorf("invalid internal router configuration: %w", err)
	}
	// The steps run the service's own database steps: no runner (a step never starts
	// a workflow), the same repository the public routes use.
	steps := r.Group("/", iaserver.RequireToken(v))
	identityia.Register(steps, svc)
	identityia.RegisterStats(steps, statssvc.NewService(infra.Of(p.Deps).DB))
	return router.NewServer(cfg.InternalAPI.Addr, r, router.ServerOptions{
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 25 * time.Second, // above the orchestrator's 20 s call timeout
		IdleTimeout:  60 * time.Second,
	}), nil
}

// newService is the identity service the internal steps run on: the database and
// Redis, built the way the public routes build it, without a workflow runner.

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
func newRouter(cfg *config.Config, deps *infra.Dependencies, obs *infra.Observability, runner usersvc.Flows, queue linkmail.Enqueuer) (*gin.Engine, error) {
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
	registerRoutes(r, deps, cfg, runner, queue)
	return r, nil
}

// registerRoutes wires core/identity's HTTP routes onto r. Fully
// self-contained: no other module reads identity's tables directly; everyone
// else gets the caller's identity from the JWT claims (auth.FromContext), never
// a lookup into `users`. See ADR-0023.
func registerRoutes(r *gin.Engine, deps *infra.Dependencies, cfg *config.Config, runner usersvc.Flows, queue linkmail.Enqueuer) {
	api := r.Group("/api/v1")
	entries := auth.NewEntries(deps.Auth, cfg.AuthRedis)
	// Rate limits live in the queues-and-rate-limits Redis (durable); while it
	// is down the login limits hold in process instead of failing open.
	limiter := ratelimit.New(deps.Queues).WithLocalFallback()
	// Two argon2 pools: hashing a new password (verify, reset) and checking one
	// (login), so a flood of one cannot starve the other.
	setGate, loginGate := auth.NewArgonGate(cfg.Argon), auth.NewArgonGate(cfg.Argon)

	sessions := sessionsvc.NewService(deps.DB, entries, deps.Auth, cfg.JWT, cfg.Session, cfg.Argon, loginGate).WithLimiter(limiter)
	accounts := accountsvc.NewService(deps.DB, entries, deps.Auth, queue, runner, cfg.Argon, setGate).WithLimiter(limiter)
	users := usersvc.NewService(deps.DB, entries, runner)
	// identity-api reads its own Postgres for a missing entry instead of sending
	// the client to refresh.
	authn := auth.NewAuthenticator(cfg.JWT, entries).WithFallback(sessions.Fallback)

	authroutes.RegisterRoutes(api, authhandler.NewHandler(accounts, sessions), authn, limiter)
	userroutes.RegisterRoutes(api, userhandler.NewHandler(users), authn, limiter)
}

// requestActor is the authenticated user of the request, which the flows' events
// carry as actor_id (eventflow.ActorPropagator).
func requestActor(ctx context.Context) (uuid.UUID, bool) {
	id, ok := auth.FromContext(ctx)
	return id.UserID, ok
}

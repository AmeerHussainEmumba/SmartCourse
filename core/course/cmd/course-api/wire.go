package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	categorycontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/category"
	certificatecontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/certificate"
	coursecontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/course"
	enrollmentcontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/enrollment"
	courseia "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/internalapi"
	cataloguehandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/catalogue"
	categoryhandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/category"
	certificatehandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/certificate"
	coursehandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/course"
	enrollmenthandler "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/v1/enrollment"
	cataloguesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/catalogue"
	categorysvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/category"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/idempotency"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	iaserver "github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/ratelimit"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/router"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
)

// shutdownGrace bounds the HTTP server's drain of in-flight requests.
const shutdownGrace = 15 * time.Second

// wire is course-api's runtime wiring: the Temporal client (lazy, so an outage
// never blocks start-up; the API uses it to start the publish, lifecycle,
// enrollment, completion and category-delete workflows without waiting, and to
// look a run up for the status reads, ADR-0048), the public router and the
// HTTP server as a critical component. /metrics is not on this router: the
// runtime serves it on the internal listener.
func wire(p *runtime.Process) error {
	cfg := p.Config
	// The tracing interceptor makes StartWorkflow a span whose context the
	// workflow run continues in orchestrator-worker; added only when tracing is on.
	libtemporal.Observe(libtemporal.Observability{Tracing: p.Obs.TracingEnabled()})
	tc, err := libtemporal.Connect(cfg)
	if err != nil {
		return fmt.Errorf("build temporal client: %w", err)
	}
	p.OnShutdown("temporal", func(context.Context) error { tc.Close(); return nil })

	// Publish starts PublishCourseWorkflow on the publish queue, with the
	// instructor as the flow's actor.
	starter := eventflow.TemporalRunner{Client: tc, Queue: cfg.Temporal.PublishFlowTaskQueue, Actor: requestActor}
	// Enroll, withdraw, the completion of a course, the lifecycle and the
	// category delete run on the course queue. No request waits: each answers
	// 202 and the status reads look the run up (owner decision 2026-12-28). The
	// converter is the client's, so Lookup can read the memo when the payload
	// codec is on.
	conv, err := libtemporal.DataConverter(cfg)
	if err != nil {
		return fmt.Errorf("temporal data converter: %w", err)
	}
	flows := eventflow.TemporalRunner{Client: tc, Queue: cfg.Temporal.CourseTaskQueue, Actor: requestActor, Converter: conv}
	r, err := newRouter(p, starter, flows)
	if err != nil {
		return err
	}
	srv := router.NewServer(fmt.Sprintf(":%d", cfg.HTTPPort), r, router.ServerOptions{
		ReadTimeout:  cfg.HTTPReadTimeout,
		WriteTimeout: cfg.HTTPWriteTimeout,
		IdleTimeout:  cfg.HTTPIdleTimeout,
	})
	p.Go("http", serve(p, "course-api", srv), runtime.Critical())

	// The internal listener: the steps the orchestrator calls to run the publish
	// flow (ADR-0039). A separate address, never published to the host, behind the
	// service token; a bind failure is a configuration error, so it is critical.
	isrv, err := newInternalServer(p)
	if err != nil {
		return err
	}
	p.Go("internal-api", serve(p, "course-api internal", isrv), runtime.Critical())
	return nil
}

// serve runs srv until ctx is cancelled, then drains it for shutdownGrace.
func serve(p *runtime.Process, name string, srv *http.Server) func(context.Context) error {
	return func(ctx context.Context) error {
		errc := make(chan error, 1)
		go func() {
			p.Logger.Info(name+" listening", slog.String("addr", srv.Addr))
			errc <- srv.ListenAndServe()
		}()
		select {
		case err := <-errc:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case <-ctx.Done():
		}
		shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
		defer cancel()
		return srv.Shutdown(shutCtx)
	}
}

// internalMaxBody caps a request to the internal API: a PublishOutline carries a
// whole course detail, so it is larger than a public request, but still bounded.
const internalMaxBody = 4 << 20

// newInternalServer builds the internal listener: the same hardened router as the
// public one, with the service token required on every route, and only the
// service's internal routes on it.
func newInternalServer(p *runtime.Process) (*http.Server, error) {
	cfg := p.Config
	ring := internalapi.KeyRing{CurrentID: cfg.InternalAPI.KeyID, Current: cfg.InternalAPI.SigningKey, Previous: cfg.InternalAPI.PreviousKeys}
	v, err := internalapi.NewVerifier("course", ring, cfg.InternalAPI.Issuers...)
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
	// The steps run the service's own database steps: no starter (a step never
	// starts a workflow), the same repositories the public routes use.
	deps := infra.Of(p.Deps)
	steps := r.Group("/", iaserver.RequireToken(v))
	courseia.Register(steps, newCourseService(deps, cfg, newStore(cfg), nil, nil), newEnrollmentService(deps, cfg, nil))
	courseia.RegisterStats(steps, statssvc.NewService(deps.DB))
	courseia.RegisterCategory(steps, newCategoryService(deps, cfg, nil))
	return router.NewServer(cfg.InternalAPI.Addr, r, router.ServerOptions{
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 25 * time.Second, // above the orchestrator's 20 s call timeout
		IdleTimeout:  60 * time.Second,
	}), nil
}

// newCourseService builds the course service the public routes and the
// internal steps share: the publish starter (nil on the internal listener),
// the authorization entries Promote re-checks, the outline cache and the asset
// store. Without a store, uploads answer 503 and a publish whose lessons name
// an asset fails VerifyAssets (fail closed).
func newCourseService(deps *infra.Dependencies, cfg *config.Config, store objectstore.Store, starter eventflow.Starter, lifecycle coursesvc.FlowRunner) *coursesvc.Service {
	return coursesvc.NewService(deps.DB).WithPublishing(coursesvc.Publishing{
		Starter:   starter,
		Lifecycle: lifecycle,
		Entries:   auth.NewEntries(deps.Auth, cfg.AuthRedis),
		Cache:     deps.Cache,
		Store:     store,
	})
}

// newEnrollmentService builds the enrollment service: the flows its public
// calls start and its status reads look up (nil on the internal listener) and
// the authorization entries its deciding steps re-read.
func newEnrollmentService(deps *infra.Dependencies, cfg *config.Config, flows eventflow.Async) *enrollmentsvc.Service {
	return enrollmentsvc.NewService(deps.DB).WithFlows(flows).WithEntries(auth.NewEntries(deps.Auth, cfg.AuthRedis))
}

// newCategoryService builds the category service: the flows its delete starts
// and its status read looks up (nil on the internal listener) and the
// authorization entries the delete step re-reads.
func newCategoryService(deps *infra.Dependencies, cfg *config.Config, flows eventflow.Async) *categorysvc.Service {
	return categorysvc.NewService(deps.DB).WithFlows(flows).WithEntries(auth.NewEntries(deps.Auth, cfg.AuthRedis))
}

// requestActor is the authenticated user of the request, which the flows' events
// carry as actor_id (eventflow.ActorPropagator).
func requestActor(ctx context.Context) (uuid.UUID, bool) {
	id, ok := auth.FromContext(ctx)
	return id.UserID, ok
}

// newStore is the asset store, or nil when MinIO cannot be configured (uploads
// then answer 503).
func newStore(cfg *config.Config) objectstore.Store {
	store, err := objectstore.New(cfg.MinIO)
	if err != nil {
		slog.Error("asset storage unavailable; POST /assets/upload-url answers 503", slog.Any("error", err))
		return nil
	}
	return store
}

// newRouter builds the public router: the same middleware stack and routes as
// before the split, with public health but no /metrics.
func newRouter(p *runtime.Process, starter eventflow.Starter, flows eventflow.Async) (*gin.Engine, error) {
	if err := p.Obs.Register(ratelimit.FailOpen); err != nil {
		return nil, fmt.Errorf("register rate-limit metrics: %w", err)
	}
	cfg := p.Config
	r, err := router.NewWithOptions(router.Options{
		Env:            cfg.Env,
		AllowedOrigins: cfg.CORSAllowedOrigins,
		TrustedProxies: cfg.TrustedProxies,
		MaxBodyBytes:   cfg.MaxBodyBytes,
		HSTS:           cfg.EnableHSTS,
		Observe:        p.Obs.Middleware(),
	})
	if err != nil {
		return nil, fmt.Errorf("invalid router configuration: %w", err)
	}
	router.RegisterHealth(r, infra.Of(p.Deps).HealthCheckers())
	registerRoutes(r, infra.Of(p.Deps), cfg, newStore(cfg), starter, flows)
	return r, nil
}

// registerRoutes mounts the public routes: categories, the catalogue and
// course authoring and publishing. store may be nil (uploads then answer
// 503), and so may starter (publish then answers 503) and flows (the other
// workflow-starting calls then answer 503).
func registerRoutes(r *gin.Engine, deps *infra.Dependencies, cfg *config.Config, store objectstore.Store, starter eventflow.Starter, flows eventflow.Async) {
	api := r.Group("/api/v1")
	// Every protected route reads the caller's authorization entries in the auth
	// Redis; a missing one answers 401 auth_entry_missing.
	authn := auth.NewAuthenticator(cfg.JWT, auth.NewEntries(deps.Auth, cfg.AuthRedis))

	// Idempotency-Key (RFC §15.1) on POST /courses.
	idem := idempotency.Middleware(deps.DB, idempotency.Options{
		UserID: func(c *gin.Context) (uuid.UUID, bool) {
			id, ok := auth.FromContext(c.Request.Context())
			return id.UserID, ok
		},
	})

	categorycontroller.RegisterRoutes(api, categoryhandler.NewHandler(newCategoryService(deps, cfg, flows)), authn)
	catalogue := cataloguesvc.NewService(deps.DB).WithCache(deps.Cache)
	coursecontroller.RegisterRoutes(api,
		cataloguehandler.NewHandler(catalogue),
		coursehandler.NewHandler(newCourseService(deps, cfg, store, starter, flows), store),
		authn, idem)

	// Enrollments, progress and certificates; the public verification has a
	// per-IP limit (kept in the queues-and-rate-limits Redis).
	limiter := ratelimit.New(deps.Queues)
	enrollmentcontroller.RegisterRoutes(api, enrollmenthandler.NewHandler(newEnrollmentService(deps, cfg, flows)), authn)
	certificatecontroller.RegisterRoutes(api, certificatehandler.NewHandler(certificatesvc.NewService(deps.DB)), authn,
		limiter.Middleware("certificate-verify", ratelimit.PerMinute(30)))
}

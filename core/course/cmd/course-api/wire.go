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
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	certificatecontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/certificate"
	coursecontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/course"
	enrollmentcontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/enrollment"
	progresscontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/progress"
	courseia "github.com/AmeerHussainEmumba/SmartCourse/core/course/handlers/internalapi"
	certificaterepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/certificate"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	progressrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/progress"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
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
// never blocks start-up; only a publish call needs it), the public router and
// the HTTP server as a critical component. /metrics is not on this router: the
// runtime serves it on the internal listener.
func wire(p *runtime.Process) error {
	cfg := p.Config
	// The tracing interceptor makes StartWorkflow a span whose context the
	// workflow run continues in course-worker; added only when tracing is on.
	libtemporal.Observe(libtemporal.Observability{Tracing: p.Obs.TracingEnabled()})
	tc, err := libtemporal.Connect(cfg)
	if err != nil {
		return fmt.Errorf("build temporal client: %w", err)
	}
	p.OnShutdown("temporal", func(context.Context) error { tc.Close(); return nil })

	r, err := newRouter(p, tc)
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
	isrv, err := newInternalServer(p, newCourseService(infra.Of(p.Deps), cfg, tc))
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
func newInternalServer(p *runtime.Process, svc *coursesvc.Service) (*http.Server, error) {
	db := infra.Of(p.Deps).DB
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
	// The steps run the services' own database steps: no runner (a step never starts
	// a workflow), the same repositories the public routes use.
	courseia.Register(r.Group("/", iaserver.RequireToken(v)), courseia.Services{
		Course:       svc,
		Enrollment:   enrollmentsvc.NewService(enrollmentrepo.NewRepository(db)),
		Progress:     progresssvc.NewService(progressrepo.NewRepository(db)),
		Certificates: certificatesvc.NewService(certificaterepo.NewRepository(db)),
	})
	return router.NewServer(cfg.InternalAPI.Addr, r, router.ServerOptions{
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 25 * time.Second, // above the orchestrator's 20 s call timeout
		IdleTimeout:  60 * time.Second,
	}), nil
}

// newCourseService builds the course service with object storage attached, the way
// the public routes and the internal steps both use it. If storage cannot be
// built (bad MinIO settings), upload-url answers 503 and VerifyAssets fails every
// publish whose lessons reference an asset (fail closed).
func newCourseService(deps *infra.Dependencies, cfg *config.Config, tc temporalclient.Client) *coursesvc.Service {
	svc := coursesvc.NewService(courserepo.NewRepository(deps.DB), deps.Cache, tc, cfg.Temporal.PublishFlowTaskQueue).WithCourseQueue(cfg.Temporal.CourseTaskQueue)
	if store, err := objectstore.New(cfg.MinIO); err != nil {
		slog.Error("asset storage unavailable; POST /assets/upload-url answers 503 and publishes that reference assets fail VerifyAssets", slog.Any("error", err))
	} else {
		svc.WithAssetStore(store)
	}
	return svc
}

// newRouter builds the public router: the same middleware stack and routes as
// before the split, with public health but no /metrics.
func newRouter(p *runtime.Process, tc temporalclient.Client) (*gin.Engine, error) {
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
	conv, err := libtemporal.DataConverter(cfg)
	if err != nil {
		return nil, fmt.Errorf("temporal data converter: %w", err)
	}
	registerRoutes(r, infra.Of(p.Deps), cfg, tc, conv)
	return r, nil
}

// registerRoutes wires core/course/services/course, core/course/services/enrollment, and
// core/course/services/progress's HTTP routes onto r. The three stay together, not split
// into three more binaries, because enrollment locks the `courses` row in
// the SAME database transaction it writes an enrollment row in (ADR-0012's
// seat-limit guarantee) — that requires both to run in one process against
// one connection; splitting them would force that lock into a network call.
// See ADR-0023.
// temporal is passed in explicitly, not read off deps — see
// libs/temporal for why identity-api/analytics-api never
// acquire one.
// registerRoutes mounts the public routes. conv is the Temporal client's data
// converter (libtemporal.DataConverter): the enrollment status read decodes the
// memo of a run the same client wrote, so it needs the payload codec when a key is
// configured.
func registerRoutes(r *gin.Engine, deps *infra.Dependencies, cfg *config.Config, temporal temporalclient.Client, conv converter.DataConverter) {
	api := r.Group("/api/v1")
	// Every protected route reads the caller's authorization entries in the auth
	// Redis; a missing one answers 401 auth_entry_missing.
	authn := auth.NewAuthenticator(cfg.JWT, auth.NewEntries(deps.Auth, cfg.AuthRedis))

	// Idempotency-Key (RFC §15.1) on the non-idempotent POST routes.
	idem := idempotency.Middleware(deps.DB, idempotency.Options{
		UserID: func(c *gin.Context) (uuid.UUID, bool) {
			id, ok := auth.FromContext(c.Request.Context())
			return id.UserID, ok
		},
	})

	runner := eventflow.TemporalRunner{Client: temporal, Queue: cfg.Temporal.CourseTaskQueue, Actor: requestActor, Converter: conv}
	courseSvc := newCourseService(deps, cfg, temporal)
	coursecontroller.RegisterRoutes(api, courseSvc, authn, idem)

	enrollmentSvc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(deps.DB)).WithRunner(runner).WithLookup(runner)
	enrollmentcontroller.RegisterRoutes(api, enrollmentSvc, authn, idem)

	progressSvc := progresssvc.NewService(progressrepo.NewRepository(deps.DB)).WithRunner(runner)
	progresscontroller.RegisterRoutes(api, progressSvc, authn)

	// The public verification route (RFC §8.4) takes a per-IP limit, 30 a
	// minute like the identity module's other token-guessing surfaces.
	certificateSvc := certificatesvc.NewService(certificaterepo.NewRepository(deps.DB))
	limiter := ratelimit.New(deps.Auth)
	certificatecontroller.RegisterRoutes(api, certificateSvc, authn,
		limiter.Middleware("certificate-verify", ratelimit.PerMinute(30)))
}

// requestActor is the authenticated user of the request, which the flows' events
// carry as actor_id (eventflow.ActorPropagator).
func requestActor(ctx context.Context) (uuid.UUID, bool) {
	id, ok := auth.FromContext(ctx)
	return id.UserID, ok
}

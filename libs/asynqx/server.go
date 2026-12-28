package asynqx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hibiken/asynq"
	"go.opentelemetry.io/otel/trace"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/logging"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// Server defaults.
const (
	DefaultConcurrency     = 10 // RFC §10.2: the critical pool size
	DefaultShutdownTimeout = 30 * time.Second

	// DefaultDelayedTaskCheckInterval matches the one-second resolution Asynq
	// stores retry times at, so a retry runs within about a second of when the
	// backoff schedules it. The cost is one small Redis check per second per
	// server.
	DefaultDelayedTaskCheckInterval = time.Second
)

// HandlerFunc processes one task. Returning an error schedules a retry (or, on
// the last attempt, exhausts the task); returning nil completes it.
type HandlerFunc func(ctx context.Context, t *Task) error

// FailedTask describes a task that will not be retried again.
type FailedTask struct {
	ID       string
	Type     string
	Queue    string
	Payload  []byte
	Retried  int // retries performed before this final attempt
	MaxRetry int
	Err      error // the final attempt's error; errors.Is(Err, ErrPanic) for a panic
}

// ServerConfig configures a worker Server.
type ServerConfig struct {
	Redis RedisOpt

	// Concurrency bounds simultaneously executing handlers across all queues
	// of this server. Zero means DefaultConcurrency; negative is an error.
	// Asynq sizes one pool per server, not per queue: to give a queue its own
	// pool (RFC §10.2), run a second Server with a single-entry Queues map.
	Concurrency int

	// Namespace prefixes every queue (see Namespace): Queues keys stay logical.
	Namespace Namespace

	// Queues maps queue name to weight. Nil means DefaultQueueWeights (6:3:1).
	Queues map[string]int

	// ShutdownTimeout is how long Run waits for in-flight handlers after its
	// context is cancelled. Handlers still running at the deadline have their
	// context cancelled and their task returned to the queue, to be retried
	// (at-least-once, RFC §10.2). Zero means DefaultShutdownTimeout.
	ShutdownTimeout time.Duration

	// Backoff computes retry delays. Zero value means DefaultBackoff.
	Backoff BackoffConfig
	// RetryDelay overrides Backoff entirely when set.
	RetryDelay RetryDelayFunc

	// OnExhausted is called once for a task whose final attempt failed (retries
	// used up, SkipRetry or ErrDiscard), so the caller can park it, for example as
	// a failed event. It runs on the worker goroutine before the task is
	// archived (deleted, for ErrDiscard); keep it short. A panic inside the hook is
	// recovered and logged.
	OnExhausted func(ctx context.Context, f FailedTask)

	// DelayedTaskCheckInterval is how often scheduled and retry-waiting tasks
	// are moved to pending, and so the granularity of retry timing: a retry due
	// after 2s still waits for the next check. Zero means
	// DefaultDelayedTaskCheckInterval (1s). Asynq's own default of 5s made every
	// retry gap about 5s whatever Backoff said, hiding the doubling.
	DelayedTaskCheckInterval time.Duration

	Logger *slog.Logger
}

// Server runs handlers against the queues. Register handlers with Handle
// before Run or Start.
type Server struct {
	cfg ServerConfig
	srv *asynq.Server
	mux *asynq.ServeMux
	log *slog.Logger

	mu      sync.Mutex
	started bool

	panics    atomic.Int64
	exhausted atomic.Int64
}

// NewServer validates the config and builds the server. It does not touch
// Redis until Start/Run.
func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Redis == nil {
		return nil, errors.New("asynqx: ServerConfig.Redis is required")
	}
	switch {
	case cfg.Concurrency < 0:
		return nil, errors.New("asynqx: negative Concurrency")
	case cfg.Concurrency == 0:
		cfg.Concurrency = DefaultConcurrency
	}
	if cfg.Queues == nil {
		cfg.Queues = DefaultQueueWeights()
	}
	if len(cfg.Queues) == 0 {
		return nil, errors.New("asynqx: empty Queues")
	}
	if err := ValidateNamespace(cfg.Namespace); err != nil {
		return nil, err
	}
	queues := make(map[string]int, len(cfg.Queues))
	for q, w := range cfg.Queues {
		queues[QueueName(cfg.Namespace, q)] = w
		if !validQueue(q) {
			return nil, fmt.Errorf("asynqx: unknown queue %q", q)
		}
		if w <= 0 {
			return nil, fmt.Errorf("asynqx: queue %q has non-positive weight %d", q, w)
		}
	}
	switch {
	case cfg.ShutdownTimeout < 0:
		return nil, errors.New("asynqx: negative ShutdownTimeout")
	case cfg.ShutdownTimeout == 0:
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}
	switch {
	case cfg.DelayedTaskCheckInterval < 0:
		return nil, errors.New("asynqx: negative DelayedTaskCheckInterval")
	case cfg.DelayedTaskCheckInterval == 0:
		cfg.DelayedTaskCheckInterval = DefaultDelayedTaskCheckInterval
	}
	if cfg.RetryDelay == nil {
		b := cfg.Backoff
		if b == (BackoffConfig{}) {
			b = DefaultBackoff
		}
		cfg.RetryDelay = b.Func()
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	s := &Server{cfg: cfg, mux: asynq.NewServeMux(), log: log}
	s.srv = asynq.NewServer(cfg.Redis, asynq.Config{
		Concurrency:              cfg.Concurrency,
		Queues:                   queues,
		StrictPriority:           false, // weighted, not strict: low must not starve
		ShutdownTimeout:          cfg.ShutdownTimeout,
		RetryDelayFunc:           cfg.RetryDelay,
		DelayedTaskCheckInterval: cfg.DelayedTaskCheckInterval,
		ErrorHandler:             asynq.ErrorHandlerFunc(s.onError),
		Logger:                   slogAdapter{log},
	})
	return s, nil
}

// Handle registers h for task type typ. h is wrapped so that a panic is
// recovered and returned as an error wrapping ErrPanic: the attempt fails and
// is retried like any other failure, and the worker process survives.
//
// Each attempt also runs inside a CONSUMER span (libs/telemetry StartJob; a
// no-op unless tracing was set up) and gets a logger carrying job_id in its
// context: use logging.Correlated(ctx) in a handler to log with job_id,
// trace_id and span_id (RFC §12.4). A completed attempt logs one INFO line,
// "job completed" (type, duration_ms; the task id is the job_id, and Servers' logger adds queue). The
// span is a child of the enqueuing span when the task carries a traceparent
// header (Client.Enqueue sets it from the enqueuer's context), and starts a
// fresh trace otherwise (scheduler-driven jobs, tasks enqueued before the
// header existed).
func (s *Server) Handle(typ string, h HandlerFunc) { s.handle(typ, h, false) }

// HandleSensitive is Handle for a task whose payload must not outlive it,
// such as a secret link. A failure the handler wrapper sees on the last
// attempt (an error, SkipRetry, a panic or the task's timeout) wraps
// ErrDiscard, so OnExhausted still runs and the task is deleted at once
// instead of kept in Asynq's archive (90 days). Earlier attempts retry as
// usual.
//
// Asynq can still archive the task without the handler returning: when its
// lease expires (the worker was killed, or Redis was lost for longer than
// the lease) or after Inspector.CancelProcessing. The owner of such a task
// must sweep its archive (identity-worker's identity:sweep-archived-links
// removes archived link mails within about a minute; see
// Inspector.DeleteArchivedOfType).
//
// For the timeout case the handler gets a deadline a little before the
// task's own (sensitiveMargin): Asynq fails a task that reaches its deadline
// with the bare context error and archives it on the last attempt, whatever
// the handler then returns. Returning first lets ErrDiscard reach Asynq.
func (s *Server) HandleSensitive(typ string, h HandlerFunc) { s.handle(typ, h, true) }

func (s *Server) handle(typ string, h HandlerFunc, sensitive bool) {
	s.mux.HandleFunc(typ, func(ctx context.Context, t *asynq.Task) (err error) {
		ctx, span := s.startJob(ctx, typ, t.Headers()[telemetry.TraceparentHeader])
		start := time.Now()
		defer func() {
			telemetry.EndSpan(span, err)
			if err == nil {
				// One line per completed job, no payload, after the span has ended
				// (callers that wait on the handler then find the span). The ctx
				// logger carries job_id (the task id) and, under Servers, queue;
				// Correlated adds trace_id and span_id. The task headers carry no
				// event id, so there is none to log.
				logging.Correlated(ctx).Info("job completed", "type", typ, "duration_ms", time.Since(start).Milliseconds())
			}
		}()
		call := func(ctx context.Context) (err error) {
			defer func() {
				if r := recover(); r != nil {
					s.panics.Add(1)
					logging.Correlated(ctx).Error("asynqx: handler panic", "type", typ, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
					err = panicError(r)
				}
			}()
			return h(ctx, t)
		}
		if !sensitive {
			return call(ctx)
		}
		return runSensitive(ctx, call)
	})
}

// sensitiveMargin is how long before the task's deadline a sensitive handler
// is stopped: a tenth of the time left, at most a second.
func sensitiveMargin(left time.Duration) time.Duration {
	return min(time.Second, left/10)
}

// runSensitive runs call under a deadline sensitiveMargin before ctx's, and
// turns a failed last attempt into ErrDiscard (see HandleSensitive).
func runSensitive(ctx context.Context, call func(context.Context) error) error {
	inner, cancel := context.WithCancel(ctx)
	if dl, ok := ctx.Deadline(); ok {
		cancel()
		inner, cancel = context.WithDeadline(ctx, dl.Add(-sensitiveMargin(time.Until(dl))))
	}
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- call(inner) }()
	var err error
	select {
	case err = <-done:
	case <-inner.Done():
		// select picks at random when both are ready: a handler that has
		// already returned (a sent mail) must not be recorded as a timeout.
		select {
		case err = <-done:
		default:
			// The handler did not return in time. Its context is cancelled
			// when this returns; Asynq would leave it running the same way.
			err = fmt.Errorf("asynqx: handler did not return before the task deadline: %w", inner.Err())
		}
	}
	if err == nil || errors.Is(err, ErrDiscard) {
		return err
	}
	meta, ok := MetaFrom(ctx)
	if errors.Is(err, asynq.SkipRetry) || (ok && meta.Retried >= meta.MaxRetry) {
		return fmt.Errorf("%w: %w", ErrDiscard, err)
	}
	return err
}

// startJob opens the attempt's span and attaches the job_id logger.
func (s *Server) startJob(ctx context.Context, typ, traceparent string) (context.Context, trace.Span) {
	meta, _ := MetaFrom(ctx) // zero value outside Asynq: empty id and queue
	ctx = logging.WithContext(ctx, logging.WithJobID(s.log, meta.ID))
	return telemetry.StartJob(ctx, traceparent, meta.Queue, typ, meta.ID)
}

// Start begins processing in the background. Pair it with Shutdown; most
// callers want Run.
func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return errors.New("asynqx: server already started")
	}
	if err := s.srv.Start(s.mux); err != nil {
		return fmt.Errorf("asynqx: start server: %w", err)
	}
	s.started = true
	return nil
}

// Shutdown stops pulling new tasks and waits up to ShutdownTimeout for
// in-flight handlers, then returns unfinished tasks to the queue. It blocks
// until done and is safe to call once after Start.
func (s *Server) Shutdown() {
	s.mu.Lock()
	started := s.started
	s.started = false
	s.mu.Unlock()
	if started {
		s.srv.Shutdown()
	}
}

// Run starts the server, blocks until ctx is cancelled, then drains as
// Shutdown does. It returns nil after a clean drain.
func (s *Server) Run(ctx context.Context) error {
	if err := s.Start(); err != nil {
		return err
	}
	<-ctx.Done()
	s.Shutdown()
	return nil
}

// PanicCount is the number of handler panics recovered so far. A panic is also
// an ordinary failure (retry, then OnExhausted).
func (s *Server) PanicCount() int64 { return s.panics.Load() }

// ExhaustedCount is the number of tasks passed to OnExhausted so far.
func (s *Server) ExhaustedCount() int64 { return s.exhausted.Load() }

// onError is Asynq's error handler: called after every failed attempt. It
// detects the final one and invokes OnExhausted.
func (s *Server) onError(ctx context.Context, t *asynq.Task, err error) {
	discard := errors.Is(err, ErrDiscard)
	if errors.Is(err, asynq.RevokeTask) && !discard {
		return // deliberate discard, not a failure to park
	}
	meta, ok := MetaFrom(ctx)
	if !ok {
		return
	}
	if !discard && !errors.Is(err, asynq.SkipRetry) && meta.Retried < meta.MaxRetry {
		return // a retry is still scheduled
	}
	s.exhausted.Add(1)
	s.log.Warn("asynqx: task exhausted retries", "id", meta.ID, "type", t.Type(), "queue", meta.Queue, "err", err)
	if s.cfg.OnExhausted == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("asynqx: OnExhausted panicked", "id", meta.ID, "panic", fmt.Sprint(r))
		}
	}()
	s.cfg.OnExhausted(ctx, FailedTask{
		ID: meta.ID, Type: t.Type(), Queue: meta.Queue, Payload: t.Payload(),
		Retried: meta.Retried, MaxRetry: meta.MaxRetry, Err: err,
	})
}

// slogAdapter lets Asynq log through slog.
type slogAdapter struct{ l *slog.Logger }

func (a slogAdapter) Debug(args ...any) { a.l.Debug(fmt.Sprint(args...)) }
func (a slogAdapter) Info(args ...any)  { a.l.Info(fmt.Sprint(args...)) }
func (a slogAdapter) Warn(args ...any)  { a.l.Warn(fmt.Sprint(args...)) }
func (a slogAdapter) Error(args ...any) { a.l.Error(fmt.Sprint(args...)) }

// Fatal logs at error level. Asynq's own default logger exits the process
// here; a library must not.
func (a slogAdapter) Fatal(args ...any) { a.l.Error(fmt.Sprint(args...)) }

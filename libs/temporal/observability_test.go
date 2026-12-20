package temporal

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

func okWorkflow(ctx workflow.Context) error { return nil }

func failingWorkflow(ctx workflow.Context) error {
	return temporal.NewNonRetryableApplicationError("boom", "Boom", errors.New("boom"))
}

func runWorkflow(t *testing.T, wf any, ints ...worker.Options) error {
	t.Helper()
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	if len(ints) > 0 {
		env.SetWorkerOptions(ints[0])
	}
	env.ExecuteWorkflow(wf)
	return env.GetWorkflowError()
}

func newMetrics(t *testing.T) *telemetry.Metrics {
	t.Helper()
	m, err := telemetry.NewMetrics(telemetry.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func workerOpts(t *testing.T, o Observability) worker.Options {
	t.Helper()
	Observe(o)
	t.Cleanup(func() { Observe(Observability{}) })
	ints, err := interceptors()
	if err != nil {
		t.Fatal(err)
	}
	// A client's interceptors that also implement the worker side apply to
	// workers built on it; the test environment takes them as worker options.
	var opts worker.Options
	for _, i := range ints {
		wi, ok := i.(interceptor.WorkerInterceptor)
		if !ok {
			t.Fatalf("%T is not a worker interceptor", i)
		}
		opts.Interceptors = append(opts.Interceptors, wi)
	}
	return opts
}

func TestWorkflowMetrics_CountStartedCompletedFailed(t *testing.T) {
	m := newMetrics(t)
	opts := workerOpts(t, Observability{Metrics: m})

	if err := runWorkflow(t, okWorkflow, opts); err != nil {
		t.Fatalf("ok workflow: %v", err)
	}
	if err := runWorkflow(t, failingWorkflow, opts); err == nil {
		t.Fatal("failing workflow returned no error")
	}
	if err := runWorkflow(t, okWorkflow, opts); err != nil {
		t.Fatalf("ok workflow: %v", err)
	}

	for name, want := range map[string]float64{"started": 3, "completed": 2, "failed": 1} {
		var got float64
		switch name {
		case "started":
			got = testutil.ToFloat64(m.WorkflowStartedTotal)
		case "completed":
			got = testutil.ToFloat64(m.WorkflowCompletedTotal)
		case "failed":
			got = testutil.ToFloat64(m.WorkflowFailedTotal)
		}
		if got != want {
			t.Errorf("workflow_%s_total = %v, want %v", name, got, want)
		}
	}
}

func TestObserve_ZeroValueAddsNoInterceptors(t *testing.T) {
	Observe(Observability{})
	ints, err := interceptors()
	if err != nil || len(ints) != 0 {
		t.Fatalf("interceptors = %d, %v; want none (disabled means zero overhead)", len(ints), err)
	}
}

func TestTracing_WorkflowRunProducesSpans(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp, err := telemetry.SetupWithExporter(telemetry.Config{Enabled: true, ServiceName: "test", SampleRatio: 1}, exp)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	opts := workerOpts(t, Observability{Tracing: true})
	if err := runWorkflow(t, okWorkflow, opts); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	if err := tp.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, s := range exp.GetSpans() {
		names = append(names, s.Name)
	}
	if !strings.Contains(strings.Join(names, ","), "RunWorkflow") {
		t.Errorf("no RunWorkflow span among %v", names)
	}
}

// rejectingWorkflow ends the way every request-driven flow does when its database
// step refuses the request: an activity returns eventflow.Fail of a 4xx, which
// reaches the workflow as an ActivityError around a RequestRejected error.
func rejectingWorkflow(ctx workflow.Context) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return workflow.ExecuteActivity(ctx, "reject").Get(ctx, nil)
}

func rejectActivity(context.Context) error {
	return eventflow.Fail(apperrors.New(409, "already_enrolled", "already enrolled"))
}

// A rejected request is the system working: it must not feed workflow_failed_total
// (and so the WorkflowFailures alert), but it is counted on its own series.
func TestWorkflowMetrics_RejectedRequestIsNotAFailure(t *testing.T) {
	m := newMetrics(t)
	opts := workerOpts(t, Observability{Metrics: m})

	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.SetWorkerOptions(opts)
	env.RegisterActivityWithOptions(rejectActivity, activity.RegisterOptions{Name: "reject"})
	env.ExecuteWorkflow(rejectingWorkflow)
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("the workflow did not end in an error")
	}
	var ae *apperrors.AppError
	if !errors.As(eventflow.Decode(err), &ae) || ae.HTTPStatus != 409 || ae.Code != "already_enrolled" {
		t.Fatalf("Decode(%v) = %v, want the 409 already_enrolled rejection back", err, eventflow.Decode(err))
	}

	// A real failure alongside it still counts as one.
	if err := runWorkflow(t, failingWorkflow, opts); err == nil {
		t.Fatal("failing workflow returned no error")
	}

	for name, c := range map[string]struct {
		got, want float64
	}{
		"started":   {testutil.ToFloat64(m.WorkflowStartedTotal), 2},
		"completed": {testutil.ToFloat64(m.WorkflowCompletedTotal), 0},
		"failed":    {testutil.ToFloat64(m.WorkflowFailedTotal), 1},
		"rejected":  {testutil.ToFloat64(m.WorkflowRejectedTotal), 1},
	} {
		if c.got != c.want {
			t.Errorf("workflow_%s_total = %v, want %v", name, c.got, c.want)
		}
	}
}

// flakyActivity fails its first two attempts.
func flakyActivity(ctx context.Context) error {
	if activity.GetInfo(ctx).Attempt < 3 {
		return errors.New("transient")
	}
	return nil
}

func retryingWorkflow(ctx workflow.Context) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Second,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Millisecond, MaximumAttempts: 5},
	})
	if err := workflow.ExecuteActivity(ctx, "flaky").Get(ctx, nil); err != nil {
		return err
	}
	return workflow.ExecuteActivity(ctx, "steady").Get(ctx, nil)
}

// Every attempt after the first is counted, per activity type, so a step that
// keeps retrying feeds the ActivityRetrying alert; a first attempt is not.
func TestActivityMetrics_CountRetries(t *testing.T) {
	m := newMetrics(t)
	opts := workerOpts(t, Observability{Metrics: m})

	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.SetWorkerOptions(opts)
	env.RegisterActivityWithOptions(flakyActivity, activity.RegisterOptions{Name: "flaky"})
	env.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "steady"})
	env.ExecuteWorkflow(retryingWorkflow)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	if got := testutil.ToFloat64(m.ActivityRetriesTotal.WithLabelValues("flaky")); got != 2 {
		t.Errorf("activity_retries_total{activity=flaky} = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.ActivityRetriesTotal.WithLabelValues("steady")); got != 0 {
		t.Errorf("activity_retries_total{activity=steady} = %v, want 0", got)
	}
}

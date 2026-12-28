package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	notificationjobs "github.com/AmeerHussainEmumba/SmartCourse/core/notification/jobs"
	deliverysvc "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

func TestDeliveryTaskID_SameWithinABucketNewAfterIt(t *testing.T) {
	const taskIDBucket = 5 * time.Minute
	payload := []byte(`{"delivery_id":"11111111-1111-1111-1111-111111111111"}`)
	start := time.Unix(1_700_000_100, 0) // inside a bucket
	same := deliveryTaskID("notification:deliver", payload, start.Add(time.Minute), taskIDBucket)
	if deliveryTaskID("notification:deliver", payload, start, taskIDBucket) != same {
		t.Error("two enqueues in one bucket must share a task ID so the second is a duplicate")
	}
	if deliveryTaskID("notification:deliver", payload, start.Add(taskIDBucket), taskIDBucket) == same {
		t.Error("the next bucket must get a new task ID so a row whose task was archived can be enqueued again")
	}
	other := []byte(`{"delivery_id":"22222222-2222-2222-2222-222222222222"}`)
	if deliveryTaskID("notification:deliver", other, start, taskIDBucket) == deliveryTaskID("notification:deliver", payload, start, taskIDBucket) {
		t.Error("different deliveries must never share a task ID")
	}
}

func testServers(t *testing.T) *asynqx.Servers {
	t.Helper()
	cfg := &config.Config{Asynq: config.AsynqConfig{
		CriticalConcurrency: 2, DefaultConcurrency: 1, LowConcurrency: 1,
		BackoffBase: time.Second, BackoffMax: time.Second, ShutdownTimeout: time.Second,
	}}
	servers, scheduler, err := buildAsynq(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(scheduler.Shutdown)
	return servers
}

// The delivery task belongs on the critical queue (RFC §6.7): registering it
// again there reports the queue it already holds, so this fails if it was put
// on another queue.
func TestBuildAsynq_QueuesAreTheNotificationNamespace(t *testing.T) {
	servers := testServers(t)
	want := []string{"notification:critical", "notification:default", "notification:low"}
	if got := servers.Queues(); !reflect.DeepEqual(got, want) {
		t.Fatalf("queues = %v, want %v", got, want)
	}
	if servers.Namespace() != "notification" {
		t.Errorf("namespace = %q, want notification", servers.Namespace())
	}
}

func TestRegisterDelivery_RegistersOnTheCriticalQueue(t *testing.T) {
	servers := testServers(t)
	ok, err := registerDelivery(slog.New(slog.NewTextHandler(io.Discard, nil)), servers, deliverysvc.NewService(nil, nil), true)
	if err != nil || !ok {
		t.Fatalf("registerDelivery = %v, %v", ok, err)
	}
	err = servers.Register(deliverysvc.TaskType, asynqx.QueueCritical, func(context.Context, []byte) error { return nil })
	if err == nil || !strings.Contains(err.Error(), `on queue "critical"`) {
		t.Fatalf("delivery task is not registered on the critical queue: %v", err)
	}
}

// With no provider nothing is registered and the log says deliveries stay pending.
func TestRegisterDelivery_NoProviderRegistersNothingAndWarns(t *testing.T) {
	servers := testServers(t)
	var buf bytes.Buffer
	ok, err := registerDelivery(slog.New(slog.NewTextHandler(&buf, nil)), servers, nil, false)
	if err != nil || ok {
		t.Fatalf("registerDelivery = %v, %v; want false, nil", ok, err)
	}
	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "stay pending") {
		t.Fatalf("no warning that deliveries stay pending: %q", buf.String())
	}
	// The task type is still free: nothing was registered.
	if err := servers.Register(deliverysvc.TaskType, asynqx.QueueCritical, func(context.Context, []byte) error { return nil }); err != nil {
		t.Fatalf("a delivery task was registered without a provider: %v", err)
	}
}

func TestNewProvider_NilWithoutSMTPHost(t *testing.T) {
	if p := newProvider(slog.New(slog.NewTextHandler(io.Discard, nil)), &config.Config{}); p != nil {
		t.Fatalf("provider built without SMTP_HOST: %v", p)
	}
}

func TestBuildJobs_SchedulesTheDeliveryPrune(t *testing.T) {
	js, err := notificationjobs.Build(&config.Config{Jobs: config.JobsConfig{PruneInterval: time.Hour}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(js) != 1 || js[0].Name != notificationjobs.TypePruneDeliveries {
		t.Fatalf("jobs = %+v, want exactly the delivery prune", js)
	}
	if _, err := notificationjobs.Build(&config.Config{Jobs: config.JobsConfig{PruneInterval: 7 * time.Minute}}, nil); err == nil {
		t.Error("an interval with no cron tick was accepted")
	}
}

// A config built without NOTIFICATION_REQUEUE_AFTER has a zero bucket; the ID
// must still be derived (5-minute default), not panic on a division by zero.
func TestDeliveryTaskID_ZeroBucketUsesTheDefault(t *testing.T) {
	payload := []byte(`{"delivery_id":"11111111-1111-1111-1111-111111111111"}`)
	now := time.Unix(1_700_000_100, 0)
	if got, want := deliveryTaskID("notification:deliver", payload, now, 0), deliveryTaskID("notification:deliver", payload, now, defaultRequeueAfter); got != want {
		t.Errorf("zero bucket ID %q, want the default bucket's %q", got, want)
	}
}

// NOTIFICATION_REQUEUE_AFTER is the delivery lease too, never below one
// delivery attempt plus its margin.
func TestNewDeliveryService_LeaseFollowsRequeueAfterAboveTheFloor(t *testing.T) {
	for _, c := range []struct{ requeue, want time.Duration }{
		{0, defaultRequeueAfter},
		{20 * time.Second, minDeliveryLease},
		{10 * time.Minute, 10 * time.Minute},
	} {
		cfg := &config.Config{}
		cfg.Jobs.NotificationRequeueAfter = c.requeue
		if got := newDeliveryService(nil, nil, cfg).Lease(); got != c.want {
			t.Errorf("requeue %v: lease %v, want %v", c.requeue, got, c.want)
		}
	}
	if minDeliveryLease <= deliveryTimeout {
		t.Fatalf("the lease floor %v must exceed the task timeout %v", minDeliveryLease, deliveryTimeout)
	}
}

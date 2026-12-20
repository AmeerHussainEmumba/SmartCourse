package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
)

// What this file checks: ensureSchedule creates the stats schedule, or
// rewrites an existing one's spec, action and policies (keeping what it does
// not own), and keepSchedule retries until the schedule is in place or the
// worker stops. The Temporal client is a fake that embeds the interfaces and
// implements only what the code calls.

type fakeScheduleClient struct {
	temporalclient.ScheduleClient
	mu        sync.Mutex
	createErr []error // returned by successive Create calls; the last repeats
	creates   []temporalclient.ScheduleOptions
	handle    *fakeScheduleHandle
	gotID     string
}

func (f *fakeScheduleClient) Create(_ context.Context, o temporalclient.ScheduleOptions) (temporalclient.ScheduleHandle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates = append(f.creates, o)
	err := f.createErr[min(len(f.creates), len(f.createErr))-1]
	return nil, err
}

func (f *fakeScheduleClient) GetHandle(_ context.Context, id string) temporalclient.ScheduleHandle {
	f.gotID = id
	return f.handle
}

func (f *fakeScheduleClient) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.creates)
}

type fakeScheduleHandle struct {
	temporalclient.ScheduleHandle
	existing  temporalclient.Schedule
	updated   *temporalclient.ScheduleUpdate
	updateErr error
}

func (h *fakeScheduleHandle) Update(_ context.Context, o temporalclient.ScheduleUpdateOptions) error {
	if h.updateErr != nil {
		return h.updateErr
	}
	u, err := o.DoUpdate(temporalclient.ScheduleUpdateInput{Description: temporalclient.ScheduleDescription{Schedule: h.existing}})
	h.updated = u
	return err
}

type fakeScheduleTemporal struct {
	temporalclient.Client
	sc *fakeScheduleClient
}

func (f fakeScheduleTemporal) ScheduleClient() temporalclient.ScheduleClient { return f.sc }

func TestEnsureSchedule_CreatesTheSchedule(t *testing.T) {
	sc := &fakeScheduleClient{createErr: []error{nil}}
	if err := ensureSchedule(context.Background(), fakeScheduleTemporal{sc: sc}, "course-q"); err != nil {
		t.Fatal(err)
	}
	if len(sc.creates) != 1 || sc.creates[0].ID != statsflow.ScheduleID || sc.gotID != "" {
		t.Fatalf("creates = %+v, handle fetched for %q", sc.creates, sc.gotID)
	}
}

func TestEnsureSchedule_ACreateErrorOtherThanExistsIsReturned(t *testing.T) {
	boom := errors.New("unavailable")
	sc := &fakeScheduleClient{createErr: []error{boom}}
	if err := ensureSchedule(context.Background(), fakeScheduleTemporal{sc: sc}, "q"); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if sc.gotID != "" {
		t.Fatal("an existing schedule is only updated when Create says it exists")
	}
}

// An existing schedule gets the current spec, action, overlap and catch-up
// window; a policy field the code does not own (pause on failure) is kept.
func TestEnsureSchedule_AnExistingScheduleIsRewrittenToTheCurrentOptions(t *testing.T) {
	old := temporalclient.Schedule{
		Spec:   &temporalclient.ScheduleSpec{CronExpressions: []string{"0 0 * * *"}, TimeZoneName: "UTC"},
		Action: &temporalclient.ScheduleWorkflowAction{ID: "old", TaskQueue: "old-q"},
		Policy: &temporalclient.SchedulePolicies{Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL, PauseOnFailure: true},
	}
	h := &fakeScheduleHandle{existing: old}
	sc := &fakeScheduleClient{createErr: []error{temporal.ErrScheduleAlreadyRunning}, handle: h}
	if err := ensureSchedule(context.Background(), fakeScheduleTemporal{sc: sc}, "new-q"); err != nil {
		t.Fatal(err)
	}
	if sc.gotID != statsflow.ScheduleID || h.updated == nil {
		t.Fatalf("handle %q, update %+v", sc.gotID, h.updated)
	}
	got := h.updated.Schedule
	want := scheduleOptions("new-q")
	if got.Spec.CronExpressions[0] != statsflow.ScheduleCron || got.Spec.TimeZoneName != statsflow.ScheduleZone {
		t.Fatalf("spec = %+v", got.Spec)
	}
	if a := got.Action.(*temporalclient.ScheduleWorkflowAction); a.TaskQueue != "new-q" || a.WorkflowRunTimeout != StatsRunTimeout {
		t.Fatalf("action = %+v", a)
	}
	if got.Policy.Overlap != want.Overlap || got.Policy.CatchupWindow != time.Hour || !got.Policy.PauseOnFailure {
		t.Fatalf("policy = %+v", got.Policy)
	}
}

func TestEnsureSchedule_AnExistingScheduleWithoutPoliciesGetsThem(t *testing.T) {
	h := &fakeScheduleHandle{existing: temporalclient.Schedule{}}
	sc := &fakeScheduleClient{createErr: []error{temporal.ErrScheduleAlreadyRunning}, handle: h}
	if err := ensureSchedule(context.Background(), fakeScheduleTemporal{sc: sc}, "q"); err != nil {
		t.Fatal(err)
	}
	if p := h.updated.Schedule.Policy; p == nil || p.Overlap != enumspb.SCHEDULE_OVERLAP_POLICY_SKIP {
		t.Fatalf("policy = %+v", p)
	}
}

func TestEnsureSchedule_AnUpdateErrorIsReturned(t *testing.T) {
	boom := errors.New("update refused")
	sc := &fakeScheduleClient{createErr: []error{temporal.ErrScheduleAlreadyRunning}, handle: &fakeScheduleHandle{updateErr: boom}}
	if err := ensureSchedule(context.Background(), fakeScheduleTemporal{sc: sc}, "q"); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
}

// keepSchedule retries a failing Create (backoff starts at one second) and
// stops once it succeeds.
func TestKeepSchedule_RetriesUntilTheScheduleIsCreated(t *testing.T) {
	sc := &fakeScheduleClient{createErr: []error{errors.New("namespace not ready"), nil}}
	done := make(chan struct{})
	go func() {
		keepSchedule(context.Background(), fakeScheduleTemporal{sc: sc}, "q", slog.New(slog.NewTextHandler(io.Discard, nil)))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("keepSchedule did not return after Create succeeded")
	}
	if sc.calls() != 2 {
		t.Fatalf("Create calls = %d, want 2", sc.calls())
	}
}

func TestKeepSchedule_StopsWhenTheWorkerStops(t *testing.T) {
	sc := &fakeScheduleClient{createErr: []error{errors.New("down")}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		keepSchedule(ctx, fakeScheduleTemporal{sc: sc}, "q", slog.New(slog.NewTextHandler(io.Discard, nil)))
		close(done)
	}()
	for sc.calls() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("keepSchedule kept retrying after ctx ended")
	}
}

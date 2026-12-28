package main

import (
	"sync/atomic"
	"testing"
	"time"
)

type slowStopper struct {
	d       time.Duration
	stopped *atomic.Int32
}

func (s slowStopper) Stop() { time.Sleep(s.d); s.stopped.Add(1) }

// The four workers drain at the same time: the total is one drain, not four.
func TestStopAll_StopsWorkersInParallel(t *testing.T) {
	var n atomic.Int32
	w := slowStopper{d: 200 * time.Millisecond, stopped: &n}
	start := time.Now()
	stopAll(w, w, w, w)
	if got := n.Load(); got != 4 {
		t.Fatalf("stopped %d workers, want 4", got)
	}
	if d := time.Since(start); d > 600*time.Millisecond {
		t.Fatalf("stopAll took %v: the workers were stopped one after another", d)
	}
}

// Every worker waits for its running activities, within the shutdown budget.
func TestWorkerOptions_SetStopTimeout(t *testing.T) {
	o := workerOptions(16)
	if o.WorkerStopTimeout != 20*time.Second || o.MaxConcurrentActivityExecutionSize != 16 {
		t.Fatalf("worker options = %+v", o)
	}
	if o.WorkerStopTimeout >= 25*time.Second {
		t.Fatal("the stop timeout must fit libs/runtime's 25 s shutdown budget")
	}
}

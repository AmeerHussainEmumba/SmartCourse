package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// errExhausted ends a flow early: its pool of prepared work (enrollments,
// lessons) ran out. It is not counted as a failure.
var errExhausted = errors.New("pool exhausted")

// flow is one measured scenario: an optional setup, then one iteration per
// arrival, at the rate of each stage in turn (open model: arrivals do not wait
// for earlier operations, so a slow system shows up as latency, errors and
// drops instead of a quietly lower request rate).
type flow struct {
	name    string
	primary string // the metric the knee rule looks at
	api     string // the synchronous API metric of the flow
	e2e     string // the end-to-end metric (equal to api for synchronous flows)
	stages  []int  // target operations per minute
	setup   func(ctx context.Context, total int) error
	iter    func(ctx context.Context, op *op) error

	states []*stageState // one per stage run, for the late mail probes
}

// refreshProbes adds the mail-probe metrics and retry counts that arrived after
// each stage's snapshot (the probes finish in the background).
func (f *flow) refreshProbes(results []stageResult) {
	for i := range results {
		if i >= len(f.states) {
			break
		}
		st := f.states[i]
		st.mu.Lock()
		for m, ds := range st.samples {
			if strings.HasSuffix(m, "_mail") || strings.HasSuffix(m, ".mail") {
				results[i].Metrics[m] = summarize(ds)
			}
		}
		results[i].Retries = copyMap(st.retries)
		st.mu.Unlock()
	}
}

// op is one iteration: it records its sub-metrics into its stage.
type op struct {
	st    *stageState
	start time.Time
}

func (o *op) observe(metric string, d time.Duration) { o.st.observe(metric, d) }

// since records the time from the operation's start.
func (o *op) since(metric string) time.Duration {
	d := time.Since(o.start)
	o.st.observe(metric, d)
	return d
}

func (o *op) retry(class string) {
	o.st.mu.Lock()
	o.st.retries[class]++
	o.st.mu.Unlock()
}

type stageState struct {
	mu                       sync.Mutex
	started, ok, failed, drp int
	errors, retries          map[string]int
	samples                  map[string][]time.Duration
	start, lastEnd           time.Time
	wg                       sync.WaitGroup
}

func newStageState() *stageState {
	return &stageState{errors: map[string]int{}, retries: map[string]int{}, samples: map[string][]time.Duration{}}
}

func (s *stageState) observe(metric string, d time.Duration) {
	s.mu.Lock()
	s.samples[metric] = append(s.samples[metric], d)
	s.mu.Unlock()
}

func (s *stageState) snapshot(i, target int, dur time.Duration) stageResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := stageResult{
		Stage: i + 1, StartedAt: s.start, TargetPerMin: target, DurationS: dur.Seconds(),
		Started: s.started, OK: s.ok, Failed: s.failed, Dropped: s.drp,
		Unfinished: s.started - s.ok - s.failed,
		Errors:     copyMap(s.errors), Retries: copyMap(s.retries),
		Metrics: map[string]pcts{},
	}
	wall := dur
	if w := s.lastEnd.Sub(s.start); w > wall {
		wall = w
	}
	r.WallS = wall.Seconds()
	r.AchievedPerMin = float64(s.ok) / wall.Minutes()
	if done := s.ok + s.failed + r.Unfinished; done > 0 {
		r.ErrPct = 100 * float64(s.failed+r.Unfinished) / float64(done)
	}
	for m, ds := range s.samples {
		r.Metrics[m] = summarize(ds)
	}
	return r
}

func copyMap(m map[string]int) map[string]int {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]int, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// probes runs the sampled mail probes in the background, bounded, so they never
// hold up the arrivals.
type probes struct {
	sample float64
	sem    chan struct{}
	wg     sync.WaitGroup
}

func newProbes(sample float64, max int) *probes {
	return &probes{sample: sample, sem: make(chan struct{}, max)}
}

// maybe runs fn for a sampled share of operations, when a slot is free.
func (p *probes) maybe(fn func()) {
	if p == nil || p.sample <= 0 || rand.Float64() >= p.sample {
		return
	}
	select {
	case p.sem <- struct{}{}:
	default:
		return
	}
	p.wg.Add(1)
	go func() {
		defer func() { <-p.sem; p.wg.Done() }()
		fn()
	}()
}

type runOpts struct {
	stageDur    time.Duration
	drain       time.Duration
	maxInflight int
	opTimeout   time.Duration
	stopErrPct  float64
}

// run drives one flow through its stages and returns one result per stage run.
// A stage that breaks badly (errors or drops above stopErrPct percent) is the
// last one: the next would only pile more work on a saturated stack.
func (f *flow) run(ctx context.Context, o runOpts, log io.Writer) []stageResult {
	var results []stageResult
	var inflight atomic.Int64
	exhausted := atomic.Bool{}
	for i, rate := range f.stages {
		if ctx.Err() != nil || exhausted.Load() {
			break
		}
		st := newStageState()
		f.states = append(f.states, st)
		interval := time.Duration(float64(time.Minute) / float64(rate))
		st.start = time.Now()
		next := st.start
		for time.Since(st.start) < o.stageDur && ctx.Err() == nil && !exhausted.Load() {
			if inflight.Load() >= int64(o.maxInflight) {
				st.mu.Lock()
				st.drp++
				st.mu.Unlock()
			} else {
				inflight.Add(1)
				st.mu.Lock()
				st.started++
				st.mu.Unlock()
				st.wg.Add(1)
				go func() {
					defer st.wg.Done()
					defer inflight.Add(-1)
					octx, cancel := context.WithTimeout(ctx, o.opTimeout)
					defer cancel()
					err := f.iter(octx, &op{st: st, start: time.Now()})
					end := time.Now()
					st.mu.Lock()
					defer st.mu.Unlock()
					switch {
					case errors.Is(err, errExhausted):
						st.started--
						exhausted.Store(true)
						return
					case err == nil:
						st.ok++
					default:
						st.failed++
						st.errors[errClass(err)]++
					}
					if end.After(st.lastEnd) {
						st.lastEnd = end
					}
				}()
			}
			next = next.Add(interval)
			if d := time.Until(next); d > 0 {
				_ = sleepCtx(ctx, d)
			}
		}
		// Drain: let this stage's operations finish before the next stage starts,
		// so each stage's numbers are its own.
		done := make(chan struct{})
		go func() { st.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(o.drain):
		case <-ctx.Done():
		}
		elapsed := time.Since(st.start).Seconds()
		if exhausted.Load() {
			elapsed = minF(elapsed, o.stageDur.Seconds())
		}
		dur := o.stageDur
		if exhausted.Load() {
			dur = time.Duration(elapsed * float64(time.Second))
		}
		r := st.snapshot(i, rate, dur)
		results = append(results, r)
		pm := r.Metrics[f.primary]
		_, _ = fmt.Fprintf(log, "  %s [%s] stage %d: target %d/min, served %.0f/min, ok %d, failed %d, dropped %d, unfinished %d, %s p50 %.0f p95 %.0f p99 %.0f ms %v\n",
			st.start.Format("15:04:05"), f.name, i+1, rate, r.AchievedPerMin, r.OK, r.Failed, r.Dropped, r.Unfinished, f.primary, pm.P50, pm.P95, pm.P99, r.Errors)
		if exhausted.Load() {
			_, _ = fmt.Fprintf(log, "  [%s] prepared work exhausted; stopping\n", f.name)
			break
		}
		if r.Started > 0 && (r.ErrPct > o.stopErrPct || 100*float64(r.Dropped)/float64(r.Started+r.Dropped) > o.stopErrPct) {
			_, _ = fmt.Fprintf(log, "  [%s] stage %d is saturated; not running higher stages\n", f.name, i+1)
			// Let the stragglers finish so the next flow starts on a quiet stack.
			waitTimeout(&st.wg, o.opTimeout)
			break
		}
	}
	return results
}

func waitTimeout(wg *sync.WaitGroup, d time.Duration) {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
	}
}

func minF(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

// total is how many operations the stages ask for at most (for sizing pools).
func (f *flow) total(stageDur time.Duration) int {
	n := 0.0
	for _, r := range f.stages {
		n += float64(r) * stageDur.Minutes()
	}
	return int(n*1.05) + 10
}

// parallel runs fn(i) for i in [0, n) with at most c at once and returns the
// first error.
func parallel(ctx context.Context, n, c int, fn func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sem := make(chan struct{}, c)
	var wg sync.WaitGroup
	var once sync.Once
	var first error
	for i := 0; i < n; i++ {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(i int) {
			defer func() { <-sem; wg.Done() }()
			if err := fn(ctx, i); err != nil {
				once.Do(func() { first = err; cancel() })
			}
		}(i)
	}
	wg.Wait()
	return first
}

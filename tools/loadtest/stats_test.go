package main

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

func TestSummarizeNearestRank(t *testing.T) {
	var ds []time.Duration
	for i := 1; i <= 100; i++ {
		ds = append(ds, time.Duration(i)*time.Millisecond)
	}
	p := summarize(ds)
	if p.N != 100 || p.P50 != 50 || p.P95 != 95 || p.P99 != 99 || p.Max != 100 {
		t.Fatalf("got %+v", p)
	}
	if summarize(nil).N != 0 {
		t.Fatal("empty input must give an empty summary")
	}
}

func stage(target int, served, errPct, p95 float64, dropped int) stageResult {
	return stageResult{TargetPerMin: target, Started: 100, AchievedPerMin: served, ErrPct: errPct, Dropped: dropped,
		Metrics: map[string]pcts{"x": {N: 100, P95: p95}}}
}

func TestVerdictFindsKnee(t *testing.T) {
	cases := []struct {
		name    string
		stages  []stageResult
		sust    int // 0: none
		kneeAt  int // 0: none
		kneeWhy string
	}{
		{"all pass", []stageResult{stage(60, 60, 0, 100, 0), stage(120, 119, 0, 150, 0)}, 120, 0, ""},
		{"latency", []stageResult{stage(60, 60, 0, 100, 0), stage(120, 120, 0, 400, 0)}, 60, 2, "p95 above the latency limit"},
		{"errors", []stageResult{stage(60, 60, 0, 100, 0), stage(120, 120, 2, 100, 0)}, 60, 2, "errors >= 1%"},
		{"served", []stageResult{stage(60, 60, 0, 100, 0), stage(120, 90, 0, 100, 0)}, 60, 2, "served < 90% of target rate"},
		{"drops", []stageResult{stage(60, 60, 0, 100, 0), stage(120, 120, 0, 100, 3)}, 60, 2, "in-flight cap reached (requests dropped)"},
		{"first fails", []stageResult{stage(60, 60, 5, 100, 0)}, 0, 1, "errors >= 1%"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for i := range tc.stages {
				tc.stages[i].Stage = i + 1
			}
			s, k := verdict(tc.stages, "x")
			if (s == nil) != (tc.sust == 0) || (s != nil && s.TargetPerMin != tc.sust) {
				t.Fatalf("sustainable = %+v, want %d", s, tc.sust)
			}
			if (k == nil) != (tc.kneeAt == 0) || (k != nil && (k.Stage != tc.kneeAt || k.Why != tc.kneeWhy)) {
				t.Fatalf("knee = %+v, want stage %d %q", k, tc.kneeAt, tc.kneeWhy)
			}
		})
	}
}

func TestRunOpenModelRateAndExhaustion(t *testing.T) {
	var n atomic.Int64
	f := &flow{name: "t", primary: "m", stages: []int{600, 1200}, iter: func(ctx context.Context, o *op) error {
		if n.Add(1) > 25 {
			return errExhausted
		}
		o.observe("m", time.Millisecond)
		return nil
	}}
	res := f.run(context.Background(), runOpts{stageDur: time.Second, drain: time.Second, maxInflight: 100, opTimeout: time.Second, stopErrPct: 10}, io.Discard)
	if len(res) == 0 || res[0].OK < 8 || res[0].OK > 12 {
		t.Fatalf("stage 1 at 600/min for 1 s should run about 10 ops, got %+v", res)
	}
	total := 0
	for _, r := range res {
		total += r.OK
		if r.Failed != 0 {
			t.Fatalf("exhaustion must not count as a failure: %+v", r)
		}
	}
	if total != 25 {
		t.Fatalf("ran %d ops, want 25 then stop", total)
	}
}

func TestNextPairCoversEveryPairOnce(t *testing.T) {
	w := &world{}
	for i := 0; i < 7; i++ {
		w.students = append(w.students, &account{id: string(rune('a' + i))})
	}
	for i := 0; i < 3; i++ {
		w.courses = append(w.courses, &course{id: string(rune('A' + i))})
	}
	seen := map[string]bool{}
	for {
		s, c, ok := w.nextPair()
		if !ok {
			break
		}
		k := s.id + c.id
		if seen[k] {
			t.Fatalf("pair %s twice", k)
		}
		seen[k] = true
	}
	if len(seen) != 21 {
		t.Fatalf("got %d pairs, want 21", len(seen))
	}
}

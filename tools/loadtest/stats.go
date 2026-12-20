package main

import (
	"math"
	"sort"
	"time"
)

// pcts is a latency summary in milliseconds.
type pcts struct {
	N    int     `json:"n"`
	P50  float64 `json:"p50_ms"`
	P95  float64 `json:"p95_ms"`
	P99  float64 `json:"p99_ms"`
	Max  float64 `json:"max_ms"`
	Mean float64 `json:"mean_ms"`
}

// summarize returns nearest-rank percentiles of ds (not modified).
func summarize(ds []time.Duration) pcts {
	if len(ds) == 0 {
		return pcts{}
	}
	ms := make([]float64, len(ds))
	var sum float64
	for i, d := range ds {
		ms[i] = float64(d) / float64(time.Millisecond)
		sum += ms[i]
	}
	sort.Float64s(ms)
	return pcts{
		N:    len(ms),
		P50:  rank(ms, 0.50),
		P95:  rank(ms, 0.95),
		P99:  rank(ms, 0.99),
		Max:  ms[len(ms)-1],
		Mean: sum / float64(len(ms)),
	}
}

// rank is the nearest-rank percentile of sorted values: the smallest value
// with at least p of the samples at or below it.
func rank(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}

// stageResult is one stage of one flow.
type stageResult struct {
	Stage          int             `json:"stage"`
	StartedAt      time.Time       `json:"started_at"`
	TargetPerMin   int             `json:"target_ops_per_min"`
	DurationS      float64         `json:"duration_s"`
	Started        int             `json:"started"`
	OK             int             `json:"ok"`
	Failed         int             `json:"failed"`
	Dropped        int             `json:"dropped"`
	Unfinished     int             `json:"unfinished"`
	WallS          float64         `json:"wall_s"`
	AchievedPerMin float64         `json:"achieved_ok_ops_per_min"`
	ErrPct         float64         `json:"error_pct"`
	Errors         map[string]int  `json:"errors,omitempty"`
	Retries        map[string]int  `json:"retries,omitempty"`
	Metrics        map[string]pcts `json:"metrics"`
	Pass           bool            `json:"pass"`
	Why            string          `json:"why,omitempty"`
}

// verdict applies the knee rule to the stages of one flow, in order. A stage
// passes when fewer than 1% of its operations failed, none was dropped by the
// in-flight cap, the served rate is at least 90% of the target, and the
// primary metric's p95 stays within max(2 x the first stage's p95, first p95 +
// 250 ms). The sustainable rate is the highest stage of the unbroken passing run
// from the bottom; the knee is the first stage that fails.
func verdict(stages []stageResult, primary string) (sustainable *stageResult, knee *stageResult) {
	if len(stages) == 0 {
		return nil, nil
	}
	base := stages[0].Metrics[primary].P95
	limit := math.Max(2*base, base+250)
	for i := range stages {
		s := &stages[i]
		why := ""
		switch {
		case s.Started == 0:
			why = "no operations started"
		case s.ErrPct >= 1:
			why = "errors >= 1%"
		case s.Dropped > 0:
			why = "in-flight cap reached (requests dropped)"
		case s.Unfinished > 0:
			why = "operations still running after the drain"
		case s.AchievedPerMin < 0.9*float64(s.TargetPerMin):
			why = "served < 90% of target rate"
		case i > 0 && s.Metrics[primary].P95 > limit:
			why = "p95 above the latency limit"
		}
		s.Pass, s.Why = why == "", why
	}
	for i := range stages {
		if !stages[i].Pass {
			knee = &stages[i]
			break
		}
		sustainable = &stages[i]
	}
	return sustainable, knee
}

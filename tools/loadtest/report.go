package main

import (
	"fmt"
	"io"
	"sort"
	"strings"
)

func trio(p pcts) string {
	if p.N == 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f / %.0f / %.0f", p.P50, p.P95, p.P99)
}

func sortedKeys(m map[string]int) string {
	if len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%d", k, m[k])
	}
	return strings.Join(parts, " ")
}

// printReport writes Markdown tables: a summary per flow, then every stage.
func printReport(w io.Writer, r report) {
	p := func(format string, a ...any) { _, _ = fmt.Fprintf(w, format, a...) }
	p("\n## Summary (latencies in ms as p50 / p95 / p99; throughput in ops/min)\n\n")
	p("| Flow | API latency, lowest stage | E2E, lowest stage | API latency at sustainable | E2E at sustainable | Sustainable (target -> served) | Knee |\n")
	p("|---|---|---|---|---|---|---|\n")
	for _, f := range r.Flows {
		if len(f.Stages) == 0 {
			continue
		}
		low := f.Stages[0]
		var sAPI, sE2E, sRate = "-", "-", "below the lowest stage"
		for _, s := range f.Stages {
			if s.TargetPerMin == f.Sustainable && s.Pass {
				sAPI, sE2E = trio(s.Metrics[f.API]), trio(s.Metrics[f.E2E])
				sRate = fmt.Sprintf("%d -> %.0f", f.Sustainable, f.SustainedAt)
			}
		}
		e2eLow := trio(low.Metrics[f.E2E])
		if f.E2E == f.API {
			e2eLow, sE2E = "(sync)", "(sync)"
		}
		knee := f.Knee
		if knee == "" {
			knee = "not reached (highest stage passed)"
		}
		p("| %s | %s | %s | %s | %s | %s | %s |\n", f.Flow, trio(low.Metrics[f.API]), e2eLow, sAPI, sE2E, sRate, knee)
	}
	for _, f := range r.Flows {
		p("\n### %s (primary metric %s)\n\n", f.Flow, f.Primary)
		p("| Stage | Target/min | Served/min | OK | Failed | Dropped | Err %% | %s p50/p95/p99 | %s p50/p95/p99 | Pass | Errors | Retries |\n", f.API, f.E2E)
		p("|---|---|---|---|---|---|---|---|---|---|---|---|\n")
		for _, s := range f.Stages {
			pass := "yes"
			if !s.Pass {
				pass = "no: " + s.Why
			}
			p("| %d | %d | %.0f | %d | %d | %d | %.1f | %s | %s | %s | %s | %s |\n", s.Stage, s.TargetPerMin, s.AchievedPerMin,
				s.OK, s.Failed, s.Dropped, s.ErrPct, trio(s.Metrics[f.API]), trio(s.Metrics[f.E2E]), pass, sortedKeys(s.Errors), sortedKeys(s.Retries))
		}
		// Every other metric of the flow, per stage (sub-steps, sampled mails).
		others := map[string]bool{}
		for _, s := range f.Stages {
			for m := range s.Metrics {
				if m != f.API && m != f.E2E {
					others[m] = true
				}
			}
		}
		if len(others) > 0 {
			names := make([]string, 0, len(others))
			for m := range others {
				names = append(names, m)
			}
			sort.Strings(names)
			p("\n| Stage | Metric | n | p50 / p95 / p99 ms |\n|---|---|---|---|\n")
			for _, s := range f.Stages {
				for _, m := range names {
					if pc, ok := s.Metrics[m]; ok {
						p("| %d | %s | %d | %s |\n", s.Stage, m, pc.N, trio(pc))
					}
				}
			}
		}
	}
	p("\nSetup took %.0f s.\n", r.SetupS)
}

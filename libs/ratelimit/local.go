package ratelimit

import (
	"sync"
	"time"

	goredisrate "github.com/go-redis/redis_rate/v10"
	"github.com/prometheus/client_golang/prometheus"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// FailOpen counts rate-limit checks that could not reach Redis (each one
// either failed open or used the in-process limit). Alert on its rate. A
// binary registers it on the registry it serves (observe.Register).
var FailOpen = prometheus.NewCounter(prometheus.CounterOpts{
	Name: "ratelimit_redis_unavailable_total",
	Help: "Rate-limit checks that could not reach Redis (failed open or limited in process).",
})

// maxLocalKeys bounds the in-process table; past it, the oldest-idle keys
// are dropped (a flood of distinct keys cannot grow memory without bound).
const maxLocalKeys = 100_000

// local is GCRA in process: per key, the theoretical arrival time.
type local struct {
	mu   sync.Mutex
	tats map[string]time.Time
}

func newLocal() *local { return &local{tats: map[string]time.Time{}} }

// allow consumes cost units of key's budget under limit at now (cost 0 only
// checks), returning the wait and ErrRateLimited when it is exhausted.
func (l *local) allow(key string, limit goredisrate.Limit, cost int, now time.Time) (time.Duration, error) {
	if limit.Rate <= 0 || limit.Period <= 0 {
		return 0, nil
	}
	interval := limit.Period / time.Duration(limit.Rate)
	burst := time.Duration(max(limit.Burst, 1)) * interval
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.tats) >= maxLocalKeys {
		// One sweep of the keys whose budget is full again; if that frees
		// less than a tenth, start over (rare: it needs 100,000 live keys),
		// so the sweep cannot run on every call.
		for k, t := range l.tats {
			if !t.After(now) {
				delete(l.tats, k)
			}
		}
		if len(l.tats) > maxLocalKeys*9/10 {
			l.tats = map[string]time.Time{}
		}
	}
	tat := l.tats[key]
	if tat.Before(now) {
		tat = now
	}
	next := tat.Add(time.Duration(cost) * interval)
	if wait := next.Sub(now) - burst; wait > 0 || (cost == 0 && tat.Sub(now)+interval > burst) {
		return max(wait, interval), apperrors.ErrRateLimited
	}
	if cost > 0 {
		l.tats[key] = next
	}
	return 0, nil
}

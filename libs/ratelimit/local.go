package ratelimit

import (
	"slices"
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

// maxLocalKeys bounds the in-process table; past it, keys are evicted (a
// flood of distinct keys cannot grow memory without bound).
const maxLocalKeys = 100_000

// local is GCRA in process: per key, the theoretical arrival time.
type local struct {
	mu   sync.Mutex
	tats map[string]time.Time
	max  int // maxLocalKeys; smaller in tests
}

func newLocal() *local { return &local{tats: map[string]time.Time{}, max: maxLocalKeys} }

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
	if len(l.tats) >= l.max {
		l.evict(now)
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

// evict makes room in a full table: first every key whose budget is full
// again (it holds nothing), then, if that freed less than a tenth, the keys
// closest to a full budget (the earliest theoretical arrival times) down to
// nine tenths. The keys a flood of new ones displaces are the least-limited;
// a key that is deep in its limit (the one being guessed at) has the latest
// time and is kept, so a key flood cannot reset it. A tenth stays free, so
// eviction runs at most once per max/10 new keys.
func (l *local) evict(now time.Time) {
	for k, t := range l.tats {
		if !t.After(now) {
			delete(l.tats, k)
		}
	}
	keep := l.max * 9 / 10
	if len(l.tats) <= keep {
		return
	}
	times := make([]time.Time, 0, len(l.tats))
	for _, t := range l.tats {
		times = append(times, t)
	}
	slices.SortFunc(times, time.Time.Compare)
	cut := times[len(times)-keep] // keys before this time go
	for k, t := range l.tats {
		if len(l.tats) <= keep {
			return
		}
		if t.Before(cut) {
			delete(l.tats, k)
		}
	}
	for k, t := range l.tats { // ties at cut, if still over
		if len(l.tats) <= keep {
			return
		}
		if t.Equal(cut) {
			delete(l.tats, k)
		}
	}
}

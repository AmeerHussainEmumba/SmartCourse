package course_test

// What this file checks, without a database: CheckAssets, VerifyAssets' pool
// of object store calls. The calls in flight never exceed the worker count;
// the first missing asset or store error cancels the other calls and is the
// result; a missing key is a StepFailure naming it, another error is returned
// as it is; the caller's cancel stops the check; no goroutine outlives a call
// (goleak). Run with -race.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
)

// statStore answers Stat from a table after a delay, counting the calls in
// flight and the most seen at once. A key in missing is ErrNotFound; a key in
// broken returns its error. Calls that are cancelled return the context's
// error, as the real client does.
//
// With gateAt set, a call that succeeds first waits until gateAt calls are in
// flight at once (a barrier), so a test can make the pool fill up without
// relying on timing; the barrier gives up after gateTimeout (gateTimedOut).
type statStore struct {
	objectstore.Store
	delay    time.Duration
	missing  map[string]bool
	broken   map[string]error
	inFlight atomic.Int32
	maxSeen  atomic.Int32
	calls    atomic.Int32
	mu       sync.Mutex
	statted  []string

	gateAt       int32
	gateOnce     sync.Once
	gate         chan struct{}
	gateTimedOut atomic.Bool
}

const gateTimeout = 5 * time.Second

func newGatedStore(at int32, delay time.Duration) *statStore {
	return &statStore{delay: delay, gateAt: at, gate: make(chan struct{})}
}

func (s *statStore) Stat(ctx context.Context, key string) (objectstore.AssetInfo, error) {
	s.calls.Add(1)
	n := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	for {
		m := s.maxSeen.Load()
		if n <= m || s.maxSeen.CompareAndSwap(m, n) {
			break
		}
	}
	s.mu.Lock()
	s.statted = append(s.statted, key)
	s.mu.Unlock()
	if s.missing[key] || s.broken[key] != nil {
		// A failure answers at once, so it lands while others are in flight.
		if s.missing[key] {
			return objectstore.AssetInfo{}, fmt.Errorf("stat %s: %w", key, objectstore.ErrNotFound)
		}
		return objectstore.AssetInfo{}, s.broken[key]
	}
	if s.gate != nil {
		if n >= s.gateAt {
			s.gateOnce.Do(func() { close(s.gate) })
		}
		select {
		case <-s.gate:
		case <-ctx.Done():
			return objectstore.AssetInfo{}, ctx.Err()
		case <-time.After(gateTimeout):
			s.gateTimedOut.Store(true)
		}
	}
	select {
	case <-time.After(s.delay):
		return objectstore.AssetInfo{Size: 1}, nil
	case <-ctx.Done():
		return objectstore.AssetInfo{}, ctx.Err()
	}
}

func keys(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("courses/c/assets/%03d.mp4", i)
	}
	return out
}

func TestCheckAssets_BoundsTheCallsInFlight(t *testing.T) {
	defer goleak.VerifyNone(t)
	// The first AssetCheckWorkers calls wait until all of them are in flight,
	// so the pool is seen full without depending on how fast goroutines start.
	s := newGatedStore(coursesvc.AssetCheckWorkers, time.Millisecond)
	require.NoError(t, coursesvc.CheckAssets(context.Background(), s, keys(100), coursesvc.AssetCheckWorkers))
	require.EqualValues(t, 100, s.calls.Load(), "every key was checked once")
	require.False(t, s.gateTimedOut.Load(), "AssetCheckWorkers calls were never in flight at once")
	require.EqualValues(t, coursesvc.AssetCheckWorkers, s.maxSeen.Load(), "never more than the worker count at once, and the pool was used")

	few := &statStore{delay: 5 * time.Millisecond}
	require.NoError(t, coursesvc.CheckAssets(context.Background(), few, keys(3), coursesvc.AssetCheckWorkers))
	require.LessOrEqual(t, few.maxSeen.Load(), int32(3), "no more workers than keys")

	none := &statStore{}
	require.NoError(t, coursesvc.CheckAssets(context.Background(), none, nil, coursesvc.AssetCheckWorkers))
	require.Zero(t, none.calls.Load())
}

// The first missing asset is the result (a StepFailure naming the key, as
// before the pool) and cancels the rest: the calls in flight end at once and
// the keys not yet fed are never checked.
func TestCheckAssets_FirstMissingAssetCancelsTheRest(t *testing.T) {
	defer goleak.VerifyNone(t)
	ks := keys(200)
	s := &statStore{delay: time.Hour, missing: map[string]bool{ks[3]: true}}
	start := time.Now()
	err := coursesvc.CheckAssets(context.Background(), s, ks, 4)
	require.Less(t, time.Since(start), time.Minute, "the slow calls were cancelled, not waited for")
	var sf *coursesvc.StepFailure
	require.ErrorAs(t, err, &sf)
	require.Equal(t, "an asset is missing: "+ks[3], sf.Reason)
	require.Less(t, s.calls.Load(), int32(len(ks)), "keys after the failure were not checked")
}

// A store error that is not a missing key is returned as it is (the step is
// retried), and also cancels the rest.
func TestCheckAssets_AStoreErrorIsReturnedAsItIs(t *testing.T) {
	defer goleak.VerifyNone(t)
	boom := errors.New("minio down")
	ks := keys(50)
	s := &statStore{delay: time.Hour, broken: map[string]error{ks[0]: boom}}
	err := coursesvc.CheckAssets(context.Background(), s, ks, coursesvc.AssetCheckWorkers)
	require.ErrorIs(t, err, boom)
	var sf *coursesvc.StepFailure
	require.False(t, errors.As(err, &sf), "a store error is not a missing asset")
}

// With one failing key the result is the same whatever the worker count:
// the pool changes the speed, not the answer.
func TestCheckAssets_SameResultAsOneAtATime(t *testing.T) {
	defer goleak.VerifyNone(t)
	ks := keys(30)
	for _, workers := range []int{1, 2, 8, 64} {
		s := &statStore{delay: time.Millisecond, missing: map[string]bool{ks[17]: true}}
		err := coursesvc.CheckAssets(context.Background(), s, ks, workers)
		var sf *coursesvc.StepFailure
		require.ErrorAs(t, err, &sf, "workers=%d", workers)
		require.Equal(t, "an asset is missing: "+ks[17], sf.Reason, "workers=%d", workers)
		ok := &statStore{delay: time.Millisecond}
		require.NoError(t, coursesvc.CheckAssets(context.Background(), ok, ks, workers), "workers=%d", workers)
	}
}

// The caller's cancel stops the check with the context's error.
func TestCheckAssets_CallerCancelStopsTheCheck(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx, cancel := context.WithCancel(context.Background())
	s := &statStore{delay: time.Hour}
	go func() {
		for s.inFlight.Load() == 0 {
			time.Sleep(time.Millisecond)
		}
		cancel()
	}()
	err := coursesvc.CheckAssets(ctx, s, keys(100), coursesvc.AssetCheckWorkers)
	require.ErrorIs(t, err, context.Canceled)
}

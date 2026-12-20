//go:build integration

package step_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

type result struct {
	N     int
	Event eventflow.EventInput
}

// The course role's own connection, so event_seq and flow_results resolve to the
// course schema as they do in the course binaries.
func courseDB(t *testing.T) *testenv.Env {
	t.Helper()
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	return env
}

func TestRun_ExecutesOncePerKeyAndReturnsTheStoredResult(t *testing.T) {
	env := courseDB(t)
	ctx := context.Background()
	f := step.NewFlow()
	var runs atomic.Int32

	first, err := step.Run(ctx, env.DB, f, func(tx *gorm.DB) (result, error) {
		runs.Add(1)
		ev, err := f.Event(ctx, tx, "enrollment.student_enrolled", "enrollment", uuid.New(), map[string]any{"a": 1}, nil)
		return result{N: 7, Event: ev}, err
	})
	require.NoError(t, err)
	require.Equal(t, 7, first.N)
	require.NotZero(t, first.Event.Seq)
	require.Equal(t, eventflow.EventID(f.WorkflowID, f.Step, "enrollment.student_enrolled", first.Event.AggregateID.String()), first.Event.EventID)

	second, err := step.Run(ctx, env.DB, f, func(tx *gorm.DB) (result, error) {
		runs.Add(1)
		return result{N: 99}, nil
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), runs.Load(), "the second run must not execute fn")
	require.Equal(t, first.N, second.N)
	require.Equal(t, first.Event.Seq, second.Event.Seq, "the stored event is returned, not a new one")
}

func TestRun_AnErrorRollsBackAndStoresNothing(t *testing.T) {
	env := courseDB(t)
	ctx := context.Background()
	f := step.NewFlow()
	boom := errors.New("boom")
	_, err := step.Run(ctx, env.DB, f, func(tx *gorm.DB) (result, error) { return result{}, boom })
	require.ErrorIs(t, err, boom)
	var n int64
	require.NoError(t, env.DB.Raw(`SELECT count(*) FROM flow_results WHERE key = ?`, f.Key).Scan(&n).Error)
	require.Zero(t, n)

	got, err := step.Run(ctx, env.DB, f, func(tx *gorm.DB) (result, error) { return result{N: 1}, nil })
	require.NoError(t, err)
	require.Equal(t, 1, got.N)
}

// Two attempts of one activity racing (a timeout starts a retry while the first
// still runs) change the data once.
func TestRun_RacingAttemptsRunFnOnce(t *testing.T) {
	env := courseDB(t)
	ctx := context.Background()
	f := step.NewFlow()
	var runs atomic.Int32
	var wg sync.WaitGroup
	results := make([]result, 8)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := step.Run(ctx, env.DB, f, func(tx *gorm.DB) (result, error) {
				runs.Add(1)
				return result{N: 5}, nil
			})
			require.NoError(t, err)
			results[i] = r
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), runs.Load())
	for _, r := range results {
		require.Equal(t, 5, r.N)
	}
}

func TestNextSeq_IsMonotonicInTheSchema(t *testing.T) {
	env := courseDB(t)
	ctx := context.Background()
	a, err := step.NextSeq(ctx, env.DB)
	require.NoError(t, err)
	b, err := step.NextSeq(ctx, env.DB)
	require.NoError(t, err)
	require.Greater(t, b, a)
}

package jobs_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

type sweepCall struct {
	queue, taskType string
	limit           int
}

type fakeSweeper struct {
	calls   []sweepCall
	deleted map[string]int
	errs    map[string]error
}

func (f *fakeSweeper) DeleteArchivedOfType(queue, taskType string, limit int) (int, error) {
	f.calls = append(f.calls, sweepCall{queue, taskType, limit})
	return f.deleted[queue], f.errs[queue]
}

// Every minute, every identity queue, only the link-mail type, a bounded
// batch; the count is logged, nothing else.
func TestSweepArchivedLinks_DeletesOnlyLinkMailsInBoundedBatches(t *testing.T) {
	f := &fakeSweeper{deleted: map[string]int{asynqx.QueueCritical: 2, asynqx.QueueLow: 1}}
	j := jobs.SweepArchivedLinks(f)
	require.Equal(t, jobs.TaskSweepArchivedLinks, j.Name)
	require.Equal(t, "* * * * *", j.Spec)
	require.Equal(t, libjobs.EveryMinuteTimeout, j.Timeout)

	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	require.NoError(t, j.Run(context.Background()))
	require.Len(t, f.calls, 3)
	queues := map[string]bool{}
	for _, c := range f.calls {
		queues[c.queue] = true
		require.Equal(t, linkmail.TaskSendLink, c.taskType)
		require.Positive(t, c.limit)
		require.LessOrEqual(t, c.limit, 500)
	}
	require.Equal(t, map[string]bool{asynqx.QueueCritical: true, asynqx.QueueDefault: true, asynqx.QueueLow: true}, queues)
	require.Contains(t, logs.String(), "deleted=3")
}

// A failing queue does not stop the others; the tick reports the error.
func TestSweepArchivedLinks_AFailingQueueDoesNotStopTheOthers(t *testing.T) {
	boom := errors.New("redis down")
	f := &fakeSweeper{errs: map[string]error{asynqx.QueueCritical: boom}}
	err := jobs.SweepArchivedLinks(f).Run(context.Background())
	require.ErrorIs(t, err, boom)
	require.Len(t, f.calls, 3)
}

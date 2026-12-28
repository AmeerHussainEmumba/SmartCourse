package asynqx

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hibiken/asynq"
)

// QueueStats is a point-in-time view of one queue, shaped for a metrics
// exporter: Pending (plus Scheduled and Retry) is the backlog behind
// asynq_queue_depth, Retry is the size of the retry set behind
// asynq_retry_count.
type QueueStats struct {
	Queue     string
	Pending   int // ready to run
	Active    int // currently executing
	Scheduled int // delayed first runs
	Retry     int // failed and waiting for the next attempt
	Archived  int // exhausted retries (Asynq's dead set)
	Completed int // retained after success (see Job.Retention)
	Paused    bool
	// Latency is how long the oldest pending task has waited.
	Latency time.Duration
}

// Depth is the number of tasks not yet finished and not parked:
// pending + active + scheduled + retry.
func (q QueueStats) Depth() int { return q.Pending + q.Active + q.Scheduled + q.Retry }

// Inspector reads queue state. Safe for concurrent use.
type Inspector struct {
	i     *asynq.Inspector
	ns    Namespace
	nsErr error
}

// NewInspector connects to Redis. Close releases the connection. With
// WithNamespace, queue arguments are logical names and QueueStats.Queue is the
// prefixed name.
func NewInspector(redis RedisOpt, opts ...Option) *Inspector {
	o := applyOptions(opts)
	return &Inspector{i: asynq.NewInspector(redis), ns: o.ns, nsErr: ValidateNamespace(o.ns)}
}

// Namespace is the queue prefix the inspector reads ("" for none).
func (i *Inspector) Namespace() Namespace { return i.ns }

// Close closes the underlying Redis connection.
func (i *Inspector) Close() error { return i.i.Close() }

// Stats returns stats for the named queues, or the three standard queues when
// none are named. A queue that has never held a task reports zeros rather than
// an error, so a gauge exists from the first scrape.
func (i *Inspector) Stats(queues ...string) ([]QueueStats, error) {
	if i.nsErr != nil {
		return nil, i.nsErr
	}
	if len(queues) == 0 {
		queues = []string{QueueCritical, QueueDefault, QueueLow}
	}
	out := make([]QueueStats, 0, len(queues))
	for _, logical := range queues {
		if !validQueue(logical) {
			return nil, fmt.Errorf("asynqx: unknown queue %q", logical)
		}
		q := QueueName(i.ns, logical)
		info, err := i.i.GetQueueInfo(q)
		if err != nil {
			if queueNotFound(err) {
				out = append(out, QueueStats{Queue: q})
				continue
			}
			return nil, fmt.Errorf("asynqx: queue info %s: %w", q, err)
		}
		out = append(out, QueueStats{
			Queue: q, Pending: info.Pending, Active: info.Active, Scheduled: info.Scheduled,
			Retry: info.Retry, Archived: info.Archived, Completed: info.Completed,
			Paused: info.Paused, Latency: info.Latency,
		})
	}
	return out, nil
}

// TaskState returns the lifecycle state of a task ("pending", "active",
// "scheduled", "retry", "archived", "completed", "aggregating") and whether
// the task exists.
func (i *Inspector) TaskState(queue, id string) (state string, found bool, err error) {
	if i.nsErr != nil {
		return "", false, i.nsErr
	}
	if !validQueue(queue) {
		return "", false, fmt.Errorf("asynqx: unknown queue %q", queue)
	}
	info, err := i.i.GetTaskInfo(QueueName(i.ns, queue), id)
	switch {
	case errors.Is(err, asynq.ErrTaskNotFound), errors.Is(err, asynq.ErrQueueNotFound):
		return "", false, nil
	case err != nil:
		return "", false, fmt.Errorf("asynqx: task info %s/%s: %w", queue, id, err)
	}
	return info.State.String(), true, nil
}

// archivedPage is how many archived tasks DeleteArchivedOfType reads per call
// to Redis.
const archivedPage = 100

// DeleteArchivedOfType deletes the archived tasks of type taskType in queue,
// looking at no more than limit archived tasks (oldest first), and returns how
// many it deleted. Archived tasks of other types are left alone. A task that
// is already gone (deleted by another replica) is skipped. A queue that has
// never held a task deletes nothing.
func (i *Inspector) DeleteArchivedOfType(queue, taskType string, limit int) (int, error) {
	if i.nsErr != nil {
		return 0, i.nsErr
	}
	if !validQueue(queue) {
		return 0, fmt.Errorf("asynqx: unknown queue %q", queue)
	}
	if taskType == "" || limit <= 0 {
		return 0, errors.New("asynqx: DeleteArchivedOfType needs a task type and a positive limit")
	}
	q := QueueName(i.ns, queue)
	// Collect first, then delete: deleting while paging would shift the pages.
	// One page size throughout: a page's offset is (page-1)*size.
	size := min(archivedPage, limit)
	var ids []string
	for page, seen := 1, 0; seen < limit; page++ {
		tasks, err := i.i.ListArchivedTasks(q, asynq.PageSize(size), asynq.Page(page))
		if err != nil {
			if errors.Is(err, asynq.ErrQueueNotFound) || queueNotFound(err) {
				return 0, nil
			}
			return 0, fmt.Errorf("asynqx: list archived %s: %w", q, err)
		}
		full := len(tasks) == size
		tasks = tasks[:min(len(tasks), limit-seen)]
		for _, t := range tasks {
			if t.Type == taskType {
				ids = append(ids, t.ID)
			}
		}
		seen += len(tasks)
		if !full {
			break
		}
	}
	deleted := 0
	for _, id := range ids {
		switch err := i.i.DeleteTask(q, id); {
		case err == nil:
			deleted++
		case errors.Is(err, asynq.ErrTaskNotFound), errors.Is(err, asynq.ErrQueueNotFound):
		default:
			return deleted, fmt.Errorf("asynqx: delete archived %s/%s: %w", q, id, err)
		}
	}
	return deleted, nil
}

// queueNotFound reports whether err says the queue has never held a task.
// GetQueueInfo does not wrap asynq.ErrQueueNotFound as the other Inspector
// calls do: it returns Asynq's internal NOT_FOUND error, whose type cannot be
// imported, so the exported sentinel alone misses it and the first scrape
// before any task was enqueued would fail (asynq v0.26.0, found by the gauge
// test).
func queueNotFound(err error) bool {
	if errors.Is(err, asynq.ErrQueueNotFound) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "NOT_FOUND") && strings.Contains(msg, "does not exist")
}

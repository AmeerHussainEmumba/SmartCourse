package jobs

import (
	"context"
	"errors"
	"log/slog"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

// TaskSweepArchivedLinks is the job that deletes archived link mails.
const TaskSweepArchivedLinks = "identity:sweep-archived-links"

// ArchiveSweeper is the part of *asynqx.Inspector the sweep uses.
type ArchiveSweeper interface {
	DeleteArchivedOfType(queue, taskType string, limit int) (int, error)
}

// SweepArchivedLinks returns the every-minute job that deletes archived
// link-mail tasks (linkmail.TaskSendLink) from identity's queues, at most
// batch archived tasks looked at per queue and tick. Other archived tasks
// are left alone.
//
// A link mail is registered as sensitive, so every failure its handler sees
// deletes the task at once. Asynq can still archive it without the handler:
// when the lease expires (the worker was killed, or Redis was lost for
// longer than the lease) or after Inspector.CancelProcessing. The payload
// holds the raw token and the address, so this sweep removes such a task
// within about a minute instead of the archive's 90 days. It logs only how
// many it deleted, never a payload.
func SweepArchivedLinks(insp ArchiveSweeper) libjobs.Job {
	return libjobs.Job{
		Name: TaskSweepArchivedLinks, Spec: "* * * * *", Timeout: libjobs.EveryMinuteTimeout,
		Run: func(ctx context.Context) error {
			var total int
			var errs []error
			for _, q := range []string{asynqx.QueueCritical, asynqx.QueueDefault, asynqx.QueueLow} {
				n, err := insp.DeleteArchivedOfType(q, linkmail.TaskSendLink, batch)
				total += n
				if err != nil {
					errs = append(errs, err)
				}
			}
			if total > 0 {
				slog.InfoContext(ctx, "identity job", slog.String("job", TaskSweepArchivedLinks), slog.Int("deleted", total))
			}
			return errors.Join(errs...)
		},
	}
}

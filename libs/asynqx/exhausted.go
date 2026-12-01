package asynqx

import (
	"context"
	"log/slog"
)

// ExhaustedHandler builds the OnExhausted hook a worker passes to
// ServersConfig: it logs the task at ERROR (the same line every worker had),
// then, when park is not nil, hands the task to park so it is recorded where an
// operator looks (failed_events, RFC §6.9). A park error is logged and does not
// stop anything: Asynq archives the task either way, and the jobs here recur on
// their next tick.
func ExhaustedHandler(log *slog.Logger, park func(ctx context.Context, f FailedTask) error) func(context.Context, FailedTask) {
	if log == nil {
		log = slog.Default()
	}
	return func(ctx context.Context, f FailedTask) {
		log.Error("asynq task exhausted its retries and is archived",
			slog.String("id", f.ID), slog.String("type", f.Type), slog.String("queue", f.Queue), slog.Any("error", f.Err))
		if park == nil {
			return
		}
		if err := park(ctx, f); err != nil {
			log.Error("asynq task could not be parked in failed_events; it stays archived in Asynq only",
				slog.String("id", f.ID), slog.String("type", f.Type), slog.Any("error", err))
			return
		}
		log.Warn("asynq task parked in failed_events",
			slog.String("id", f.ID), slog.String("type", f.Type), slog.String("queue", f.Queue))
	}
}

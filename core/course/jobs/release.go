package jobs

import (
	"context"
	"errors"
	"log/slog"
	"time"

	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

// TypeReleaseStalePublishes is the job that unlocks drafts whose publish run
// is gone (sequence doc, flow 8).
const TypeReleaseStalePublishes = "course:release_stale_publishes"

// releaseBatch bounds the drafts handled per tick.
const releaseBatch = 100

// ReleaseStalePublishes starts ReleasePublishWorkflow for every draft still
// locked publishflow.ReleaseAfter after its publish started. By then the run
// is past its deadline to begin Promote (publishflow.Timeout after the claim):
// it has ended, or it is in a Promote that the Release races under the draft
// lock (one wins, the other changes nothing). The release's workflow id is
// derived from the publish run's, so finding the same draft twice starts one
// release; a release run that closed without completing (failed, terminated)
// is started again (RetryFailedRuns), so the draft is never left locked. The
// Release step changes nothing if the run no longer holds the lock.
func ReleaseStalePublishes(svc *coursesvc.Service, starter eventflow.Starter, spec string) libjobs.Job {
	return libjobs.Job{Name: TypeReleaseStalePublishes, Spec: spec, Timeout: time.Minute, Run: func(ctx context.Context) error {
		stale, err := svc.StalePublishes(ctx, releaseBatch)
		if err != nil {
			return err
		}
		var errs []error
		for _, d := range stale {
			in := publishflow.ReleaseInput{
				CourseID: d.CourseID, VersionID: d.VersionID, WorkflowID: d.WorkflowID,
				Step: "reconciler", Reason: "the publish did not finish in time",
			}
			if err := starter.Start(ctx, publishflow.ReleaseWorkflowName, publishflow.ReleaseWorkflowID(d.WorkflowID), in, eventflow.RetryFailedRuns()); err != nil {
				errs = append(errs, err)
				continue
			}
			slog.InfoContext(ctx, "stale publish release started", slog.String("workflow_id", d.WorkflowID))
		}
		return errors.Join(errs...)
	}}
}

// TypeRestartLifecycles restarts archive and delete runs that stopped (sequence
// doc, flow 8: "a stopped archive or delete is restarted the same way").
const TypeRestartLifecycles = "course:restart_lifecycles"

// lifecycleStaleAfter is how long a course's lifecycle claim may sit without a
// write before its run is started again. Starting it again is harmless: a run
// still going is joined, a finished run of the id is not repeated, and only a
// failed, terminated or timed-out one is started anew.
const lifecycleStaleAfter = 10 * time.Minute

// RestartLifecycles starts every stale lifecycle run again by its own id.
func RestartLifecycles(svc *coursesvc.Service, starter eventflow.Starter, spec string) libjobs.Job {
	return libjobs.Job{Name: TypeRestartLifecycles, Spec: spec, Timeout: time.Minute, Run: func(ctx context.Context) error {
		stale, err := svc.StaleLifecycles(ctx, lifecycleStaleAfter, releaseBatch)
		if err != nil {
			return err
		}
		var errs []error
		for _, s := range stale {
			name, in, ok := courseflow.InputFromWorkflowID(s.CourseID, s.WorkflowID)
			if !ok {
				slog.ErrorContext(ctx, "a lifecycle claim of an unknown kind", slog.String("workflow_id", s.WorkflowID))
				continue
			}
			if err := starter.Start(ctx, name, s.WorkflowID, in, eventflow.RetryFailedRuns()); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}}
}

// TypeCleanUnusedFiles deletes uploaded files no lesson names.
const TypeCleanUnusedFiles = "course:clean_unused_files"

// unusedFileAge is how old an unreferenced file must be before it goes: an
// upload is named by its lesson soon after it lands.
const unusedFileAge = 24 * time.Hour

// CleanUnusedFiles removes abandoned uploads, replaced assets and the files of
// deleted courses.
func CleanUnusedFiles(svc *coursesvc.Service, spec string) libjobs.Job {
	return libjobs.Job{Name: TypeCleanUnusedFiles, Spec: spec, Timeout: 10 * time.Minute, Run: func(ctx context.Context) error {
		n, err := svc.CleanUnusedFiles(ctx, unusedFileAge)
		if n > 0 {
			slog.InfoContext(ctx, "unused course files deleted", slog.Int("count", n))
		}
		return err
	}}
}

package jobs

import (
	"context"
	"errors"
	"log/slog"
	"time"

	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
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

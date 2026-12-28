// Package internalapi is course's internal API: the steps the orchestrator
// calls to run the course workflows (ADR-0039), on an internal listener that is
// never published, behind the service token. Each step runs in one
// transaction under the identity of the calling activity; the steps that
// change data store their result (flow_results), so a retried call returns the
// first answer.
//
// The publish steps (sequence doc, flows 7 and 8) and the enrollment steps
// (flows 11, 12 and 14, and the recheck after a publish) and the course
// lifecycle (archive, unarchive, delete: flows 15 to 17) and an admin's
// category delete (flow 9) are here.
package internalapi

import (
	"context"
	"errors"

	"github.com/gin-gonic/gin"

	categorysvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/category"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	statssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
)

// Register mounts every internal route on r, which already has the token check.
func Register(r gin.IRoutes, svc *coursesvc.Service, enroll *enrollmentsvc.Service) {
	plain := func(fn func(context.Context, step.Flow, publishflow.Input) error) gin.HandlerFunc {
		return server.Handle(func(ctx context.Context, f step.Flow, in publishflow.Input) (eventflow.Outcome, error) {
			if err := fn(ctx, f, in); err != nil {
				return eventflow.Outcome{}, stepErr(err)
			}
			return eventflow.NewOutcome(struct{}{}, nil)
		})
	}
	r.POST(publishflow.PathStart, plain(svc.StepStart))
	r.POST(publishflow.PathValidate, plain(svc.StepValidate))
	r.POST(publishflow.PathVerifyAssets, plain(svc.StepVerifyAssets))
	r.POST(publishflow.PathBuildOutline, plain(svc.StepBuildOutline))
	// Promote: the deciding step (re-checks the instructor, swaps the draft in
	// under the course's exclusive advisory lock).
	r.POST(publishflow.PathPromote, server.Handle(func(ctx context.Context, f step.Flow, in publishflow.Input) (eventflow.Outcome, error) {
		res, ev, err := svc.StepPromote(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, stepErr(err)
		}
		return eventflow.NewOutcome(res, ev)
	}))
	// RefreshCache: after Promote, writes the live outline key and drops the
	// replaced version's key; changes nothing once the version is not live.
	r.POST(publishflow.PathRefreshCache, server.Handle(func(ctx context.Context, f step.Flow, in publishflow.CacheInput) (eventflow.Outcome, error) {
		if err := svc.StepRefreshCache(ctx, f, in); err != nil {
			return eventflow.Outcome{}, stepErr(err)
		}
		return eventflow.NewOutcome(struct{}{}, nil)
	}))
	r.POST(publishflow.PathRelease, server.Handle(func(ctx context.Context, f step.Flow, in publishflow.ReleaseInput) (eventflow.Outcome, error) {
		res, ev, err := svc.StepRelease(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(res, ev)
	}))

	r.POST(courseflow.PathEnroll, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.EnrollInput) (eventflow.Outcome, error) {
		res, ev, err := enroll.StepEnroll(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(res, ev)
	}))
	r.POST(courseflow.PathWithdraw, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.WithdrawInput) (eventflow.Outcome, error) {
		res, ev, err := enroll.StepWithdraw(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(res, ev)
	}))
	r.POST(courseflow.PathCompleteCourse, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.CompleteInput) (eventflow.Outcome, error) {
		res, evs, err := enroll.StepComplete(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return events(res, evs)
	}))
	r.POST(courseflow.PathRecheck, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.RecheckInput) (eventflow.Outcome, error) {
		res, evs, err := enroll.StepRecheck(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return events(res, evs)
	}))

	// The course lifecycle (flows 15 to 17).
	r.POST(courseflow.PathArchiveCourse, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.LifecycleInput) (eventflow.Outcome, error) {
		res, ev, err := svc.StepArchive(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(res, ev)
	}))
	r.POST(courseflow.PathWithdrawBatch, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.BatchInput) (eventflow.Outcome, error) {
		res, evs, err := enroll.StepWithdrawBatch(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return events(res, evs)
	}))
	r.POST(courseflow.PathDeleteEnrollments, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.BatchInput) (eventflow.Outcome, error) {
		res, err := enroll.StepDeleteEnrollments(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(res, nil)
	}))
	r.POST(courseflow.PathDeleteCourse, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.CourseInput) (eventflow.Outcome, error) {
		ev, err := svc.StepDeleteCourse(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(struct{}{}, ev)
	}))
	r.POST(courseflow.PathDeleteFiles, server.Handle(func(ctx context.Context, _ step.Flow, in courseflow.CourseInput) (eventflow.Outcome, error) {
		if err := svc.StepDeleteFiles(ctx, in); err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(struct{}{}, nil)
	}))
	r.POST(courseflow.PathEndLifecycle, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.CourseInput) (eventflow.Outcome, error) {
		if err := svc.StepEndLifecycle(ctx, f, in); err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(struct{}{}, nil)
	}))
	// The course steps of identity's role change (flow 3).
	r.POST(courseflow.PathWithdrawStudent, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.StudentBatchInput) (eventflow.Outcome, error) {
		res, evs, err := enroll.StepWithdrawStudentBatch(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return events(res, evs)
	}))
	r.POST(courseflow.PathClaimInstructorArchives, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.ClaimArchivesInput) (eventflow.Outcome, error) {
		res, err := svc.StepClaimInstructorArchives(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(res, nil)
	}))
	r.POST(courseflow.PathUnarchiveDemoted, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.UnarchiveDemotedInput) (eventflow.Outcome, error) {
		res, evs, err := svc.StepUnarchiveDemoted(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return events(res, evs)
	}))
	r.POST(courseflow.PathRecordRoleChange, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.RoleChangeSeqInput) (eventflow.Outcome, error) {
		res, err := svc.StepRecordRoleChange(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(res, nil)
	}))
	r.POST(courseflow.PathUnarchiveCourse, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.CourseInput) (eventflow.Outcome, error) {
		ev, err := svc.StepUnarchive(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(struct{}{}, ev)
	}))
}

// RegisterStats mounts course's steps of the twice-daily stats check.
func RegisterStats(r gin.IRoutes, stats *statssvc.Service) {
	r.POST(statsflow.PathCourseIDs, server.Handle(func(ctx context.Context, _ step.Flow, in statsflow.PageInput) (eventflow.Outcome, error) {
		out, err := stats.CourseIDs(ctx, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(out, nil)
	}))
	r.POST(statsflow.PathCourseCounts, server.Handle(func(ctx context.Context, _ step.Flow, in statsflow.IDsInput) (eventflow.Outcome, error) {
		out, err := stats.Counts(ctx, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(out, nil)
	}))
	r.POST(statsflow.PathCourseDirectory, server.Handle(func(ctx context.Context, _ step.Flow, in statsflow.DigestInput) (eventflow.Outcome, error) {
		out, err := stats.DirectoryDigests(ctx, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(out, nil)
	}))
	r.POST(statsflow.PathCourseRepair, server.Handle(func(ctx context.Context, f step.Flow, in statsflow.RepairInput) (eventflow.Outcome, error) {
		res, evs, err := stats.Repair(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return events(res, evs)
	}))
}

// RegisterCategory mounts the category delete's deciding step (flow 9, DR-031).
func RegisterCategory(r gin.IRoutes, cat *categorysvc.Service) {
	r.POST(courseflow.PathDeleteCategory, server.Handle(func(ctx context.Context, f step.Flow, in courseflow.DeleteCategoryInput) (eventflow.Outcome, error) {
		ev, err := cat.StepDelete(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(struct{}{}, ev)
	}))
}

// events is an outcome with several events, in order.
func events(result any, evs []eventflow.EventInput) (eventflow.Outcome, error) {
	o, err := eventflow.NewOutcome(result, nil)
	o.Events = evs
	return o, err
}

// stepErr turns a recordable step failure into the 422 the client maps to the
// workflow's failure type; anything else passes through.
func stepErr(err error) error {
	var sf *coursesvc.StepFailure
	if errors.As(err, &sf) {
		return &server.StepFailed{Reason: sf.Reason, FailureType: publishflow.FailureType}
	}
	return err
}

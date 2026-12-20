// Package flowtest lets the tests of this module run the course workflows without
// Temporal: Runner returns an eventflow runner whose steps are the services'
// database steps (DoEnroll, DoWithdraw, DoMarkComplete, DoArchiveCourse,
// DoIssue), run in process with the same step.Run transaction the activities
// use, and which records the events instead of publishing them. A rejection comes
// back exactly as TemporalRunner returns it.
//
// It is test support compiled into the module (like libs/testenv), never imported
// by a binary.
package flowtest

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/google/uuid"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	certificaterepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/certificate"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	progressrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/progress"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Runner returns an Inline runner with a step for every workflow of courseflow,
// over services built on db (the svc_course connection).
func Runner(db *gorm.DB) *eventflowtest.Inline {
	enr := enrollmentsvc.NewService(enrollmentrepo.NewRepository(db))
	prog := progresssvc.NewService(progressrepo.NewRepository(db))
	cert := certificatesvc.NewService(certificaterepo.NewRepository(db))
	crs := coursesvc.NewService(courserepo.NewRepository(db), nil, nil, nil, "")

	return eventflowtest.NewInline().
		On(courseflow.EnrollWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
			var in courseflow.EnrollInput
			if err := json.Unmarshal(raw, &in); err != nil {
				return eventflow.Outcome{}, err
			}
			e, ev, err := enr.DoEnroll(ctx, f, in.EnrollmentID, in.StudentID, in.CourseID)
			if err != nil {
				return eventflow.Outcome{}, err
			}
			return eventflow.NewOutcome(e, ev)
		}).
		On(courseflow.WithdrawWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
			var in courseflow.WithdrawInput
			if err := json.Unmarshal(raw, &in); err != nil {
				return eventflow.Outcome{}, err
			}
			ev, err := enr.DoWithdraw(ctx, f, in.StudentID, in.EnrollmentID)
			if err != nil {
				return eventflow.Outcome{}, err
			}
			return eventflow.NewOutcome(nil, ev)
		}).
		On(courseflow.CompleteLessonWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
			var in courseflow.CompleteLessonInput
			if err := json.Unmarshal(raw, &in); err != nil {
				return eventflow.Outcome{}, err
			}
			evs, err := prog.DoMarkComplete(ctx, f, in.StudentID, in.EnrollmentID, in.LessonKey)
			if err != nil {
				return eventflow.Outcome{}, err
			}
			out := eventflow.Outcome{}
			if len(evs) > 0 {
				out.Event, out.Events = &evs[0], evs[1:]
			}
			return out, nil
		}).
		On(courseflow.ArchiveCourseWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
			var in courseflow.ArchiveInput
			if err := json.Unmarshal(raw, &in); err != nil {
				return eventflow.Outcome{}, err
			}
			ev, err := crs.DoArchiveCourse(ctx, f, in.CourseID, in.InstructorID)
			if err != nil {
				return eventflow.Outcome{}, err
			}
			return eventflow.NewOutcome(nil, ev)
		}).
		On(courseflow.IssueCertificateWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
			var in courseflow.IssueCertificateInput
			if err := json.Unmarshal(raw, &in); err != nil {
				return eventflow.Outcome{}, err
			}
			_, ev, err := cert.DoIssue(ctx, f, in.EnrollmentID, in.StudentID)
			if err != nil {
				return eventflow.Outcome{}, err
			}
			return eventflow.NewOutcome(nil, ev)
		})
}

// produced holds the events Promote and MarkFailed returned, per service, for
// tests that assert on them.
var produced sync.Map

func record(svc *coursesvc.Service, ev *eventflow.EventInput) {
	if ev == nil {
		return
	}
	v, _ := produced.LoadOrStore(svc, &[]eventflow.EventInput{})
	p := v.(*[]eventflow.EventInput)
	*p = append(*p, *ev)
}

// Produced are the events of eventType for aggregateID that Promote and
// MarkFailed returned for svc, in order. An empty aggregateID matches any.
func Produced(svc *coursesvc.Service, eventType string, aggregateID uuid.UUID) []eventflow.EventInput {
	v, ok := produced.Load(svc)
	if !ok {
		return nil
	}
	var out []eventflow.EventInput
	for _, e := range *v.(*[]eventflow.EventInput) {
		if e.EventType == eventType && (aggregateID == uuid.Nil || e.AggregateID == aggregateID) {
			out = append(out, e)
		}
	}
	return out
}

// Promote runs the promote step of a publish for tests that set up a published
// course, with a fresh Flow, and returns only its error (the event it returns is
// kept for Produced).
func Promote(svc *coursesvc.Service, ctx context.Context, courseID, versionID uuid.UUID, oldVersionID *uuid.UUID, title string) error {
	ev, err := svc.PromoteAndPublish(ctx, step.NewFlow(), courseID, versionID, oldVersionID, title)
	record(svc, ev)
	return err
}

// MarkFailed runs the failure step of a publish with a fresh Flow and returns only
// its error (the event it returns is kept for Produced).
func MarkFailed(svc *coursesvc.Service, ctx context.Context, versionID uuid.UUID, reason, failedActivity string) error {
	ev, err := svc.MarkPublishFailed(ctx, step.NewFlow(), versionID, reason, failedActivity)
	record(svc, ev)
	return err
}

// Enroll enrolls studentID in courseID the way the API does since ADR-0038 (the
// cheap checks, then a started workflow) and, because the runner is in process,
// the database step has already run when StartEnroll returns: a refusal of either
// kind comes back as the error, as it did when enrolling was synchronous, and the
// enrollment is read from its row. Tests that need the enrollment call this.
func Enroll(ctx context.Context, svc *enrollmentsvc.Service, studentID, courseID uuid.UUID) (*domain.Enrollment, error) {
	acc, err := svc.StartEnroll(ctx, studentID, courseID)
	if err != nil {
		return nil, err
	}
	return svc.GetByID(ctx, studentID, acc.ID)
}

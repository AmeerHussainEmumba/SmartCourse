package course

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/lib/pq"
	"gorm.io/gorm"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// --- course & draft lifecycle ------------------------------------------------

// CreateCourse creates a course and its first draft version atomically —
// a course can never exist without at least a draft to edit.
func (s *Service) CreateCourse(ctx context.Context, instructorID uuid.UUID, req apiv1.CreateCourseRequest) (*apiv1.CourseResponse, *apiv1.VersionResponse, error) {
	if !slugPattern.MatchString(req.Slug) {
		return nil, nil, errSlugFormat
	}
	if err := rejectNUL(req.Title, req.Description, ptrStr(req.Category), ptrStr(req.Level)); err != nil {
		return nil, nil, err
	}

	courseID := uuid.Must(uuid.NewV7())
	versionID := uuid.Must(uuid.NewV7())

	course := &domain.Course{
		ID: courseID, InstructorID: instructorID, Slug: req.Slug,
		EnrollmentLimit: req.EnrollmentLimit,
	}
	version := &domain.CourseVersion{
		ID: versionID, CourseID: courseID, VersionNumber: 1, State: domain.StateDraft,
		Title: req.Title, Description: req.Description, Category: req.Category,
		Level: req.Level, Tags: pq.StringArray{}, Language: "en",
	}

	// Order matters: course_versions.course_id FKs to courses(id), so the
	// course row must exist first — created here with draft_version_id
	// still NULL, then set once the version row exists. courses.
	// draft_version_id FKs to course_versions(id), so the reverse order is
	// impossible; this three-step sequence is the only valid one, and it's
	// exactly why both FK columns on courses are nullable.
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		txRepo := s.repo.WithTx(tx)
		if err := txRepo.CreateCourse(ctx, course); err != nil {
			return err
		}
		if err := txRepo.CreateVersion(ctx, version); err != nil {
			return err
		}
		return txRepo.SetDraftVersion(ctx, courseID, versionID)
	})
	if isUniqueViolation(err) {
		return nil, nil, apperrors.ErrConflict.Wrap(fmt.Errorf("slug already in use"))
	}
	if err != nil {
		return nil, nil, dbError(err)
	}
	course.DraftVersionID = &versionID

	cResp := mappers.ToCourseResponse(course)
	vResp := mappers.ToVersionResponse(version)
	return &cResp, &vResp, nil
}

func (s *Service) GetCourse(ctx context.Context, id uuid.UUID) (*domain.Course, error) {
	c, err := s.repo.GetCourseByID(ctx, id)
	if errors.Is(err, courserepo.ErrNotFound) {
		return nil, apperrors.ErrNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return c, nil
}

// requireOwner loads the course and asserts instructorID owns it —
// ownership is checked here, in the service layer, never inferred from a
// client-supplied ID (RFC §11.4). Every draft-mutating method below calls
// this first. A caller who does not own an existing course gets the same
// 404 as for an unknown id, so the response does not reveal whether a
// course id exists (F-36).
func (s *Service) requireOwner(ctx context.Context, courseID, instructorID uuid.UUID) (*domain.Course, error) {
	c, err := s.repo.GetCourseByID(ctx, courseID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return nil, apperrors.ErrNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	if c.InstructorID != instructorID {
		return nil, apperrors.ErrNotFound
	}
	return c, nil
}

func (s *Service) UpdateDraft(ctx context.Context, courseID, instructorID uuid.UUID, req apiv1.UpdateDraftRequest) (*apiv1.VersionResponse, error) {
	if err := rejectNUL(append([]string{req.Title, req.Description, ptrStr(req.Category), ptrStr(req.Level)}, req.Tags...)...); err != nil {
		return nil, err
	}
	c, err := s.requireOwner(ctx, courseID, instructorID)
	if err != nil {
		return nil, err
	}
	if c.DraftVersionID == nil {
		return nil, errNoDraft
	}
	if err := s.repo.UpdateVersionMetadata(ctx, *c.DraftVersionID, req.Title, req.Description, req.Category, req.Level, req.Tags); err != nil {
		return nil, dbError(err)
	}
	v, err := s.repo.GetVersionByID(ctx, *c.DraftVersionID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	resp := mappers.ToVersionResponse(v)
	return &resp, nil
}

// CreateDraft starts the next version of a published course (PRD UC-2,
// DR-029): a new draft that copies the live version's metadata, modules and
// lessons, with every module_key and lesson_key unchanged so progress, which
// joins on lesson_key (ADR-0011), survives the next publish. The live version
// is not touched. The course row is locked for the whole operation, so two
// concurrent calls produce one draft and the other answers draft_exists.
// Like the other authoring writes (CreateCourse, AddModule) it produces no
// event: nothing outside this service can observe a draft.
func (s *Service) CreateDraft(ctx context.Context, courseID, instructorID uuid.UUID) (*apiv1.VersionResponse, error) {
	if _, err := s.requireOwner(ctx, courseID, instructorID); err != nil {
		return nil, err
	}
	var created *domain.CourseVersion
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		txRepo := s.repo.WithTx(tx)
		c, err := txRepo.GetCourseForUpdate(ctx, courseID)
		if err != nil {
			return err
		}
		switch {
		case c.ArchivedAt != nil:
			return errArchivedDraft
		case c.DraftVersionID != nil:
			return errDraftExists
		case c.PublishedVersionID == nil:
			return errNotPublished
		}
		live, err := txRepo.GetVersionByID(ctx, *c.PublishedVersionID)
		if err != nil {
			return err
		}
		next, err := txRepo.NextVersionNumber(ctx, courseID)
		if err != nil {
			return err
		}
		v := &domain.CourseVersion{
			ID: uuid.Must(uuid.NewV7()), CourseID: courseID, VersionNumber: next, State: domain.StateDraft,
			Title: live.Title, Description: live.Description, Category: live.Category, Level: live.Level,
			Tags: live.Tags, Language: live.Language, TotalLessons: live.TotalLessons, TotalDurationS: live.TotalDurationS,
		}
		if v.Tags == nil {
			v.Tags = pq.StringArray{}
		}
		if err := txRepo.CreateVersion(ctx, v); err != nil {
			return err
		}
		if err := txRepo.CopyContentTree(ctx, live.ID, v.ID); err != nil {
			return err
		}
		if err := txRepo.SetDraftVersion(ctx, courseID, v.ID); err != nil {
			return err
		}
		created = v
		return nil
	})
	var appErr *apperrors.AppError
	switch {
	case err == nil:
	case errors.As(err, &appErr):
		return nil, err
	case errors.Is(err, courserepo.ErrNotFound):
		return nil, apperrors.ErrNotFound
	case isUniqueViolation(err):
		return nil, errDraftExists // idx_one_draft_per_course: a draft or publishing version already exists
	default:
		return nil, dbError(err)
	}
	resp := mappers.ToVersionResponse(created)
	return &resp, nil
}

// ArchiveCourse is the "delete a course" endpoint in effect — a soft
// delete via archived_at, not a row removal: a course students have
// enrollment/progress/certificate history against can never actually
// disappear. ListCatalogue and enrollment.Enroll both already gate on
// archived_at IS NULL, so this takes effect everywhere a student-facing
// read or write touches the course, with no other change needed.
// It runs ArchiveCourseWorkflow and waits for its database step, which checks
// ownership, sets archived_at and returns course.course_archived for the
// workflow to publish (RFC §4.4: that's the only channel another module may react
// through — this module never imports enrollment's Go API).
// enrollment.Handlers' handleCourseArchived consumes it to withdraw
// every active enrollment: "if a course is archived, all active students
// of it should be outrolled."
func (s *Service) ArchiveCourse(ctx context.Context, courseID, instructorID uuid.UUID) error {
	_, err := s.flows().Run(ctx, courseflow.ArchiveCourseWorkflowName, courseflow.ArchiveWorkflowID(courseID, uuid.NewString()),
		courseflow.ArchiveInput{CourseID: courseID, InstructorID: instructorID})
	return err
}

// DoArchiveCourse is the database step of ArchiveCourseWorkflow: the ownership
// check, then archived_at and the description of course.course_archived in one
// step.Run.
func (s *Service) DoArchiveCourse(ctx context.Context, f step.Flow, courseID, instructorID uuid.UUID) (*eventflow.EventInput, error) {
	return step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (*eventflow.EventInput, error) {
		// Ownership is read on the step's own transaction (a second connection here
		// could starve the pool when every activity slot holds one).
		txRepo := s.repo.WithTx(tx)
		c, err := txRepo.GetCourseByID(ctx, courseID)
		if errors.Is(err, courserepo.ErrNotFound) || (err == nil && c.InstructorID != instructorID) {
			return nil, apperrors.ErrNotFound
		}
		if err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		if err := txRepo.ArchiveCourse(ctx, courseID); err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		ev, err := f.Event(ctx, tx, "course.course_archived", "course", courseID, map[string]any{"course_id": courseID}, nil)
		if err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		return &ev, nil
	})
}

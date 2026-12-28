// Package course is course authoring (sequence doc, flow 6) and the owner's
// settings and prerequisites: direct transactions in the course schema, no
// workflow and no event (other services learn about a course when it is
// published).
//
// Every write to the draft locks the draft row first and is refused with 409
// while a publish runs on it. Ownership is checked on every call; a course the
// caller does not own is a 404, so ids cannot be probed.
package course

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode"

	"github.com/google/uuid"
	"golang.org/x/text/unicode/norm"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	categoryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/category"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// Service runs the authoring flows.
type Service struct {
	repo       *courserepo.Repository
	categories *categoryrepo.Repository
	pub        Publishing
}

// NewService returns the service on db.
func NewService(db *gorm.DB) *Service {
	return &Service{repo: courserepo.New(db), categories: categoryrepo.New(db)}
}

// Caller is who makes a request.
type Caller struct {
	UserID uuid.UUID
	Admin  bool
}

// NewCourse is POST /courses.
type NewCourse struct {
	Title           string
	Description     string
	Level           domain.Level
	CategoryID      uuid.UUID
	EnrollmentLimit *int
}

// Create saves the course and its empty draft in one transaction. The slug is
// made from the title and made unique.
func (s *Service) Create(ctx context.Context, instructor uuid.UUID, in NewCourse) (domain.Course, domain.Version, error) {
	if err := validateMeta(in.Title, in.Description, in.Level); err != nil {
		return domain.Course{}, domain.Version{}, err
	}
	if err := validateLimit(in.EnrollmentLimit); err != nil {
		return domain.Course{}, domain.Version{}, err
	}
	if _, err := s.categories.ByID(ctx, in.CategoryID); err != nil {
		if errors.Is(err, categoryrepo.ErrNotFound) {
			return domain.Course{}, domain.Version{}, domain.ErrCategoryNotFound
		}
		return domain.Course{}, domain.Version{}, unavailable(err)
	}
	c := domain.Course{ID: uuid.Must(uuid.NewV7()), InstructorID: instructor, CategoryID: in.CategoryID, EnrollmentLimit: in.EnrollmentLimit, EnrollmentOpen: true}
	v := domain.Version{ID: uuid.Must(uuid.NewV7()), CourseID: c.ID, Slot: domain.SlotDraft, Title: strings.TrimSpace(in.Title), Description: in.Description, Level: in.Level}
	base := Slugify(in.Title)
	for attempt := 0; attempt < 5; attempt++ {
		c.Slug = base
		if attempt > 0 {
			c.Slug = fmt.Sprintf("%s-%s", base, uuid.NewString()[:6])
		}
		// The answer is read inside the transaction: once the course commits,
		// nothing can fail any more. A read after the commit that failed would
		// answer 503 for a course that exists, the Idempotency-Key would be
		// released, and the client's retry would create a second course.
		var created domain.Course
		var draft domain.Version
		err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			repo := s.repo.WithTx(tx)
			if err := repo.InsertCourse(ctx, c); err != nil {
				return err
			}
			if err := repo.InsertVersion(ctx, v); err != nil {
				return err
			}
			var err error
			if created, err = repo.Course(ctx, c.ID); err != nil {
				return err
			}
			draft, err = repo.Version(ctx, c.ID, domain.SlotDraft)
			return err
		})
		if errors.Is(err, courserepo.ErrConflict) {
			continue // the slug is taken: try a suffix
		}
		if err != nil {
			return domain.Course{}, domain.Version{}, mapErr(err)
		}
		return created, draft, nil
	}
	return domain.Course{}, domain.Version{}, domain.ErrSlugTaken
}

var slugJunk = regexp.MustCompile(`[^a-z0-9]+`)

// reservedSlugs are the static paths under /courses that a slug would be
// shadowed by.
var reservedSlugs = map[string]bool{"search": true}

// Slugify makes a URL address from a title: lower-case ASCII letters and
// digits joined by hyphens, at most 60 characters ("course" when nothing is
// left).
func Slugify(title string) string {
	decomposed := norm.NFKD.String(strings.ToLower(title))
	var b strings.Builder
	for _, r := range decomposed {
		if r < unicode.MaxASCII {
			b.WriteRune(r)
		}
	}
	s := strings.Trim(slugJunk.ReplaceAllString(b.String(), "-"), "-")
	if len(s) > 60 {
		s = strings.Trim(s[:60], "-")
	}
	if s == "" {
		return "course"
	}
	// GET /courses/search is its own route, so a course called "search" could
	// never be opened by its slug.
	if reservedSlugs[s] {
		return s + "-course"
	}
	// GET /courses/{x} reads x as a course id when it parses as one, so a slug
	// must never look like a UUID.
	if _, err := uuid.Parse(s); err == nil {
		return s + "-course"
	}
	return s
}

// Settings is PATCH /courses/{id}: category and seat limit, applied at once.
type Settings struct {
	CategoryID      uuid.UUID
	EnrollmentLimit *int
}

// UpdateSettings sets the category and seat limit of the caller's course.
func (s *Service) UpdateSettings(ctx context.Context, caller Caller, id uuid.UUID, in Settings) (domain.Course, error) {
	if err := validateLimit(in.EnrollmentLimit); err != nil {
		return domain.Course{}, err
	}
	if _, err := s.categories.ByID(ctx, in.CategoryID); err != nil {
		if errors.Is(err, categoryrepo.ErrNotFound) {
			return domain.Course{}, domain.ErrCategoryNotFound
		}
		return domain.Course{}, unavailable(err)
	}
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		// The course's advisory lock exclusively first (the lock order): an
		// enroll holds it shared while it reads the limit and the open flag, so
		// a change here waits for in-flight enrolls and they for it.
		if err := repo.TakeCourseAdvisoryLock(ctx, id, true); err != nil {
			return err
		}
		if _, err := s.owned(ctx, repo, caller, id, true); err != nil {
			return err
		}
		return repo.UpdateSettings(ctx, id, in.CategoryID, in.EnrollmentLimit)
	})
	if err != nil {
		return domain.Course{}, mapErr(err)
	}
	c, err := s.repo.Course(ctx, id)
	return c, unavailableIf(err)
}

// OwnerView is GET /courses/{id}: the course with its live and draft outlines.
type OwnerView struct {
	Course domain.Course
	Live   *domain.Outline
	Draft  *domain.Outline
	// Prerequisites are the ids of the courses that must be completed first.
	Prerequisites []uuid.UUID
	// LastRequest is the unarchive of an archived course that has not
	// unarchived it: pending while it runs, or its refusal (the status read of
	// POST /courses/{id}/unarchive).
	LastRequest *domain.Request
}

// View reads the owner's view (the owner, or an admin).
func (s *Service) View(ctx context.Context, caller Caller, id uuid.UUID) (OwnerView, error) {
	c, err := s.viewable(ctx, caller, id)
	if err != nil {
		return OwnerView{}, mapErr(err)
	}
	view := OwnerView{Course: c}
	for _, slot := range []domain.Slot{domain.SlotLive, domain.SlotDraft} {
		v, err := s.repo.Version(ctx, id, slot)
		if errors.Is(err, courserepo.ErrNotFound) {
			continue
		}
		if err != nil {
			return OwnerView{}, unavailable(err)
		}
		o, err := s.repo.Outline(ctx, v)
		if err != nil {
			return OwnerView{}, unavailable(err)
		}
		if slot == domain.SlotLive {
			view.Live = &o
		} else {
			view.Draft = &o
		}
	}
	if view.Prerequisites, err = s.repo.Prerequisites(ctx, id); err != nil {
		return OwnerView{}, unavailable(err)
	}
	view.LastRequest = s.unarchiveRequest(ctx, c)
	return view, nil
}

// CreateDraft is POST /courses/{id}/draft: a new draft copied from the live
// version, keeping module_key and lesson_key.
func (s *Service) CreateDraft(ctx context.Context, caller Caller, id uuid.UUID) (domain.Outline, error) {
	draft := domain.Version{ID: uuid.Must(uuid.NewV7()), CourseID: id, Slot: domain.SlotDraft}
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		if _, err := s.owned(ctx, repo, caller, id, true); err != nil {
			return err
		}
		live, err := repo.Version(ctx, id, domain.SlotLive)
		if errors.Is(err, courserepo.ErrNotFound) {
			return domain.ErrNotPublished
		}
		if err != nil {
			return err
		}
		draft.Title, draft.Description, draft.Level = live.Title, live.Description, live.Level
		if err := repo.InsertVersion(ctx, draft); errors.Is(err, courserepo.ErrConflict) {
			return domain.ErrDraftExists
		} else if err != nil {
			return err
		}
		return repo.CopyVersion(ctx, live.ID, draft.ID)
	})
	if err != nil {
		return domain.Outline{}, mapErr(err)
	}
	v, err := s.repo.Version(ctx, id, domain.SlotDraft)
	if err != nil {
		return domain.Outline{}, unavailable(err)
	}
	o, err := s.repo.Outline(ctx, v)
	return o, unavailableIf(err)
}

// DraftMeta is PATCH /courses/{id}/draft.
type DraftMeta struct {
	Title       string
	Description string
	Level       domain.Level
}

// UpdateDraft sets the draft's title, description and level.
func (s *Service) UpdateDraft(ctx context.Context, caller Caller, id uuid.UUID, in DraftMeta) (domain.Version, error) {
	if err := validateMeta(in.Title, in.Description, in.Level); err != nil {
		return domain.Version{}, err
	}
	err := s.editDraft(ctx, caller, id, func(repo *courserepo.Repository, draft domain.Version) error {
		return repo.UpdateDraftMeta(ctx, draft.ID, strings.TrimSpace(in.Title), in.Description, in.Level)
	})
	if err != nil {
		return domain.Version{}, err
	}
	v, err := s.repo.Version(ctx, id, domain.SlotDraft)
	return v, unavailableIf(err)
}

// editDraft runs fn in one transaction on the caller's course's draft, locked
// and refused (409) while a publish runs on it.
func (s *Service) editDraft(ctx context.Context, caller Caller, courseID uuid.UUID, fn func(repo *courserepo.Repository, draft domain.Version) error) error {
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		if _, err := s.owned(ctx, repo, caller, courseID, false); err != nil {
			return err
		}
		draft, err := repo.LockDraft(ctx, courseID)
		if errors.Is(err, courserepo.ErrNotFound) {
			return domain.ErrNoDraft
		}
		if err != nil {
			return err
		}
		if draft.Publishing() {
			return domain.ErrPublishRunning
		}
		return fn(repo, draft)
	})
	return mapErr(err)
}

// owned reads the course and checks the caller owns it; lock takes the course
// row lock first. Only the owner changes a course: anyone else, admins
// included, gets ErrCourseNotFound.
func (s *Service) owned(ctx context.Context, repo *courserepo.Repository, caller Caller, id uuid.UUID, lock bool) (domain.Course, error) {
	var c domain.Course
	var err error
	if lock {
		c, err = repo.LockCourse(ctx, id)
	} else {
		c, err = repo.Course(ctx, id)
	}
	if errors.Is(err, courserepo.ErrNotFound) {
		return domain.Course{}, domain.ErrCourseNotFound
	}
	if err != nil {
		return domain.Course{}, err
	}
	if c.InstructorID != caller.UserID {
		return domain.Course{}, domain.ErrCourseNotFound
	}
	return c, nil
}

// viewable reads the course for the owner's view: the owner, or an admin.
func (s *Service) viewable(ctx context.Context, caller Caller, id uuid.UUID) (domain.Course, error) {
	c, err := s.repo.Course(ctx, id)
	if errors.Is(err, courserepo.ErrNotFound) || (err == nil && c.InstructorID != caller.UserID && !caller.Admin) {
		return domain.Course{}, domain.ErrCourseNotFound
	}
	return c, err
}

func validateMeta(title, description string, level domain.Level) error {
	title = strings.TrimSpace(title)
	switch {
	case !domain.ValidText(title, description):
		return domain.ErrInvalidText
	case title == "" || len(title) > 200:
		return apperrors.ErrValidation.Wrap(errors.New("title must be 1 to 200 characters"))
	case len(description) > 10000:
		return apperrors.ErrValidation.Wrap(errors.New("description must be at most 10000 characters"))
	case !level.Valid():
		return apperrors.ErrValidation.Wrap(errors.New("level must be beginner, intermediate or advanced"))
	}
	return nil
}

func validateLimit(limit *int) error {
	if limit != nil && (*limit < 1 || *limit > 100000) {
		return apperrors.ErrValidation.Wrap(errors.New("enrollment_limit must be between 1 and 100000"))
	}
	return nil
}

func validateContent(content json.RawMessage) error {
	if err := domain.CheckContent(content); err != nil {
		return err
	}
	if len(content) > 0 {
		var obj map[string]json.RawMessage
		if json.Unmarshal(content, &obj) != nil || obj == nil {
			return apperrors.ErrValidation.Wrap(errors.New("content must be a JSON object"))
		}
	}
	if len(content) >= 64*1024 {
		return apperrors.ErrValidation.Wrap(errors.New("content must be under 64 KB"))
	}
	return nil
}

// mapErr passes an AppError through and turns anything else into a 503. A
// foreign-key violation here can only be the category (deleted between the
// check and the write). A CHECK violation or a data exception is input the
// checks above let through (content whose stored jsonb text is 64 KB or more
// although the request body was smaller, say): a 400, never a 503.
func mapErr(err error) error {
	if courserepo.IsForeignKey(err) {
		return domain.ErrCategoryNotFound
	}
	if courserepo.IsBadInput(err) {
		return apperrors.ErrValidation.Wrap(err)
	}
	var ae *apperrors.AppError
	if err == nil || errors.As(err, &ae) {
		return err
	}
	return unavailable(err)
}

func unavailable(err error) error { return apperrors.ErrUnavailable.Wrap(err) }

func unavailableIf(err error) error {
	if err == nil {
		return nil
	}
	return unavailable(err)
}

// SetEnrollmentOpen is PUT /courses/{id}/enrollment: the owner opens or
// closes enrollment (a closed course shows as full). Direct: only the course
// schema changes.
func (s *Service) SetEnrollmentOpen(ctx context.Context, caller Caller, id uuid.UUID, open bool) (domain.Course, error) {
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		if err := repo.TakeCourseAdvisoryLock(ctx, id, true); err != nil {
			return err
		}
		if _, err := s.owned(ctx, repo, caller, id, true); err != nil {
			return err
		}
		return repo.SetEnrollmentOpen(ctx, id, open)
	})
	if err != nil {
		return domain.Course{}, mapErr(err)
	}
	c, err := s.repo.Course(ctx, id)
	return c, unavailableIf(err)
}

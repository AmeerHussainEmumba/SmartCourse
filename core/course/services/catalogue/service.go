// Package catalogue is browse, search and the course outline (sequence doc,
// flow 10; PRD UC-3): public pages, no login and no Redis lookup, live and
// unarchived courses only, keyset pages. Lesson content in the outline is only
// for enrolled students, the owner and admins.
package catalogue

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/outlinecache"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	cataloguerepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/catalogue"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// Service runs the catalogue reads.
type Service struct {
	cache   *redis.Client // outline cache; nil reads Postgres every time
	db      *gorm.DB
	repo    *cataloguerepo.Repository
	courses *courserepo.Repository
}

// NewService returns the service on db.
func NewService(db *gorm.DB) *Service {
	return &Service{db: db, repo: cataloguerepo.New(db), courses: courserepo.New(db)}
}

// Page is one page of cards and the cursor of the next (nil on the last page).
type Page struct {
	Cards []cataloguerepo.Card
	Next  any
}

// List is GET /courses.
func (s *Service) List(ctx context.Context, f cataloguerepo.Filter, after *cataloguerepo.ListCursor) (Page, error) {
	cards, err := s.repo.List(ctx, f, after)
	if err != nil {
		return Page{}, apperrors.ErrUnavailable.Wrap(err)
	}
	if err := s.repo.SeatCounts(ctx, cards); err != nil {
		return Page{}, apperrors.ErrUnavailable.Wrap(err)
	}
	p := Page{Cards: cards}
	if len(cards) == f.Limit {
		last := cards[len(cards)-1]
		p.Next = cataloguerepo.ListCursor{FirstPublishedAt: last.FirstPublishedAt, ID: last.CourseID}
	}
	return p, nil
}

// Search is GET /courses/search.
func (s *Service) Search(ctx context.Context, q string, f cataloguerepo.Filter, after *cataloguerepo.SearchCursor) (Page, error) {
	q = strings.TrimSpace(q)
	if err := domain.CheckText(q); err != nil {
		return Page{}, err
	}
	if q == "" || len(q) > 200 {
		return Page{}, apperrors.ErrValidation.Wrap(errors.New("q must be 1 to 200 characters"))
	}
	cards, err := s.repo.Search(ctx, q, f, after)
	if err != nil {
		return Page{}, apperrors.ErrUnavailable.Wrap(err)
	}
	if err := s.repo.SeatCounts(ctx, cards); err != nil {
		return Page{}, apperrors.ErrUnavailable.Wrap(err)
	}
	p := Page{Cards: cards}
	if len(cards) == f.Limit {
		last := cards[len(cards)-1]
		p.Next = cataloguerepo.SearchCursor{Rank: last.Rank, ID: last.CourseID}
	}
	return p, nil
}

// The filter and cursors of the catalogue, for the handlers.
type (
	Filter       = cataloguerepo.Filter
	ListCursor   = cataloguerepo.ListCursor
	SearchCursor = cataloguerepo.SearchCursor
)

// Viewer is who reads an outline: nobody (a visitor), or a signed-in user.
type Viewer struct {
	UserID *uuid.UUID
	Admin  bool
}

// Detail is GET /courses/{slug}.
type Detail struct {
	Card    cataloguerepo.Card
	Outline domain.Outline
	// WithContent says whether lesson content is included: the viewer is
	// enrolled (active or completed), the owner, or an admin.
	WithContent bool
}

// Outline reads the live outline of a visible course; lesson content is
// stripped unless the viewer may read it.
//
// Every read runs in one REPEATABLE READ snapshot, so an archive or a Promote
// committing in between cannot give a mixed answer.
func (s *Service) Outline(ctx context.Context, slug string, viewer Viewer) (Detail, error) {
	if !domain.ValidText(slug) {
		return Detail{}, domain.ErrCourseNotFound // no course has such a slug
	}
	var d Detail
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		d, err = s.withTx(tx).outline(ctx, slug, viewer)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		if _, ok := apperrors.As(err); ok {
			return Detail{}, err
		}
		return Detail{}, apperrors.ErrUnavailable.Wrap(err)
	}
	return d, nil
}

// WithCache reads outlines through the cache Redis.
func (s *Service) WithCache(rdb *redis.Client) *Service {
	s.cache = rdb
	return s
}

func (s *Service) withTx(tx *gorm.DB) *Service {
	return &Service{cache: s.cache, db: tx, repo: s.repo.WithTx(tx), courses: s.courses.WithTx(tx)}
}

func (s *Service) outline(ctx context.Context, slug string, viewer Viewer) (Detail, error) {
	card, ok, err := s.repo.VisibleCard(ctx, slug)
	if err != nil {
		return Detail{}, apperrors.ErrUnavailable.Wrap(err)
	}
	if !ok {
		return Detail{}, domain.ErrCourseNotFound
	}
	if err := s.repo.SeatCounts(ctx, []cataloguerepo.Card{card}); err != nil {
		return Detail{}, apperrors.ErrUnavailable.Wrap(err)
	}
	live, err := s.courses.Version(ctx, card.CourseID, domain.SlotLive)
	if err != nil {
		return Detail{}, apperrors.ErrUnavailable.Wrap(err)
	}
	o, err := s.liveOutline(ctx, live)
	if err != nil {
		return Detail{}, apperrors.ErrUnavailable.Wrap(err)
	}
	d := Detail{Card: card, Outline: o}
	if viewer.UserID != nil {
		switch {
		case viewer.Admin, *viewer.UserID == card.InstructorID:
			d.WithContent = true
		default:
			enrolled, err := s.repo.HasActiveEnrollment(ctx, card.CourseID, *viewer.UserID)
			if err != nil {
				return Detail{}, apperrors.ErrUnavailable.Wrap(err)
			}
			d.WithContent = enrolled
		}
	}
	if !d.WithContent {
		for i := range d.Outline.Modules {
			for j := range d.Outline.Modules[i].Lessons {
				d.Outline.Modules[i].Lessons[j].Content = nil
				d.Outline.Modules[i].Lessons[j].AssetKey = nil
			}
		}
	}
	return d, nil
}

// liveOutline reads a live version's outline through the cache: a live
// version never changes, so its key holds until Promote replaces the version.
// A cache error is a miss.
func (s *Service) liveOutline(ctx context.Context, live domain.Version) (domain.Outline, error) {
	if modules, ok, err := outlinecache.Get(ctx, s.cache, live.ID); err == nil && ok {
		return domain.Outline{Version: live, Modules: modules}, nil
	}
	o, err := s.courses.Outline(ctx, live)
	if err != nil {
		return domain.Outline{}, err
	}
	_ = outlinecache.Put(ctx, s.cache, live.ID, o.Modules)
	return o, nil
}

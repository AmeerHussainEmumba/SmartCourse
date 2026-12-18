// Package certificate serves a student's certificates and the public
// verification by code.
package certificate

import (
	"context"
	"errors"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	certificaterepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/certificate"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// Service reads certificates.
type Service struct{ repo *certificaterepo.Repository }

// NewService returns the service on db.
func NewService(db *gorm.DB) *Service { return &Service{repo: certificaterepo.New(db)} }

// Cursor pages List.
type Cursor = certificaterepo.Cursor

func found(c domain.Certificate, err error) (domain.Certificate, error) {
	if errors.Is(err, certificaterepo.ErrNotFound) {
		return domain.Certificate{}, domain.ErrCertificateNotFound
	}
	if err != nil {
		return domain.Certificate{}, apperrors.ErrUnavailable.Wrap(err)
	}
	return c, nil
}

// List is GET /certificates.
func (s *Service) List(ctx context.Context, studentID uuid.UUID, after *Cursor, limit int) ([]domain.Certificate, error) {
	list, err := s.repo.List(ctx, studentID, after, limit)
	if err != nil {
		return nil, apperrors.ErrUnavailable.Wrap(err)
	}
	return list, nil
}

// Get is GET /certificates/{id}: the caller's own, anyone else's is a 404.
func (s *Service) Get(ctx context.Context, studentID, id uuid.UUID) (domain.Certificate, error) {
	c, err := found(s.repo.Get(ctx, id))
	if err == nil && c.StudentID != studentID {
		return domain.Certificate{}, domain.ErrCertificateNotFound
	}
	return c, err
}

// Verify is GET /certificates/verify/{code}: public, so a third party can
// check a certificate.
func (s *Service) Verify(ctx context.Context, code string) (domain.Certificate, error) {
	code = strings.ToUpper(strings.TrimSpace(code))
	if len(code) == 0 || len(code) > 32 {
		return domain.Certificate{}, domain.ErrCertificateNotFound
	}
	return found(s.repo.ByCode(ctx, code))
}

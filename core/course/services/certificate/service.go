package certificate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	certificaterepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/certificate"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Outcome says what Issue did, so the relay handler and tests can tell a
// first issuance from a replay from a deliberate skip.
type Outcome string

const (
	OutcomeIssued        Outcome = "issued"
	OutcomeAlreadyIssued Outcome = "already_issued"
	// OutcomeSkipped means the event can never produce a certificate (no such
	// enrollment, a withdrawn one, or a student_id that does not match it).
	// Retrying cannot change that, so the handler logs the reason and
	// acknowledges the event instead of failing it.
	OutcomeSkipped Outcome = "skipped"
)

type Service struct {
	repo *certificaterepo.Repository
}

func NewService(repo *certificaterepo.Repository) *Service { return &Service{repo: repo} }

// issued is what the issuing step stores and returns.
type issued struct {
	Outcome Outcome
	Event   *eventflow.EventInput
}

// DoIssue is the database step of IssueCertificateWorkflow: it issues the
// certificate for one completed enrollment in one step.Run and returns what
// it did and, for a first issuance, certificate_issued for the workflow to
// publish.
//
// It is idempotent: UNIQUE (enrollment_id) in the database is the guarantee (RFC
// §8.4, F13), so a duplicate or concurrent run returns OutcomeAlreadyIssued with
// no event, and Temporal retrying the activity gets its own result back.
//
// RFC §8.3/§8.4: a certificate is never revoked. If the enrollment has since
// moved off `completed` (a republish added lessons, assumption A5) the event
// still stands as the fact it reported, so an `active` enrollment is issued
// to like a `completed` one, and an existing certificate is never touched.
// A `withdrawn` enrollment never completed (the status/timestamp CHECKs and
// Withdraw's guard make completed -> withdrawn unreachable), so an event for
// one is inconsistent and is skipped with a logged reason, not issued.
func (s *Service) DoIssue(ctx context.Context, f step.Flow, enrollmentID, studentID uuid.UUID) (Outcome, *eventflow.EventInput, error) {
	out, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (issued, error) {
		o, ev, err := s.issueForCompletion(ctx, tx, f, enrollmentID, studentID)
		return issued{Outcome: o, Event: ev}, err
	})
	return out.Outcome, out.Event, err
}

func (s *Service) issueForCompletion(ctx context.Context, tx *gorm.DB, f step.Flow, enrollmentID, studentID uuid.UUID) (Outcome, *eventflow.EventInput, error) {
	src, err := s.repo.LoadEnrollmentSource(ctx, tx, enrollmentID)
	if errors.Is(err, certificaterepo.ErrEnrollmentNotFound) {
		slog.Warn("certificate not issued: enrollment does not exist; event acknowledged",
			slog.String("enrollment_id", enrollmentID.String()))
		return OutcomeSkipped, nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	if src.StudentID != studentID {
		slog.Warn("certificate not issued: event student_id does not match the enrollment; event acknowledged",
			slog.String("enrollment_id", enrollmentID.String()))
		return OutcomeSkipped, nil, nil
	}
	if src.Status == "withdrawn" {
		slog.Warn("certificate not issued: enrollment is withdrawn; event acknowledged",
			slog.String("enrollment_id", enrollmentID.String()))
		return OutcomeSkipped, nil, nil
	}
	if src.Title == nil {
		return "", nil, fmt.Errorf("certificate: course %s has no version to take a title from", src.CourseID)
	}

	// Cheap pre-check so a replay does not burn a random code or a name
	// lookup; the ON CONFLICT below is what makes it correct under races.
	if exists, err := s.exists(ctx, tx, enrollmentID); err != nil {
		return "", nil, err
	} else if exists {
		return OutcomeAlreadyIssued, nil, nil
	}

	// The name is a snapshot (RFC §5.3.4). instructor_mirror is fed by
	// identity events, which can in principle be handled after this one; an
	// error here makes the relay retry rather than issue a nameless certificate.
	name, err := s.repo.StudentName(ctx, tx, src.StudentID)
	if err != nil {
		return "", nil, err
	}
	code, err := domain.NewVerificationCode()
	if err != nil {
		return "", nil, fmt.Errorf("generate verification code: %w", err)
	}
	cert := &domain.Certificate{
		ID:               uuid.Must(uuid.NewV7()),
		EnrollmentID:     enrollmentID,
		StudentID:        src.StudentID,
		CourseID:         src.CourseID,
		CourseVersionID:  src.VersionID,
		VerificationCode: code,
		StudentName:      name,
		CourseTitle:      *src.Title,
	}
	issuedAt, inserted, err := s.repo.InsertIfAbsent(ctx, tx, cert)
	if err != nil {
		return "", nil, err
	}
	if !inserted {
		return OutcomeAlreadyIssued, nil, nil
	}
	// Described in the same transaction as the row, and only on the inserting
	// path: a replay or a concurrent run that lost the race has no event, so the
	// event exists once per certificate. The verification code is not part of the
	// payload (it is a bearer token).
	ev, err := f.Event(ctx, tx, domain.EventCertificateIssued, "enrollment", enrollmentID, domain.CertificateIssuedPayload{
		CertificateID: cert.ID, EnrollmentID: enrollmentID, StudentID: cert.StudentID,
		CourseID: cert.CourseID, CourseTitle: cert.CourseTitle, IssuedAt: issuedAt,
	}, nil)
	if err != nil {
		return "", nil, fmt.Errorf("describe %s: %w", domain.EventCertificateIssued, err)
	}
	return OutcomeIssued, &ev, nil
}

func (s *Service) exists(ctx context.Context, tx *gorm.DB, enrollmentID uuid.UUID) (bool, error) {
	var n int64
	if err := tx.WithContext(ctx).Raw(`SELECT count(*) FROM certificates WHERE enrollment_id = ?`, enrollmentID).
		Row().Scan(&n); err != nil {
		return false, fmt.Errorf("check certificate for enrollment %s: %w", enrollmentID, err)
	}
	return n > 0, nil
}

func (s *Service) ListMine(ctx context.Context, studentID uuid.UUID) ([]domain.Certificate, error) {
	list, err := s.repo.ListByStudent(ctx, studentID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return list, nil
}

// GetByID is owner-only. Another student's certificate answers exactly like
// an unknown id (404 not_found, DR-022), so ids cannot be probed.
func (s *Service) GetByID(ctx context.Context, studentID, id uuid.UUID) (*domain.Certificate, error) {
	c, err := s.repo.GetOwned(ctx, studentID, id)
	if errors.Is(err, certificaterepo.ErrNotFound) {
		return nil, apperrors.ErrNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return c, nil
}

// Verify backs the public endpoint. A malformed code is rejected before any
// query; an unknown well-formed one is a 404.
func (s *Service) Verify(ctx context.Context, code string) (*domain.Certificate, error) {
	if !domain.VerificationCodePattern.MatchString(code) {
		return nil, apperrors.ErrValidation.Wrap(errors.New("verification code is malformed"))
	}
	c, err := s.repo.GetByCode(ctx, code)
	if errors.Is(err, certificaterepo.ErrNotFound) {
		return nil, apperrors.ErrNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return c, nil
}

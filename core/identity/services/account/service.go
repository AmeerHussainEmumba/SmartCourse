// Package account is signup, the verification link and password reset
// (sequence doc, flows 1 and 4). Signup, resend and reset are direct
// transactions in identity; clicking the verification link sets the password
// and name and starts ActivateUserWorkflow, because the other services must
// learn about the user.
//
// Answers that could tell whether an email exists are the same for every
// address: 202, no body that differs.
package account

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	sessionrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/session"
	userrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/ratelimit"
)

// emailPerAddressLimit caps the mails sent for one address on anonymous
// requests (signup, resend, reset). Past it nothing is sent, silently.
var emailPerAddressLimit = ratelimit.PerHour(5)

// Activation is the result of clicking the link.
type Activation int

const (
	// Activated: the account is active; the client logs in (200).
	Activated Activation = iota
	// BeingActivated: the workflow is still running after about 5 seconds; it
	// finishes on its own, and the sweeper restarts it if it never started (202).
	BeingActivated
)

// Service runs the account flows.
type Service struct {
	users    *userrepo.Repository
	sessions *sessionrepo.Repository
	entries  *auth.Entries
	limiter  *ratelimit.Limiter
	queue    linkmail.Enqueuer
	runner   eventflow.Runner
	argon    config.Argon2Config
	gate     *auth.ArgonGate
	now      func() time.Time
}

// NewService returns the account service. gate is the pool that hashes new
// passwords, apart from the login pool.
func NewService(db *gorm.DB, entries *auth.Entries, authRedis *redis.Client, queue linkmail.Enqueuer, runner eventflow.Runner, argon config.Argon2Config, gate *auth.ArgonGate) *Service {
	return &Service{
		users: userrepo.New(db), sessions: sessionrepo.New(db), entries: entries, limiter: ratelimit.New(authRedis),
		queue: queue, runner: runner, argon: argon, gate: gate, now: time.Now,
	}
}

// Register saves a signup: a pending user with only an email, and a 1-day
// link, in one transaction; the mail is queued after the commit. A repeat for a
// pending address replaces the link; an active, suspended or deleted-and-taken
// address gets nothing. The caller always answers 202.
func (s *Service) Register(ctx context.Context, email string) error {
	email = normalize(email)
	if !s.budget(ctx, "signup", email) {
		return nil // past the address's budget: nothing changes, the answer is the same
	}
	var token string
	err := s.users.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.users.WithTx(tx)
		id, send, err := s.pendingUser(ctx, repo, email)
		if err != nil || !send {
			return err
		}
		var lerr error
		token, lerr = s.newLink(ctx, repo, userrepo.VerificationLinks, id)
		return lerr
	})
	if err != nil {
		return apperrors.ErrUnavailable.Wrap(err)
	}
	s.send(ctx, mail.Link{Kind: mail.KindVerify, Email: email, Token: token})
	return nil
}

// pendingUser saves a new pending user for email, or finds the pending signup
// that already holds it; send is false when the address belongs to an account
// that gets no link. The signup cleanup may delete the holder between the
// refused insert and the read: the insert is then tried once more.
func (s *Service) pendingUser(ctx context.Context, repo *userrepo.Repository, email string) (id uuid.UUID, send bool, err error) {
	for attempt := 0; ; attempt++ {
		id = uuid.Must(uuid.NewV7())
		err = repo.InsertPending(ctx, id, email)
		if err == nil {
			return id, true, nil
		}
		if !errors.Is(err, userrepo.ErrEmailTaken) {
			return uuid.Nil, false, err
		}
		u, err := repo.ByEmail(ctx, email, userrepo.ForUpdate)
		if errors.Is(err, userrepo.ErrNotFound) && attempt == 0 {
			continue // the holder was deleted since the insert: insert again
		}
		if err != nil {
			return uuid.Nil, false, err
		}
		if u.Status != domain.StatusPending || u.PasswordHash != nil {
			return uuid.Nil, false, nil // nothing to send; the answer stays the same
		}
		return u.ID, true, nil
	}
}

// Resend replaces the link of a pending signup and restarts its day.
func (s *Service) Resend(ctx context.Context, email string) error {
	email = normalize(email)
	if !s.budget(ctx, "resend", email) {
		return nil
	}
	var token string
	err := s.users.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.users.WithTx(tx)
		u, err := repo.ByEmail(ctx, email, userrepo.ForUpdate)
		if errors.Is(err, userrepo.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if u.Status != domain.StatusPending || u.PasswordHash != nil {
			return nil
		}
		token, err = s.newLink(ctx, repo, userrepo.VerificationLinks, u.ID)
		return err
	})
	if err != nil {
		return apperrors.ErrUnavailable.Wrap(err)
	}
	s.send(ctx, mail.Link{Kind: mail.KindVerify, Email: email, Token: token})
	return nil
}

// Verify is the click on the verification link: it saves the password hash and
// name (only someone with the inbox can), then starts the activation workflow
// with the user id alone (the password never enters Temporal) and waits about
// 5 seconds for it.
//
// The link is deleted by the activation step, not here, so a second click on
// the same link while activation runs joins it (and answers 202 or 200) instead
// of failing. A second click never changes the password already set.
func (s *Service) Verify(ctx context.Context, token, password, fullName string) (Activation, error) {
	// The binding's min=1 counts spaces: a name of spaces only would be stored
	// as "" once trimmed.
	fullName = strings.TrimSpace(fullName)
	if fullName == "" {
		return 0, apperrors.ErrValidation.Wrap(errors.New("full_name is empty"))
	}
	tokenHash := auth.HashOpaqueToken(token)
	found, err := s.users.FindLink(ctx, userrepo.VerificationLinks, tokenHash)
	if err != nil {
		if errors.Is(err, userrepo.ErrNotFound) {
			return 0, domain.ErrLinkInvalid
		}
		return 0, mapErr(err)
	}
	hash, err := s.gate.Hash(ctx, s.argon, password)
	if err != nil {
		return 0, argonErr(err)
	}
	var userID uuid.UUID
	err = s.users.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.users.WithTx(tx)
		// The user row first, then the link: the order of every identity flow.
		u, err := repo.ByID(ctx, found.UserID, userrepo.ForUpdate)
		if errors.Is(err, userrepo.ErrNotFound) {
			return domain.ErrLinkInvalid // the signup was cleaned up meanwhile
		}
		if err != nil {
			return err
		}
		link, err := repo.LockLink(ctx, userrepo.VerificationLinks, u.ID, tokenHash)
		if errors.Is(err, userrepo.ErrNotFound) {
			return domain.ErrLinkInvalid // replaced or used meanwhile
		}
		if err != nil {
			return err
		}
		if u.Status != domain.StatusPending {
			return domain.ErrLinkInvalid
		}
		if u.PasswordHash == nil && !s.now().Before(link.CreatedAt.Add(domain.VerificationLinkTTL)) {
			return domain.ErrLinkExpired // the cleanup job removes the signup
		}
		userID = u.ID
		if u.PasswordHash != nil {
			return nil // a second click: join the activation
		}
		return repo.SetCredentials(ctx, u.ID, hash, fullName)
	})
	if err != nil {
		return 0, mapErr(err)
	}
	_, err = s.runner.Run(ctx, identityflow.ActivateWorkflowName, identityflow.ActivateWorkflowID(userID), identityflow.ActivateInput{UserID: userID})
	switch {
	case errors.Is(err, eventflow.ErrStillRunning):
		return BeingActivated, nil
	case err != nil:
		return 0, err
	}
	return Activated, nil
}

// RequestReset replaces the active user's reset link and queues the mail. Any
// other address gets nothing; the caller always answers 202.
func (s *Service) RequestReset(ctx context.Context, email string) error {
	email = normalize(email)
	if !s.budget(ctx, "reset", email) {
		return nil
	}
	var token string
	err := s.users.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.users.WithTx(tx)
		u, err := repo.ByEmail(ctx, email, userrepo.ForUpdate)
		if errors.Is(err, userrepo.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if u.Status != domain.StatusActive {
			return nil
		}
		token, err = s.newLink(ctx, repo, userrepo.ResetLinks, u.ID)
		return err
	})
	if err != nil {
		return apperrors.ErrUnavailable.Wrap(err)
	}
	s.send(ctx, mail.Link{Kind: mail.KindReset, Email: email, Token: token})
	return nil
}

// ConfirmReset sets a new password and ends every session of the user: the
// session entries are deleted (and confirmed by the standby) before the
// transaction commits; if Redis cannot confirm, nothing changes (503).
func (s *Service) ConfirmReset(ctx context.Context, token, newPassword string) error {
	tokenHash := auth.HashOpaqueToken(token)
	found, err := s.users.FindLink(ctx, userrepo.ResetLinks, tokenHash)
	if err != nil {
		if errors.Is(err, userrepo.ErrNotFound) {
			return domain.ErrLinkInvalid
		}
		return mapErr(err)
	}
	hash, err := s.gate.Hash(ctx, s.argon, newPassword)
	if err != nil {
		return argonErr(err)
	}
	err = s.users.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.users.WithTx(tx)
		// The user row first, then the link: the order of every identity flow.
		u, err := repo.ByID(ctx, found.UserID, userrepo.ForUpdate)
		if errors.Is(err, userrepo.ErrNotFound) {
			return domain.ErrLinkInvalid
		}
		if err != nil {
			return err
		}
		link, err := repo.LockLink(ctx, userrepo.ResetLinks, u.ID, tokenHash)
		if errors.Is(err, userrepo.ErrNotFound) {
			return domain.ErrLinkInvalid
		}
		if err != nil {
			return err
		}
		if u.Status != domain.StatusActive || !s.now().Before(link.CreatedAt.Add(domain.ResetLinkTTL)) {
			return domain.ErrLinkInvalid
		}
		sessions := s.sessions.WithTx(tx)
		ids, err := sessions.IDsOfUser(ctx, u.ID)
		if err != nil {
			return err
		}
		if err := s.entries.DeleteSessions(ctx, ids...); err != nil {
			return err
		}
		if err := repo.SetPassword(ctx, u.ID, hash); err != nil {
			return err
		}
		if err := repo.DeleteLink(ctx, userrepo.ResetLinks, u.ID); err != nil {
			return err
		}
		return sessions.DeleteOfUser(ctx, u.ID)
	})
	return mapErr(err)
}

// newLink saves a fresh link of kind t for the user and returns its token.
func (s *Service) newLink(ctx context.Context, repo *userrepo.Repository, t userrepo.LinkTable, userID uuid.UUID) (string, error) {
	raw, hash, err := auth.GenerateOpaqueToken()
	if err != nil {
		return "", err
	}
	return raw, repo.ReplaceLink(ctx, t, userID, hash)
}

// budget takes one unit of the address's mail budget for scope and reports
// whether it allowed the request. It is checked before any link is replaced.
func (s *Service) budget(ctx context.Context, scope, email string) bool {
	return s.limiter.Allow(ctx, ratelimit.AccountKey("email:"+scope, email), emailPerAddressLimit) == nil
}

// send queues a link mail if there is one. A queue failure is logged, not
// answered: the answer must not differ by address, and the user can ask for
// the link again.
func (s *Service) send(ctx context.Context, l mail.Link) {
	if l.Token == "" {
		return
	}
	if err := linkmail.QueueLink(ctx, s.queue, l); err != nil {
		slog.ErrorContext(ctx, "link mail not queued", slog.String("kind", string(l.Kind)), slog.Any("error", err))
	}
}

func normalize(email string) string { return strings.ToLower(strings.TrimSpace(email)) }

func mapErr(err error) error {
	var ae *apperrors.AppError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &ae):
		return ae
	case errors.Is(err, auth.ErrNotConfirmed):
		slog.Error("auth Redis standby did not confirm a delete", slog.Bool("alert", true))
		return domain.ErrAuthStoreUnconfirmed
	}
	return apperrors.ErrUnavailable.Wrap(err)
}

func argonErr(err error) error {
	if errors.Is(err, auth.ErrArgonBusy) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return apperrors.ErrUnavailable.Wrap(err)
	}
	return apperrors.ErrInternal.Wrap(err)
}

// WithLimiter sets the rate limiter (identity-api's: the queues-and-rate-limits
// Redis, with the in-process fallback for login).
func (s *Service) WithLimiter(l *ratelimit.Limiter) *Service {
	s.limiter = l
	return s
}

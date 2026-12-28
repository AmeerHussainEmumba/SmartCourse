// Package user is the signed-in user's view of themselves, the admin's user
// list and role change, the two workflow steps identity owns (ActivateUser,
// ChangeRole), the first-admin bootstrap and the signup cleanup (sequence doc,
// flows 1, 3 and 5).
package user

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	userrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Flows is what the user service runs its flows with: start without waiting
// and look up (the role change and its status read, the activation sweeper),
// and wait (the identity-admin bootstrap only). eventflow.TemporalRunner is one.
type Flows interface {
	eventflow.Runner
	eventflow.Async
}

// Service runs the user flows.
type Service struct {
	users   *userrepo.Repository
	entries *auth.Entries
	runner  Flows
	now     func() time.Time
}

// NewService returns the user service. runner may be nil for a caller that
// runs only the steps (the internal API).
func NewService(db *gorm.DB, entries *auth.Entries, runner Flows) *Service {
	return &Service{users: userrepo.New(db), entries: entries, runner: runner, now: time.Now}
}

// Me reads the caller.
func (s *Service) Me(ctx context.Context, userID uuid.UUID) (domain.User, error) {
	u, err := s.users.ByID(ctx, userID, userrepo.NoLock)
	if errors.Is(err, userrepo.ErrNotFound) {
		return domain.User{}, domain.ErrUserNotFound
	}
	if err != nil {
		return domain.User{}, apperrors.ErrUnavailable.Wrap(err)
	}
	return u, nil
}

// List is GET /admin/users: a page of users that are not pending.
func (s *Service) List(ctx context.Context, f userrepo.ListFilter) ([]domain.User, error) {
	list, err := s.users.List(ctx, f)
	if err != nil {
		return nil, apperrors.ErrUnavailable.Wrap(err)
	}
	return list, nil
}

// RoleChange is what ChangeRole did: Started false means the user already had
// that role and status (nothing to do, User is them); Started true means
// ChangeRoleWorkflow runs under RequestID.
type RoleChange struct {
	User      domain.User
	Started   bool
	RequestID uuid.UUID
}

// ChangeRole is PATCH /admin/users/{id}/role by the admin actor. The cheap
// checks answer at once (an unknown role, a missing or pending user). A change
// that changes nothing answers at once with the user. Otherwise
// ChangeRoleWorkflow starts (role-change-REQUESTID, the target's id in its memo)
// with the admin's id, which its deciding step checks again, and the call
// returns without waiting (owner decision 2026-12-28); RoleChangeStatus reads
// the outcome.
func (s *Service) ChangeRole(ctx context.Context, requestID uuid.UUID, actor, target uuid.UUID, role domain.Role, status domain.Status) (RoleChange, error) {
	if actor == uuid.Nil {
		return RoleChange{}, domain.ErrNotAuthorized
	}
	if _, ok := role.ID(); !ok {
		return RoleChange{}, domain.ErrUnknownRole
	}
	u, err := s.Me(ctx, target)
	if err != nil {
		return RoleChange{}, err
	}
	if u.Status == domain.StatusPending {
		return RoleChange{}, domain.ErrUserNotFound // not a user anyone else knows yet
	}
	if u.Role == role && u.Status == status {
		return RoleChange{User: u}, nil
	}
	if s.runner == nil {
		return RoleChange{}, apperrors.ErrUnavailable
	}
	in := identityflow.RoleChangeInput{ActorID: actor, TargetUserID: target, Role: string(role), Status: string(status)}
	memo := eventflow.WithMemo(map[string]any{identityflow.RoleChangeMemoTarget: target.String()})
	if err := s.runner.Start(ctx, identityflow.RoleChangeWorkflowName, identityflow.RoleChangeWorkflowID(requestID.String()), in, memo); err != nil {
		return RoleChange{}, err
	}
	return RoleChange{User: u, Started: true, RequestID: requestID}, nil
}

// Role-change request states (RoleChangeView.State).
const (
	RequestPending   = "pending"
	RequestCompleted = "completed"
	RequestRejected  = "rejected"
	RequestFailed    = "failed"
)

// CodeWorkflowFailed is the reason of a role change whose workflow ended
// without finishing (failed, terminated, timed out). The change may or may not
// have committed; the status read shows the user's role and status now.
const CodeWorkflowFailed = "workflow_failed"

const msgRoleChangeFailed = "The request did not finish; the user's current role is shown."

// RoleChangeView is how a role-change request stands: State, the refusal
// (Reason, Message) when rejected or failed, and the user now when completed or
// failed.
type RoleChangeView struct {
	State   string
	Reason  string
	Message string
	User    domain.User
}

// errRoleChangeNotFound answers a request id that is not a role change of
// that user.
var errRoleChangeNotFound = apperrors.New(404, "not_found", "Role change not found.")

// RoleChangeStatus is GET /admin/users/{id}/role-changes/{requestId}, the
// status read of ChangeRole. It looks the run up in Temporal (no row records a
// request): pending while it runs, completed with the user's role and status
// now, rejected with the deciding step's refusal, failed (with the user's role and
// status now) if it ended any other way. A request id that names no role change of this user (another
// user's, or none) is a 404, and so is one older than the namespace's
// retention.
func (s *Service) RoleChangeStatus(ctx context.Context, target, requestID uuid.UUID) (RoleChangeView, error) {
	if s.runner == nil {
		return RoleChangeView{}, apperrors.ErrUnavailable
	}
	st, err := s.runner.Lookup(ctx, identityflow.RoleChangeWorkflowID(requestID.String()))
	if err != nil {
		return RoleChangeView{}, apperrors.ErrUnavailable.Wrap(err)
	}
	if st.State == eventflow.FlowNotFound || st.Memo[identityflow.RoleChangeMemoTarget] != target.String() {
		return RoleChangeView{}, errRoleChangeNotFound
	}
	switch st.State {
	case eventflow.FlowRunning:
		return RoleChangeView{State: RequestPending}, nil
	case eventflow.FlowRejected:
		v := RoleChangeView{State: RequestRejected}
		if st.Rejection != nil {
			v.Reason, v.Message = st.Rejection.Code, st.Rejection.Message
		}
		return v, nil
	}
	u, err := s.Me(ctx, target)
	if err != nil {
		return RoleChangeView{}, err
	}
	if st.State == eventflow.FlowFailed {
		// The workflow can fail after its step committed (a later step or the
		// publish hand-off), so do not claim nothing changed: show the user as
		// they are now and let the admin decide whether to ask again.
		return RoleChangeView{State: RequestFailed, Reason: CodeWorkflowFailed, Message: msgRoleChangeFailed, User: u}, nil
	}
	return RoleChangeView{State: RequestCompleted, User: u}, nil
}

// DoActivate is the ActivateUser step (the deciding and only step of
// ActivateUserWorkflow): one transaction locks the user, checks it is still
// pending with a password, sets it active, deletes the used link, and describes
// identity.user_activated with the full row. An already active user changes
// nothing and describes no event (a repeated start).
func (s *Service) DoActivate(ctx context.Context, f step.Flow, userID uuid.UUID) (*eventflow.EventInput, error) {
	return step.Run(ctx, s.users.DB(), f, func(tx *gorm.DB) (*eventflow.EventInput, error) {
		repo := s.users.WithTx(tx)
		u, err := repo.ByID(ctx, userID, userrepo.ForUpdate)
		if errors.Is(err, userrepo.ErrNotFound) {
			return nil, domain.ErrUserNotFound
		}
		if err != nil {
			return nil, err
		}
		switch {
		case u.Status == domain.StatusActive:
			return nil, nil
		case u.Status != domain.StatusPending || u.PasswordHash == nil:
			return nil, domain.ErrNotPending
		}
		if err := repo.SetStatus(ctx, u.ID, domain.StatusActive); err != nil {
			return nil, err
		}
		if err := repo.DeleteLink(ctx, userrepo.VerificationLinks, u.ID); err != nil {
			return nil, err
		}
		u.Status = domain.StatusActive
		ev, err := f.Event(ctx, tx, domain.EventUserActivated, domain.AggregateUser, u.ID, domain.StateOf(u), nil)
		if err != nil {
			return nil, err
		}
		return &ev, nil
	})
}

// RoleStep is DoChangeRole's result: what the workflow returns and the event.
type RoleStep struct {
	Result identityflow.RoleChanged
	Event  *eventflow.EventInput
}

// DoChangeRole is the ChangeRole step, the deciding step of a role change
// (sequence doc, flow 3). In one transaction it:
//  0. re-reads the acting admin's authorization entry before any lock: an admin
//     suspended, demoted or signed out everywhere since the request is refused
//     (409 not_authorized). An admin changing themselves is checked on their
//     locked user row instead (after step 1): this step deletes that very
//     entry, so a retry after an attempt that deleted it without committing
//     would otherwise refuse the admin. With no actor (the first-admin bootstrap) the only
//     change allowed is making the target an active admin while there is no
//     active admin, checked under the admin-set lock;
//  1. locks the set of active admins (so two admins cannot demote each other to
//     none), re-reads the acting admin's row under that lock (two admins
//     suspending or demoting each other at once: the second is refused), then
//     locks the user row FOR UPDATE (logins and refreshes of this user wait);
//  2. deletes the user's authorization entry and waits for the standby (if it
//     does not confirm, the step fails and is retried: nothing commits);
//  3. refuses if it would leave no active admin, updates the role and status,
//     and describes identity.user_role_changed.
//
// No entry is written: the next request rebuilds it under the lock, so no
// request ever runs with the old role.
func (s *Service) DoChangeRole(ctx context.Context, f step.Flow, in identityflow.RoleChangeInput) (RoleStep, error) {
	role, status := domain.Role(in.Role), domain.Status(in.Status)
	if _, ok := role.ID(); !ok {
		return RoleStep{}, domain.ErrUnknownRole
	}
	switch status {
	case domain.StatusActive, domain.StatusSuspended, domain.StatusDeleted:
	default:
		return RoleStep{}, apperrors.ErrValidation.Wrap(errors.New("status must be active, suspended or deleted"))
	}
	return step.Run(ctx, s.users.DB(), f, func(tx *gorm.DB) (RoleStep, error) {
		self := in.ActorID != uuid.Nil && in.ActorID == in.TargetUserID
		if in.ActorID != uuid.Nil && !self {
			if err := s.adminMayAct(ctx, in.ActorID); err != nil {
				return RoleStep{}, err
			}
		}
		repo := s.users.WithTx(tx)
		if err := repo.LockAdminSet(ctx); err != nil {
			return RoleStep{}, err
		}
		if in.ActorID != uuid.Nil && !self {
			// The check above ran before the lock: two admins suspending or
			// demoting each other at once both passed it. Every change to the
			// admin set holds this lock, so the actor's row read now is final
			// for this transaction: an actor the other change just suspended or
			// demoted is refused.
			if err := actorStillAdmin(ctx, repo, in.ActorID); err != nil {
				return RoleStep{}, err
			}
		}
		u, err := repo.ByID(ctx, in.TargetUserID, userrepo.ForUpdate)
		if errors.Is(err, userrepo.ErrNotFound) {
			return RoleStep{}, domain.ErrUserNotFound
		}
		if err != nil {
			return RoleStep{}, err
		}
		if self && (u.Role != domain.RoleAdmin || u.Status != domain.StatusActive) {
			// An admin changing themselves: their entry is the one this step
			// deletes, so an attempt retried after deleting it but not
			// committing would find none. The locked row, the source the entry
			// is rebuilt from, decides instead.
			return RoleStep{}, domain.ErrNotAuthorized
		}
		if u.Status == domain.StatusPending {
			return RoleStep{}, domain.ErrNotPending
		}
		res := identityflow.RoleChanged{PreviousRole: string(u.Role), PreviousStatus: string(u.Status), Role: string(role), Status: string(status)}
		if u.Role == role && u.Status == status {
			return RoleStep{Result: res}, nil
		}
		if in.ActorID == uuid.Nil {
			if role != domain.RoleAdmin || status != domain.StatusActive {
				return RoleStep{}, domain.ErrNotAuthorized
			}
			n, err := repo.CountActiveAdmins(ctx)
			if err != nil {
				return RoleStep{}, err
			}
			if n > 0 {
				return RoleStep{}, domain.ErrNotAuthorized // only the first admin is made without an actor
			}
		}
		if u.Status == domain.StatusDeleted && status != domain.StatusDeleted {
			taken, err := repo.EmailTakenByOther(ctx, u.ID, u.Email)
			if err != nil {
				return RoleStep{}, err
			}
			if taken {
				return RoleStep{}, domain.ErrEmailTaken
			}
		}
		if u.Role == domain.RoleAdmin && u.Status == domain.StatusActive && (role != domain.RoleAdmin || status != domain.StatusActive) {
			n, err := repo.CountActiveAdmins(ctx)
			if err != nil {
				return RoleStep{}, err
			}
			if n <= 1 {
				return RoleStep{}, domain.ErrLastAdmin
			}
		}
		if err := s.entries.DeleteUser(ctx, u.ID); err != nil {
			if errors.Is(err, auth.ErrNotConfirmed) {
				slog.ErrorContext(ctx, "auth Redis standby did not confirm a role change's delete", slog.Bool("alert", true))
			}
			return RoleStep{}, err
		}
		if err := repo.SetRole(ctx, u.ID, role); err != nil {
			return RoleStep{}, err
		}
		if err := repo.SetStatus(ctx, u.ID, status); err != nil {
			return RoleStep{}, err
		}
		u.Role, u.Status = role, status
		ev, err := f.Event(ctx, tx, domain.EventUserRoleChanged, domain.AggregateUser, u.ID, domain.StateOf(u), nil)
		if err != nil {
			return RoleStep{}, err
		}
		res.Changed = true
		return RoleStep{Result: res, Event: &ev}, nil
	})
}

// actorStillAdmin reads the acting admin's row under the admin-set lock: it
// must exist and be an active admin. No row lock is taken: the admin-set lock
// already keeps every role or status change of an admin out until commit.
func actorStillAdmin(ctx context.Context, repo *userrepo.Repository, actor uuid.UUID) error {
	a, err := repo.ByID(ctx, actor, userrepo.NoLock)
	if errors.Is(err, userrepo.ErrNotFound) {
		return domain.ErrNotAuthorized
	}
	if err != nil {
		return err
	}
	if a.Role != domain.RoleAdmin || a.Status != domain.StatusActive {
		return domain.ErrNotAuthorized
	}
	return nil
}

// adminMayAct re-reads the acting admin's authorization entry (the deciding
// step's check): it must exist and say an active admin. It runs before any
// lock.
func (s *Service) adminMayAct(ctx context.Context, actor uuid.UUID) error {
	e, found, err := s.entries.ReadUser(ctx, actor)
	if err != nil {
		return err
	}
	role, status := e.Role, e.Status
	if !found {
		// A missing entry (a flush, or a role change that deleted it): identity
		// reads its own row, as its middleware's fallback does. The row is what
		// the entry is rebuilt from, so the answer is the same.
		u, err := s.users.ByID(ctx, actor, userrepo.NoLock)
		if errors.Is(err, userrepo.ErrNotFound) || errors.Is(err, domain.ErrUserNotFound) {
			return domain.ErrNotAuthorized
		}
		if err != nil {
			return err
		}
		role, status = string(u.Role), string(u.Status)
	}
	if status != string(domain.StatusActive) || role != string(domain.RoleAdmin) {
		return domain.ErrNotAuthorized
	}
	return nil
}

// Bootstrap creates the first admin (identity-admin CLI): with no active admin
// yet, it saves a pending user with the given password and name (no link is
// needed) and runs BootstrapAdminWorkflow (activate, then make admin). Run
// again, it finds the admin and changes nothing. hash is the argon2id hash of
// the password, made by the caller.
func (s *Service) Bootstrap(ctx context.Context, email, hash, name string) (uuid.UUID, bool, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	var id uuid.UUID
	created := false
	err := s.users.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.users.WithTx(tx)
		if err := repo.LockAdminSet(ctx); err != nil {
			return err
		}
		u, err := repo.ByEmail(ctx, email, userrepo.ForUpdate)
		switch {
		case err == nil && u.Role == domain.RoleAdmin && u.Status == domain.StatusActive:
			id = u.ID
			return nil // the admin exists: confirm
		case err == nil && u.Status == domain.StatusPending && u.PasswordHash != nil:
			// Pending with a password and no verification link is a user this CLI
			// saved (a clicked signup keeps its link until activated, and the
			// sweeper restarts only those): a bootstrap that stopped halfway,
			// resume it. A clicked signup is someone else's account.
			hasLink, err := repo.HasLink(ctx, userrepo.VerificationLinks, u.ID)
			if err != nil {
				return err
			}
			if hasLink {
				return ErrEmailInUse
			}
			// Another admin became active meanwhile: the promotion would be
			// refused after the activation committed, so refuse here, as a
			// fresh bootstrap does.
			n, err := repo.CountActiveAdmins(ctx)
			if err != nil {
				return err
			}
			if n > 0 {
				return ErrAdminExists
			}
			id = u.ID
			return nil
		case err == nil:
			return ErrEmailInUse
		case !errors.Is(err, userrepo.ErrNotFound):
			return err
		}
		n, err := repo.CountActiveAdmins(ctx)
		if err != nil {
			return err
		}
		if n > 0 {
			return ErrAdminExists
		}
		id, created = uuid.Must(uuid.NewV7()), true
		return repo.InsertVerified(ctx, id, email, hash, name)
	})
	if err != nil {
		return uuid.Nil, false, err
	}
	if _, err := s.runner.Run(ctx, identityflow.BootstrapAdminWorkflowName, identityflow.BootstrapWorkflowID(id), identityflow.BootstrapInput{UserID: id}); err != nil {
		return id, created, err
	}
	return id, created, nil
}

// ErrEmailInUse is Bootstrap's refusal when the email belongs to an account
// that is not the admin: the bootstrap never promotes or changes someone else's
// account.
var ErrEmailInUse = errors.New("identity: that email belongs to another account; the bootstrap does not change it")

// ErrAdminExists is Bootstrap's refusal when an active admin exists and the
// email is not theirs: the bootstrap only creates the first admin.
var ErrAdminExists = errors.New("identity: an active admin already exists; the bootstrap only creates the first one")

// CleanupExpiredSignups deletes signups whose link is more than 1 day old
// (identity-worker's job). The other services never heard of them.
func (s *Service) CleanupExpiredSignups(ctx context.Context, limit int) (int64, error) {
	return s.users.DeleteExpiredSignups(ctx, s.now().Add(-domain.VerificationLinkTTL), limit)
}

// RestartStuckActivations starts activation again for users who clicked the
// link but are still pending, once the link is older than
// domain.ActivationRestartGrace (identity-worker's job). The workflow id names
// the user, so a run still going is joined. A first admin saved by the
// identity-admin CLI has no link and is never picked up: only the CLI's
// bootstrap activates it (and makes it an admin).
//
// It returns how many stuck users it found (at most limit), also when starting
// one of them failed: that is the identity_pending_users_stale reading. Only a
// failed read returns 0 with the error.
func (s *Service) RestartStuckActivations(ctx context.Context, limit int) (int, error) {
	ids, err := s.users.StuckActivations(ctx, s.now().Add(-domain.ActivationRestartGrace), limit)
	if err != nil {
		return 0, err
	}
	for _, id := range ids {
		if err := s.runner.Start(ctx, identityflow.ActivateWorkflowName, identityflow.ActivateWorkflowID(id), identityflow.ActivateInput{UserID: id}, eventflow.RetryFailedRuns()); err != nil {
			return len(ids), err
		}
	}
	return len(ids), nil
}

// PruneResetLinks deletes reset links past their lifetime.
func (s *Service) PruneResetLinks(ctx context.Context) (int64, error) {
	return s.users.DeleteExpiredResetLinks(ctx, s.now().Add(-domain.ResetLinkTTL))
}

//go:build integration

// What this file checks (ADR-0038 (b)), against real Postgres and Redis: the API
// saves a user as pending with its verification token and starts the activation
// workflow with the user id alone; a start that fails answers 503 and leaves the
// pending row for the sweeper; a repeated registration for a pending email gives
// the same answer without a new row or a reset email; a pending user cannot log
// in; the sweeper starts the workflow for the right users only; the bootstrap
// command resumes an unfinished run.
package identity_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identitytest"
)

// startRecord is one start of an activation workflow.
type startRecord struct {
	WorkflowName string
	WorkflowID   string
	Input        any
}

// recordingRunner wraps the in-process runner: it records every start, can refuse
// them (Temporal unreachable), and can hold them (the workflow has been started
// but has not run yet), which is the state the API leaves a pending user in.
type recordingRunner struct {
	eventflow.Runner
	inline eventflow.Flows

	mu     sync.Mutex
	starts []startRecord
	fail   error
	hold   bool
}

func newRecordingRunner(svc *identity.Service) *recordingRunner {
	in := identitytest.NewInline(svc)
	return &recordingRunner{Runner: in, inline: in}
}

func (r *recordingRunner) Start(ctx context.Context, name, id string, in any, opts ...eventflow.StartOption) error {
	r.mu.Lock()
	r.starts = append(r.starts, startRecord{name, id, in})
	fail, hold := r.fail, r.hold
	r.mu.Unlock()
	if fail != nil {
		return fail
	}
	if hold {
		return nil
	}
	return r.inline.Start(ctx, name, id, in, opts...)
}

func (r *recordingRunner) recorded() []startRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]startRecord(nil), r.starts...)
}

func (r *recordingRunner) set(fail error, hold bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fail, r.hold = fail, hold
}

func pendingService(t *testing.T) (*identity.Service, *testenv.Env, *recordingRunner, *capturingEmailSender) {
	t.Helper()
	sender := &capturingEmailSender{}
	svc, env := newTestServiceWithEmail(t, sender)
	rr := newRecordingRunner(svc)
	svc.WithRunner(rr)
	return svc, env, rr, sender
}

func statusOf(t *testing.T, env *testenv.Env, email string) (id uuid.UUID, status string) {
	t.Helper()
	require.NoError(t, env.DB.Raw(`SELECT id, status FROM users WHERE email = ?`, email).Row().Scan(&id, &status))
	return id, status
}

func countRows(t *testing.T, env *testenv.Env, q string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, env.DB.Raw(q, args...).Row().Scan(&n))
	return n
}

var regReq = identity.RegisterRequest{Email: "pending@example.com", Password: "correct-horse-battery", FullName: "Pending User"}

// The registration saves the user as pending with its verification token, then
// starts the workflow with the user id alone: the email and the hash never reach
// Temporal. Until the workflow runs the user is pending.
func TestRegisterPublic_SavesAPendingUserAndStartsTheWorkflowWithOnlyTheUserID(t *testing.T) {
	svc, env, rr, sender := pendingService(t)
	rr.set(nil, true) // started, not run yet
	require.NoError(t, svc.RegisterPublic(context.Background(), regReq))

	id, status := statusOf(t, env, regReq.Email)
	require.Equal(t, "pending", status)
	require.Equal(t, 1, countRows(t, env, `SELECT count(*) FROM email_verification_tokens WHERE user_id = ?`, id))
	starts := rr.recorded()
	require.Len(t, starts, 1)
	require.Equal(t, "ActivateUserWorkflow", starts[0].WorkflowName)
	require.Equal(t, "activate-"+id.String(), starts[0].WorkflowID)
	raw, err := json.Marshal(starts[0].Input)
	require.NoError(t, err)
	require.JSONEq(t, `{"UserID":"`+id.String()+`"}`, string(raw), "nothing but the user id travels")
	require.Equal(t, 1, sender.EmailVerifySendCount(), "the verification email goes out once the start succeeded")
	require.Empty(t, rr.Runner.(interface{ Events() []eventflow.EventInput }).Events(), "no event before the workflow has run")

	// The workflow runs: the user is active and identity.user_registered is described.
	require.NoError(t, rr.inline.Start(context.Background(), starts[0].WorkflowName, starts[0].WorkflowID, starts[0].Input))
	_, status = statusOf(t, env, regReq.Email)
	require.Equal(t, "active", status)
	evs := rr.Runner.(interface{ Events() []eventflow.EventInput }).Events()
	require.Len(t, evs, 1)
	require.Equal(t, "identity.user_registered", evs[0].EventType)
}

// With Temporal unreachable the request answers 503 and the pending row stays; no
// verification email is sent yet. The sweeper then starts the activation.
func TestRegisterPublic_TemporalDown_Is503AndTheSweeperActivatesTheUser(t *testing.T) {
	svc, env, rr, sender := pendingService(t)
	rr.set(apperrors.ErrUnavailable, false)

	err := svc.RegisterPublic(context.Background(), regReq)
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, http.StatusServiceUnavailable, ae.HTTPStatus)
	id, status := statusOf(t, env, regReq.Email)
	require.Equal(t, "pending", status, "the saved user is left for the sweeper")
	require.Zero(t, sender.EmailVerifySendCount())

	rr.set(nil, false) // Temporal is back
	stale, started, err := svc.ActivatePendingUsers(context.Background(), 0, 10)
	require.NoError(t, err)
	require.Equal(t, int64(1), stale)
	require.Equal(t, 1, started)
	_, status = statusOf(t, env, regReq.Email)
	require.Equal(t, "active", status)
	_ = id
}

// A registration for an email that is already pending answers like any other (nil),
// adds no row, sends no reset email, and starts the activation again.
func TestRegisterPublic_PendingEmail_SameAnswerNoNewRowNoResetEmailAndRestartsTheActivation(t *testing.T) {
	svc, env, rr, sender := pendingService(t)
	rr.set(nil, true)
	require.NoError(t, svc.RegisterPublic(context.Background(), regReq))

	require.NoError(t, svc.RegisterPublic(context.Background(), regReq))

	require.Equal(t, 1, countRows(t, env, `SELECT count(*) FROM users WHERE email = ?`, regReq.Email))
	require.Empty(t, sender.PasswordResetToken(), "a pending account has no verified owner: no reset email")
	starts := rr.recorded()
	require.Len(t, starts, 2)
	require.Equal(t, starts[0].WorkflowID, starts[1].WorkflowID, "the same workflow id, so a run in flight is attached to")
}

// An existing active account keeps the reset-email behaviour (F-32).
func TestRegisterPublic_ActiveEmail_StillGetsAResetEmail(t *testing.T) {
	svc, _, _, sender := pendingService(t)
	require.NoError(t, svc.RegisterPublic(context.Background(), regReq)) // the inline runner activates at once
	require.NoError(t, svc.RegisterPublic(context.Background(), regReq))
	require.NotEmpty(t, sender.PasswordResetToken())
}

// A pending user cannot log in, and the answer is the one a wrong password gets.
func TestLogin_PendingUser_IsRefusedLikeAWrongPassword(t *testing.T) {
	svc, env, rr, _ := pendingService(t)
	rr.set(nil, true)
	require.NoError(t, svc.RegisterPublic(context.Background(), regReq))

	_, errPending := svc.Login(context.Background(), identity.LoginRequest{Email: regReq.Email, Password: regReq.Password})
	_, errWrong := svc.Login(context.Background(), identity.LoginRequest{Email: regReq.Email, Password: "definitely-wrong-pass"})
	pe, ok := apperrors.As(errPending)
	require.True(t, ok)
	we, _ := apperrors.As(errWrong)
	require.Equal(t, we.Code, pe.Code)
	require.Equal(t, we.HTTPStatus, pe.HTTPStatus)

	rr.set(nil, false)
	id, _ := statusOf(t, env, regReq.Email)
	require.NoError(t, rr.inline.Start(context.Background(), "ActivateUserWorkflow", "activate-"+id.String(), map[string]string{"UserID": id.String()}))
	_, err := svc.Login(context.Background(), identity.LoginRequest{Email: regReq.Email, Password: regReq.Password})
	require.NoError(t, err, "once active the same credentials log in")
}

func (f seededUsers) insert(t *testing.T, env *testenv.Env, email, status string, age time.Duration, verified bool) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	verifiedAt := "NULL"
	if verified {
		verifiedAt = "now()"
	}
	require.NoError(t, env.DB.Exec(
		`INSERT INTO users (id, email, password_hash, full_name, role, status, token_version, created_at, email_verified_at)
		 VALUES (?, ?, '$argon2id$stub', 'Seeded', 'student', ?, 1, now() - make_interval(secs => ?), `+verifiedAt+`)`,
		id, email, status, age.Seconds()).Error)
	return id
}

type seededUsers struct{}

// The sweeper starts the workflow for public registrations still pending past the
// grace period, oldest first, within the batch limit, and for nothing else: not a
// fresh pending user, not an active one, not a pending admin the bootstrap command
// saved (email already verified).
func TestActivatePendingUsers_GracePeriodScopeAndLimit(t *testing.T) {
	svc, env, rr, _ := pendingService(t)
	rr.set(nil, true) // record the starts, do not run them
	var s seededUsers
	oldest := s.insert(t, env, "oldest@example.com", "pending", 10*time.Minute, false)
	older := s.insert(t, env, "older@example.com", "pending", 5*time.Minute, false)
	s.insert(t, env, "fresh@example.com", "pending", 10*time.Second, false)
	s.insert(t, env, "active@example.com", "active", 10*time.Minute, false)
	s.insert(t, env, "bootstrap@example.com", "pending", 10*time.Minute, true)

	stale, started, err := svc.ActivatePendingUsers(context.Background(), time.Minute, 10)
	require.NoError(t, err)
	require.Equal(t, int64(2), stale, "the gauge counts the public pending users past the grace period")
	require.Equal(t, 2, started)
	starts := rr.recorded()
	require.Equal(t, "activate-"+oldest.String(), starts[0].WorkflowID, "oldest first")
	require.Equal(t, "activate-"+older.String(), starts[1].WorkflowID)

	rr.mu.Lock()
	rr.starts = nil
	rr.mu.Unlock()
	_, started, err = svc.ActivatePendingUsers(context.Background(), time.Minute, 1)
	require.NoError(t, err)
	require.Equal(t, 1, started, "the batch limit is honoured")
}

// A start that fails is logged and does not stop the others; the error comes back.
func TestActivatePendingUsers_OneFailedStartDoesNotStopTheRest(t *testing.T) {
	svc, env, rr, _ := pendingService(t)
	var s seededUsers
	s.insert(t, env, "a@example.com", "pending", 10*time.Minute, false)
	s.insert(t, env, "b@example.com", "pending", 9*time.Minute, false)
	rr.set(errors.New("temporal down"), false)

	_, started, err := svc.ActivatePendingUsers(context.Background(), time.Minute, 10)
	require.Error(t, err)
	require.Zero(t, started)
	require.Len(t, rr.recorded(), 2, "both starts were attempted")
}

// The bootstrap command saves the admin as pending with a verified email and runs
// the workflow with the user id alone; a repeated run finishes an unfinished one
// and leaves an existing account exactly as it is.
func TestBootstrapAdmin_ResumesAnUnfinishedRunAndNeverTouchesAnExistingAccount(t *testing.T) {
	svc, env, _, _ := pendingService(t)
	var s seededUsers
	id := s.insert(t, env, "root@example.com", "pending", time.Minute, true) // saved by a run that stopped

	res, err := svc.BootstrapAdmin(context.Background(), "root@example.com", "correct-horse-battery", "Root")
	require.NoError(t, err)
	require.Equal(t, id, res.UserID)
	require.Equal(t, identity.RoleAdmin, res.Role)
	var role, status string
	require.NoError(t, env.DB.Raw(`SELECT role, status FROM users WHERE id = ?`, id).Row().Scan(&role, &status))
	require.Equal(t, "admin", role)
	require.Equal(t, "active", status)

	// An unrelated active student with another email is never promoted.
	stu := s.insert(t, env, "student@example.com", "active", time.Hour, false)
	res, err = svc.BootstrapAdmin(context.Background(), "student@example.com", "correct-horse-battery", "S")
	require.NoError(t, err)
	require.Equal(t, stu, res.UserID)
	require.NoError(t, env.DB.Raw(`SELECT role FROM users WHERE id = ?`, stu).Row().Scan(&role))
	require.Equal(t, "student", role)
}

// A new bootstrap saves a verified pending user and ends with an active admin, with
// both events described in order.
func TestBootstrapAdmin_NewAdmin_IsActiveAndVerifiedAndBothEventsAreDescribed(t *testing.T) {
	svc, env, rr, _ := pendingService(t)
	res, err := svc.BootstrapAdmin(context.Background(), "new-root@example.com", "correct-horse-battery", "New Root")
	require.NoError(t, err)
	require.True(t, res.Created)
	var status, role string
	var verified bool
	require.NoError(t, env.DB.Raw(`SELECT status, role, email_verified_at IS NOT NULL FROM users WHERE id = ?`, res.UserID).Row().Scan(&status, &role, &verified))
	require.Equal(t, "active", status)
	require.Equal(t, "admin", role)
	require.True(t, verified)
	require.Zero(t, countRows(t, env, `SELECT count(*) FROM email_verification_tokens WHERE user_id = ?`, res.UserID))
	var types []string
	for _, e := range rr.Runner.(interface{ Events() []eventflow.EventInput }).Events() {
		types = append(types, e.EventType)
	}
	require.Equal(t, []string{"identity.user_registered", "identity.user_role_changed"}, types)
}

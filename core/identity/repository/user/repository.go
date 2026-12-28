// Package user is identity's storage of users, roles and the one-time links.
// Every query is plain SQL on the connection or transaction it is given; the
// services decide where transactions begin and end.
package user

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
)

// ErrNotFound is a missing user or link.
var ErrNotFound = errors.New("identity: not found")

// ErrEmailTaken is an insert that met the unique email of a user that is not
// deleted.
var ErrEmailTaken = errors.New("identity: email taken")

// Repository reads and writes users. Bind it to a transaction with WithTx.
type Repository struct{ db *gorm.DB }

// New returns a Repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// WithTx returns a Repository on tx.
func (r *Repository) WithTx(tx *gorm.DB) *Repository { return &Repository{db: tx} }

// DB is the connection, for a service that opens a transaction.
func (r *Repository) DB() *gorm.DB { return r.db }

// Lock is a row lock taken with a read.
//
// The lock is taken by a statement of its own, and the user is read by the
// next one. A single SELECT ... FOR SHARE over the join to user_roles would,
// after waiting for a role change to commit, re-read only the locked users row
// and return the role from its old snapshot (READ COMMITTED), and a login or
// refresh would write that old role back to Redis.
type Lock string

const (
	NoLock    Lock = ""
	ForShare  Lock = " FOR SHARE"
	ForUpdate Lock = " FOR UPDATE"
)

const userColumns = `u.id, u.email, u.password_hash, u.full_name, u.status, u.created_at, r.name`

func scanUser(row interface{ Scan(...any) error }) (domain.User, error) {
	var u domain.User
	var role sql.NullString
	err := row.Scan(&u.ID, &u.Email, &u.PasswordHash, &u.FullName, &u.Status, &u.CreatedAt, &role)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.User{}, ErrNotFound
	}
	if err != nil {
		return domain.User{}, err
	}
	u.Role = domain.Role(role.String)
	return u, nil
}

const fromUsers = ` FROM users u LEFT JOIN user_roles ur ON ur.user_id = u.id LEFT JOIN roles r ON r.id = ur.role_id`

// ByID reads a user, with the row lock lock.
func (r *Repository) ByID(ctx context.Context, id uuid.UUID, lock Lock) (domain.User, error) {
	if lock != NoLock {
		var one int
		err := r.db.WithContext(ctx).Raw(`SELECT 1 FROM users WHERE id = ?`+string(lock), id).Row().Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.User{}, ErrNotFound
		}
		if err != nil {
			return domain.User{}, err
		}
	}
	return scanUser(r.db.WithContext(ctx).Raw(`SELECT `+userColumns+fromUsers+` WHERE u.id = ?`, id).Row())
}

// ByEmail reads the user holding email (a deleted user never does), with lock.
func (r *Repository) ByEmail(ctx context.Context, email string, lock Lock) (domain.User, error) {
	u, err := scanUser(r.db.WithContext(ctx).Raw(`SELECT `+userColumns+fromUsers+` WHERE u.email = ? AND u.status <> 'deleted'`, strings.TrimSpace(email)).Row())
	if err != nil || lock == NoLock {
		return u, err
	}
	return r.ByID(ctx, u.ID, lock) // lock, then read again
}

// InsertPending saves a signup: a pending user with only an email, and the
// student role. It returns ErrEmailTaken when the address is held.
func (r *Repository) InsertPending(ctx context.Context, id uuid.UUID, email string) error {
	// ON CONFLICT, not a caught unique violation: an error would abort the
	// caller's transaction, which goes on to read the existing user.
	res := r.db.WithContext(ctx).Exec(`INSERT INTO users (id, email, status) VALUES (?, ?, 'pending')
		ON CONFLICT (email) WHERE status <> 'deleted' DO NOTHING`, id, strings.TrimSpace(email))
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrEmailTaken
	}
	studentID, _ := domain.RoleStudent.ID()
	return r.db.WithContext(ctx).Exec(`INSERT INTO user_roles (user_id, role_id) VALUES (?, ?)`, id, studentID).Error
}

// InsertVerified saves a pending user that already has a password and a name
// (the first admin, created by the CLI with no link).
func (r *Repository) InsertVerified(ctx context.Context, id uuid.UUID, email, hash, name string) error {
	res := r.db.WithContext(ctx).Exec(`INSERT INTO users (id, email, password_hash, full_name, status) VALUES (?, ?, ?, ?, 'pending')
		ON CONFLICT (email) WHERE status <> 'deleted' DO NOTHING`, id, strings.TrimSpace(email), hash, name)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrEmailTaken
	}
	studentID, _ := domain.RoleStudent.ID()
	return r.db.WithContext(ctx).Exec(`INSERT INTO user_roles (user_id, role_id) VALUES (?, ?)`, id, studentID).Error
}

// SetCredentials saves the password hash and name of a pending user (the link
// was clicked).
func (r *Repository) SetCredentials(ctx context.Context, id uuid.UUID, hash, name string) error {
	return r.db.WithContext(ctx).Exec(`UPDATE users SET password_hash = ?, full_name = ? WHERE id = ?`, hash, name, id).Error
}

// SetPassword replaces the password hash.
func (r *Repository) SetPassword(ctx context.Context, id uuid.UUID, hash string) error {
	return r.db.WithContext(ctx).Exec(`UPDATE users SET password_hash = ? WHERE id = ?`, hash, id).Error
}

// SetStatus sets the status.
func (r *Repository) SetStatus(ctx context.Context, id uuid.UUID, s domain.Status) error {
	return r.db.WithContext(ctx).Exec(`UPDATE users SET status = ? WHERE id = ?`, string(s), id).Error
}

// SetRole sets the role.
func (r *Repository) SetRole(ctx context.Context, id uuid.UUID, role domain.Role) error {
	roleID, ok := role.ID()
	if !ok {
		return fmt.Errorf("identity: unknown role %q", role)
	}
	return r.db.WithContext(ctx).Exec(`INSERT INTO user_roles (user_id, role_id) VALUES (?, ?)
		ON CONFLICT (user_id) DO UPDATE SET role_id = EXCLUDED.role_id`, id, roleID).Error
}

// LockAdminSet takes the transaction-scoped lock every change to the set of
// active admins takes first, so two admins cannot demote each other to none.
func (r *Repository) LockAdminSet(ctx context.Context) error {
	return r.db.WithContext(ctx).Exec(`SELECT pg_advisory_xact_lock(hashtext('identity:admin-set'))`).Error
}

// CountActiveAdmins counts the active admins.
func (r *Repository) CountActiveAdmins(ctx context.Context) (int64, error) {
	adminID, _ := domain.RoleAdmin.ID()
	var n int64
	err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM user_roles ur JOIN users u ON u.id = ur.user_id
		WHERE ur.role_id = ? AND u.status = 'active'`, adminID).Scan(&n).Error
	return n, err
}

// ListFilter is GET /admin/users' query.
type ListFilter struct {
	// Query matches a name or an email (case-insensitive substring).
	Query string
	// After is the keyset cursor: the last id of the previous page.
	After *uuid.UUID
	Limit int
}

// List returns a page of users that are not pending, in id order (UUIDv7 ids
// are time-ordered, so this is signup order).
func (r *Repository) List(ctx context.Context, f ListFilter) ([]domain.User, error) {
	q := `SELECT ` + userColumns + fromUsers + ` WHERE u.status <> 'pending'`
	var args []any
	if f.Query != "" {
		q += ` AND (u.email ILIKE ? OR u.full_name ILIKE ?)`
		like := "%" + escapeLike(f.Query) + "%"
		args = append(args, like, like)
	}
	if f.After != nil {
		q += ` AND u.id > ?`
		args = append(args, *f.After)
	}
	q += ` ORDER BY u.id LIMIT ?`
	args = append(args, f.Limit)
	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.User
	for rows.Next() {
		u, err := scanUser(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

// DeleteExpiredSignups deletes, up to limit, pending users with no password
// whose verification link was created before cutoff. A resend writes a new
// created_at, which pushes the delete back. The other services never heard of
// these users, so the delete needs no event.
func (r *Repository) DeleteExpiredSignups(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	// SKIP LOCKED leaves a signup a resend is changing for the next tick, and
	// the outer predicate is checked again on the rows the subquery chose.
	res := r.db.WithContext(ctx).Exec(`DELETE FROM users d WHERE d.id IN (
		SELECT u.id FROM users u JOIN email_verification_tokens t ON t.user_id = u.id
		 WHERE u.status = 'pending' AND u.password_hash IS NULL AND t.created_at < ?
		 LIMIT ? FOR UPDATE OF u SKIP LOCKED)
		AND d.status = 'pending' AND d.password_hash IS NULL
		AND EXISTS (SELECT 1 FROM email_verification_tokens t WHERE t.user_id = d.id AND t.created_at < ?)`, cutoff, limit, cutoff)
	return res.RowsAffected, res.Error
}

// StuckActivations lists, up to limit, users who clicked their link (they have
// a password) but are still pending: their activation workflow never started or
// stopped. The sweeper starts it again; the workflow id names the user, so a run
// still going is joined, not repeated.
//
// Only users who still hold a verification link are listed, and only once that
// link is older than cutoff:
//   - the link is deleted by the activation step itself, so every clicked but
//     unactivated signup still has one, while the first admin saved by the
//     identity-admin CLI never has one. The sweeper therefore never activates a
//     bootstrap user as a student; rerunning the CLI resumes its bootstrap.
//   - the grace leaves a click whose own request is still starting the
//     workflow to that request.
func (r *Repository) StuckActivations(ctx context.Context, cutoff time.Time, limit int) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	err := r.db.WithContext(ctx).Raw(`SELECT u.id FROM users u JOIN email_verification_tokens t ON t.user_id = u.id
		WHERE u.status = 'pending' AND u.password_hash IS NOT NULL AND t.created_at < ?
		ORDER BY u.id LIMIT ?`, cutoff, limit).Scan(&ids).Error
	return ids, err
}

// HasLink reports whether the user holds a link of that kind.
func (r *Repository) HasLink(ctx context.Context, t LinkTable, userID uuid.UUID) (bool, error) {
	var n int64
	err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM `+string(t)+` WHERE user_id = ?`, userID).Scan(&n).Error
	return n > 0, err
}

// Link is a one-time link row (verification or reset).
type Link struct {
	UserID    uuid.UUID
	CreatedAt time.Time
}

// LinkTable is the table of a kind of link.
type LinkTable string

const (
	VerificationLinks LinkTable = "email_verification_tokens"
	ResetLinks        LinkTable = "password_reset_tokens"
)

// ReplaceLink saves the user's one live link of that kind, replacing the old
// one (which stops working) and restarting its lifetime.
func (r *Repository) ReplaceLink(ctx context.Context, t LinkTable, userID uuid.UUID, hash []byte) error {
	return r.db.WithContext(ctx).Exec(`INSERT INTO `+string(t)+` (user_id, token_hash, created_at) VALUES (?, ?, now())
		ON CONFLICT (user_id) DO UPDATE SET token_hash = EXCLUDED.token_hash, created_at = EXCLUDED.created_at`, userID, hash).Error
}

// FindLink finds a link without locking it: the user it belongs to, so the
// caller can lock that user first and then the link (LockLink). Every identity
// flow locks the user row before a link row, one order, so two flows never
// wait on each other in a cycle.
func (r *Repository) FindLink(ctx context.Context, t LinkTable, hash []byte) (Link, error) {
	var l Link
	err := r.db.WithContext(ctx).Raw(`SELECT user_id, created_at FROM `+string(t)+` WHERE token_hash = ?`, hash).Row().Scan(&l.UserID, &l.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Link{}, ErrNotFound
	}
	return l, err
}

// EmailTakenByOther reports whether a user other than id that is not deleted
// holds email.
func (r *Repository) EmailTakenByOther(ctx context.Context, id uuid.UUID, email string) (bool, error) {
	var n int64
	err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM users WHERE email = ? AND id <> ? AND status <> 'deleted'`, email, id).Scan(&n).Error
	return n > 0, err
}

// LockLink locks the user's link of that kind if it is still the one with
// hash, then reads it. Call it while holding the user's row lock (user first,
// then link). The lock is a statement of its own; a link replaced or deleted
// since FindLink is ErrNotFound.
func (r *Repository) LockLink(ctx context.Context, t LinkTable, userID uuid.UUID, hash []byte) (Link, error) {
	var one int
	err := r.db.WithContext(ctx).Raw(`SELECT 1 FROM `+string(t)+` WHERE user_id = ? AND token_hash = ? FOR UPDATE`, userID, hash).Row().Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return Link{}, ErrNotFound
	}
	if err != nil {
		return Link{}, err
	}
	l := Link{UserID: userID}
	err = r.db.WithContext(ctx).Raw(`SELECT created_at FROM `+string(t)+` WHERE user_id = ?`, userID).Row().Scan(&l.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Link{}, ErrNotFound
	}
	return l, err
}

// DeleteLink deletes the user's link of that kind.
func (r *Repository) DeleteLink(ctx context.Context, t LinkTable, userID uuid.UUID) error {
	return r.db.WithContext(ctx).Exec(`DELETE FROM `+string(t)+` WHERE user_id = ?`, userID).Error
}

// DeleteExpiredResetLinks deletes reset links older than cutoff.
func (r *Repository) DeleteExpiredResetLinks(ctx context.Context, cutoff time.Time) (int64, error) {
	res := r.db.WithContext(ctx).Exec(`DELETE FROM password_reset_tokens WHERE created_at < ?`, cutoff)
	return res.RowsAffected, res.Error
}

func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

// CountByRoleStatus counts the users who are not pending, by "role/status".
func (r *Repository) CountByRoleStatus(ctx context.Context) (map[string]int64, error) {
	rows, err := r.db.WithContext(ctx).Raw(`SELECT coalesce(r.name, '') || '/' || u.status::text, count(*)` + fromUsers + ` WHERE u.status <> 'pending' GROUP BY 1`).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[string]int64{}
	for rows.Next() {
		var k string
		var n int64
		if err := rows.Scan(&k, &n); err != nil {
			return nil, err
		}
		out[k] = n
	}
	return out, rows.Err()
}

// LockPage share-locks up to limit users who are not pending after after (by
// id) in one statement, then reads them. With only set it locks those users
// instead (after and limit are then ignored).
func (r *Repository) LockPage(ctx context.Context, after *uuid.UUID, limit int, only ...uuid.UUID) ([]domain.User, error) {
	q := `SELECT id FROM users WHERE status <> 'pending'`
	args := []any{}
	switch {
	case len(only) > 0:
		q += ` AND id IN ?`
		args = append(args, only)
		limit = len(only)
	case after != nil:
		q += ` AND id > ?`
		args = append(args, *after)
	}
	q += ` ORDER BY id LIMIT ? FOR SHARE`
	args = append(args, limit)
	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	_ = rows.Close()
	if len(ids) == 0 {
		return nil, nil
	}
	urows, err := r.db.WithContext(ctx).Raw(`SELECT `+userColumns+fromUsers+` WHERE u.id IN ? ORDER BY u.id`, ids).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = urows.Close() }()
	var out []domain.User
	for urows.Next() {
		u, err := scanUser(urows)
		if err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, urows.Err()
}

// Page reads, without locks, up to limit users who are not pending by id:
// those in ids when set, otherwise those after after.
func (r *Repository) Page(ctx context.Context, after *uuid.UUID, limit int, ids ...uuid.UUID) ([]domain.User, error) {
	q := `SELECT ` + userColumns + fromUsers + ` WHERE u.status <> 'pending'`
	args := []any{}
	switch {
	case len(ids) > 0:
		q += ` AND u.id IN ?`
		args = append(args, ids)
		limit = len(ids)
	case after != nil:
		q += ` AND u.id > ?`
		args = append(args, *after)
	}
	q += ` ORDER BY u.id LIMIT ?`
	args = append(args, limit)
	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.User
	for rows.Next() {
		u, err := scanUser(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

// Package session is identity's storage of sessions: one row per signed-in
// device, holding only the hash of the current refresh secret and two times.
package session

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
)

// ErrNotFound is a missing session.
var ErrNotFound = errors.New("identity: session not found")

// Repository reads and writes sessions.
type Repository struct{ db *gorm.DB }

// New returns a Repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// WithTx returns a Repository on tx.
func (r *Repository) WithTx(tx *gorm.DB) *Repository { return &Repository{db: tx} }

// Insert saves a new session.
func (r *Repository) Insert(ctx context.Context, s domain.Session) error {
	return r.db.WithContext(ctx).Exec(`INSERT INTO sessions (id, user_id, current_hash, created_at, rotated_at) VALUES (?, ?, ?, ?, ?)`,
		s.ID, s.UserID, s.CurrentHash, s.CreatedAt, s.RotatedAt).Error
}

// ByIDForUpdate reads a session and locks it.
func (r *Repository) ByIDForUpdate(ctx context.Context, id uuid.UUID) (domain.Session, error) {
	var s domain.Session
	err := r.db.WithContext(ctx).Raw(`SELECT id, user_id, current_hash, created_at, rotated_at FROM sessions WHERE id = ? FOR UPDATE`, id).
		Row().Scan(&s.ID, &s.UserID, &s.CurrentHash, &s.CreatedAt, &s.RotatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Session{}, ErrNotFound
	}
	return s, err
}

// ByID reads a session without locking it.
func (r *Repository) ByID(ctx context.Context, id uuid.UUID) (domain.Session, error) {
	var s domain.Session
	err := r.db.WithContext(ctx).Raw(`SELECT id, user_id, current_hash, created_at, rotated_at FROM sessions WHERE id = ?`, id).
		Row().Scan(&s.ID, &s.UserID, &s.CurrentHash, &s.CreatedAt, &s.RotatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Session{}, ErrNotFound
	}
	return s, err
}

// Rotate replaces the hash and sets rotated_at.
func (r *Repository) Rotate(ctx context.Context, id uuid.UUID, hash []byte, now time.Time) error {
	return r.db.WithContext(ctx).Exec(`UPDATE sessions SET current_hash = ?, rotated_at = ? WHERE id = ?`, hash, now, id).Error
}

// Delete deletes one session.
func (r *Repository) Delete(ctx context.Context, id uuid.UUID) error {
	return r.db.WithContext(ctx).Exec(`DELETE FROM sessions WHERE id = ?`, id).Error
}

// IDsOfUser lists the user's session ids, oldest first.
func (r *Repository) IDsOfUser(ctx context.Context, userID uuid.UUID) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	err := r.db.WithContext(ctx).Raw(`SELECT id FROM sessions WHERE user_id = ? ORDER BY created_at, id`, userID).Scan(&ids).Error
	return ids, err
}

// DeleteOfUser deletes every session of the user.
func (r *Repository) DeleteOfUser(ctx context.Context, userID uuid.UUID) error {
	return r.db.WithContext(ctx).Exec(`DELETE FROM sessions WHERE user_id = ?`, userID).Error
}

// DeleteIDs deletes the given sessions.
func (r *Repository) DeleteIDs(ctx context.Context, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	return r.db.WithContext(ctx).Exec(`DELETE FROM sessions WHERE id IN ?`, ids).Error
}

// PruneExpired deletes up to limit sessions that have ended (idle past idle, or
// older than max). Their Redis entries expired on their own.
func (r *Repository) PruneExpired(ctx context.Context, now time.Time, idle, max time.Duration, limit int) (int64, error) {
	res := r.db.WithContext(ctx).Exec(`DELETE FROM sessions WHERE id IN (
		SELECT id FROM sessions WHERE rotated_at < ? OR created_at < ? LIMIT ?)`, now.Add(-idle), now.Add(-max), limit)
	return res.RowsAffected, res.Error
}

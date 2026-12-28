// Package rolechange keeps, per user, the newest role change whose course side
// has run a step (course.role_change_seqs).
package rolechange

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

// Current records seq as the user's newest role change unless a newer one is
// recorded, and reports whether seq is the newest (equal counts: a retry or
// another step of the same change). The upsert locks the user's row, in its
// own statement, for the rest of tx, so the role-change steps of one user run
// one at a time; callers take it before any course or enrollment lock.
func Current(ctx context.Context, tx *gorm.DB, userID uuid.UUID, seq int64) (bool, error) {
	if err := tx.WithContext(ctx).Exec(`INSERT INTO role_change_seqs (user_id, last_seq) VALUES (?, ?)
		ON CONFLICT (user_id) DO UPDATE SET
			last_seq = GREATEST(role_change_seqs.last_seq, EXCLUDED.last_seq),
			updated_at = CASE WHEN EXCLUDED.last_seq > role_change_seqs.last_seq THEN now() ELSE role_change_seqs.updated_at END`,
		userID, seq).Error; err != nil {
		return false, err
	}
	var last int64
	if err := tx.WithContext(ctx).Raw(`SELECT last_seq FROM role_change_seqs WHERE user_id = ?`, userID).Row().Scan(&last); err != nil {
		return false, err
	}
	return last <= seq, nil
}

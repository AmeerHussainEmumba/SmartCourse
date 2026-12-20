// Package directory stores user_directory: every active user's name, from
// identity's events, for instructor names in the catalogue and student names
// in the owner's student list and on certificates.
package directory

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

// Repository reads and writes the directory.
type Repository struct{ db *gorm.DB }

// New returns a Repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// WithTx returns a Repository on tx.
func (r *Repository) WithTx(tx *gorm.DB) *Repository { return &Repository{db: tx} }

// Apply writes the user's name from an identity event with event_seq seq. An
// event whose seq is not greater than the stored one changes nothing, so a
// redelivered or late event is harmless.
//
// The row stays when the user is suspended or deleted: deleting it would also
// delete last_event_seq, and a late older event could then bring the old name
// back. A name is all the row holds, and certificates still need it: an event
// with an empty name (identity's resend of a deleted user carries none) moves
// last_event_seq on but keeps the stored name.
func (r *Repository) Apply(ctx context.Context, userID uuid.UUID, fullName string, seq int64) error {
	return r.db.WithContext(ctx).Exec(`INSERT INTO user_directory (user_id, full_name, last_event_seq, updated_at)
		VALUES (?, ?, ?, now())
		ON CONFLICT (user_id) DO UPDATE SET
		    full_name = CASE WHEN EXCLUDED.full_name = '' THEN user_directory.full_name ELSE EXCLUDED.full_name END,
		    last_event_seq = EXCLUDED.last_event_seq, updated_at = now()
		WHERE user_directory.last_event_seq < EXCLUDED.last_event_seq`, userID, fullName, seq).Error
}

// Name returns the user's name, or "" when the user is not in the directory.
func (r *Repository) Name(ctx context.Context, userID uuid.UUID) (string, error) {
	var names []string
	err := r.db.WithContext(ctx).Raw(`SELECT full_name FROM user_directory WHERE user_id = ?`, userID).Scan(&names).Error
	if err != nil || len(names) == 0 {
		return "", err
	}
	return names[0], nil
}

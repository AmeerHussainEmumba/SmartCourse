// Package recipient is the database access of notification.recipients.
package recipient

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
)

// Repository runs the queries on db.
type Repository struct{ db *gorm.DB }

// New returns the repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// Apply writes the user's full state from an identity event whose event_seq
// is seq; an event that is not newer than the row changes nothing. A deleted
// user keeps no email or name, and every pending mail of a user who is not
// active is dropped in the same transaction (call it inside one).
func (r *Repository) Apply(ctx context.Context, u domain.Recipient, seq int64) error {
	if u.Status == "deleted" {
		u.Email, u.FullName = "", ""
	}
	var applied []uuid.UUID
	if err := r.db.WithContext(ctx).Raw(`INSERT INTO recipients (user_id, email, full_name, status, last_event_seq, updated_at)
		VALUES (?, ?, ?, ?, ?, now())
		ON CONFLICT (user_id) DO UPDATE SET email = EXCLUDED.email, full_name = EXCLUDED.full_name, status = EXCLUDED.status,
		    last_event_seq = EXCLUDED.last_event_seq, updated_at = now()
		WHERE recipients.last_event_seq < EXCLUDED.last_event_seq
		RETURNING user_id`, u.UserID, u.Email, u.FullName, u.Status, seq).Scan(&applied).Error; err != nil {
		return err
	}
	if len(applied) == 0 || u.Status == domain.StatusActive {
		return nil
	}
	return r.db.WithContext(ctx).Exec(`DELETE FROM deliveries WHERE recipient_id = ? AND status = 'pending'`, u.UserID).Error
}

// Get reads a recipient; found is false when there is none yet.
func (r *Repository) Get(ctx context.Context, userID uuid.UUID) (u domain.Recipient, found bool, err error) {
	err = r.db.WithContext(ctx).Raw(`SELECT user_id, email, full_name, status FROM recipients WHERE user_id = ?`, userID).
		Row().Scan(&u.UserID, &u.Email, &u.FullName, &u.Status)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Recipient{}, false, nil
	}
	return u, err == nil, err
}

// Page reads recipients by user id (no locks): those in ids when set,
// otherwise those after after up to and including upto (to the end when nil),
// at most limit. The stats check compares them with identity.
func (r *Repository) Page(ctx context.Context, after, upto *uuid.UUID, ids []uuid.UUID, limit int) ([]domain.Recipient, error) {
	q := `SELECT user_id, email, full_name, status FROM recipients WHERE true`
	args := []any{}
	if len(ids) > 0 {
		q += ` AND user_id IN ?`
		args = append(args, ids)
	} else {
		if after != nil {
			q += ` AND user_id > ?`
			args = append(args, *after)
		}
		if upto != nil {
			q += ` AND user_id <= ?`
			args = append(args, *upto)
		}
	}
	q += ` ORDER BY user_id LIMIT ?`
	args = append(args, limit)
	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.Recipient
	for rows.Next() {
		var u domain.Recipient
		if err := rows.Scan(&u.UserID, &u.Email, &u.FullName, &u.Status); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

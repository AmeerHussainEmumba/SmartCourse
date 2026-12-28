// Package delivery is the database access of notification.deliveries.
package delivery

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
)

// Repository runs the queries on db.
type Repository struct{ db *gorm.DB }

// New returns the repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// WithTx returns the repository on tx.
func (r *Repository) WithTx(tx *gorm.DB) *Repository { return &Repository{db: tx} }

// Insert queues a mail, unless its recipient is known and not active. A
// redelivered event inserts nothing (the primary key). It reports whether a
// row was added.
func (r *Repository) Insert(ctx context.Context, k domain.Key, params map[string]string, traceparent string) (bool, error) {
	raw, err := json.Marshal(params)
	if err != nil {
		return false, err
	}
	res := r.db.WithContext(ctx).Exec(`INSERT INTO deliveries (event_id, kind, recipient_id, params, traceparent)
		SELECT ?, ?, ?, ?::jsonb, NULLIF(?, '')
		WHERE NOT EXISTS (SELECT 1 FROM recipients WHERE user_id = ? AND status <> 'active')
		ON CONFLICT DO NOTHING`, k.EventID, k.Kind, k.RecipientID, string(raw), traceparent, k.RecipientID)
	return res.RowsAffected == 1, res.Error
}

// Due is a pending delivery to hand to a sender.
type Due struct {
	domain.Key
	Traceparent *string
}

// Due lists up to limit pending deliveries whose recipient has arrived and
// that no sender holds (claimed_at empty or older than lease), oldest first.
func (r *Repository) Due(ctx context.Context, lease time.Duration, limit int) ([]Due, error) {
	rows, err := r.db.WithContext(ctx).Raw(`SELECT d.event_id, d.kind, d.recipient_id, d.traceparent FROM deliveries d
		WHERE d.status = 'pending' AND (d.claimed_at IS NULL OR d.claimed_at < now() - make_interval(secs => ?))
		  AND EXISTS (SELECT 1 FROM recipients r WHERE r.user_id = d.recipient_id)
		ORDER BY d.created_at LIMIT ?`, lease.Seconds(), limit).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Due
	for rows.Next() {
		var d Due
		if err := rows.Scan(&d.EventID, &d.Kind, &d.RecipientID, &d.Traceparent); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// Claimed is a delivery a sender holds; ClaimedAt is its claim, which the
// later writes must still match (a sender stalled past its lease writes
// nothing).
type Claimed struct {
	domain.Key
	Params    map[string]string
	Attempts  int
	ClaimedAt time.Time
}

// Claim takes a pending delivery for one send (claimed_at, one more attempt);
// ok is false when it is not pending or another sender holds it.
func (r *Repository) Claim(ctx context.Context, k domain.Key, lease time.Duration) (c Claimed, ok bool, err error) {
	var params []byte
	err = r.db.WithContext(ctx).Raw(`UPDATE deliveries SET claimed_at = clock_timestamp(), attempts = attempts + 1
		WHERE event_id = ? AND kind = ? AND recipient_id = ? AND status = 'pending'
		  AND (claimed_at IS NULL OR claimed_at < now() - make_interval(secs => ?))
		RETURNING params, attempts, claimed_at`, k.EventID, k.Kind, k.RecipientID, lease.Seconds()).Row().Scan(&params, &c.Attempts, &c.ClaimedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Claimed{}, false, nil
		}
		return Claimed{}, false, err
	}
	c.Key = k
	if len(params) > 0 {
		if err := json.Unmarshal(params, &c.Params); err != nil {
			return Claimed{}, false, err
		}
	}
	return c, true, nil
}

// MarkSent marks the claimed delivery sent and clears what it must not keep.
// It reports false when no row matched: the row was deleted (its recipient
// stopped being active) or a newer claim holds it.
func (r *Repository) MarkSent(ctx context.Context, c Claimed) (bool, error) {
	res := r.db.WithContext(ctx).Exec(`UPDATE deliveries SET status = 'sent', params = NULL, traceparent = NULL
		WHERE event_id = ? AND kind = ? AND recipient_id = ? AND claimed_at = ?`, c.EventID, c.Kind, c.RecipientID, c.ClaimedAt)
	return res.RowsAffected == 1, res.Error
}

// MarkFailed marks the claimed delivery failed for good.
func (r *Repository) MarkFailed(ctx context.Context, c Claimed) error {
	return r.db.WithContext(ctx).Exec(`UPDATE deliveries SET status = 'failed', params = NULL, traceparent = NULL
		WHERE event_id = ? AND kind = ? AND recipient_id = ? AND status = 'pending' AND claimed_at = ?`,
		c.EventID, c.Kind, c.RecipientID, c.ClaimedAt).Error
}

// Release gives the claimed delivery back at once (its recipient has not
// arrived yet).
func (r *Repository) Release(ctx context.Context, c Claimed) error {
	return r.db.WithContext(ctx).Exec(`UPDATE deliveries SET claimed_at = NULL
		WHERE event_id = ? AND kind = ? AND recipient_id = ? AND status = 'pending' AND claimed_at = ?`,
		c.EventID, c.Kind, c.RecipientID, c.ClaimedAt).Error
}

// Delete removes the claimed delivery (its recipient is no longer active).
func (r *Repository) Delete(ctx context.Context, c Claimed) error {
	return r.db.WithContext(ctx).Exec(`DELETE FROM deliveries WHERE event_id = ? AND kind = ? AND recipient_id = ? AND claimed_at = ?`,
		c.EventID, c.Kind, c.RecipientID, c.ClaimedAt).Error
}

// FailExhausted marks failed every pending delivery that used its attempts
// and no sender holds.
func (r *Repository) FailExhausted(ctx context.Context, maxAttempts int, lease time.Duration) (int64, error) {
	res := r.db.WithContext(ctx).Exec(`UPDATE deliveries SET status = 'failed', claimed_at = NULL, params = NULL, traceparent = NULL
		WHERE status = 'pending' AND attempts >= ? AND (claimed_at IS NULL OR claimed_at < now() - make_interval(secs => ?))`,
		maxAttempts, lease.Seconds())
	return res.RowsAffected, res.Error
}

// Prune deletes up to limit deliveries created more than age ago, whatever
// their status.
func (r *Repository) Prune(ctx context.Context, age time.Duration, limit int) (int64, error) {
	res := r.db.WithContext(ctx).Exec(`DELETE FROM deliveries WHERE (event_id, kind, recipient_id) IN (
		SELECT event_id, kind, recipient_id FROM deliveries WHERE created_at < now() - make_interval(secs => ?) ORDER BY created_at LIMIT ?)`,
		age.Seconds(), limit)
	return res.RowsAffected, res.Error
}

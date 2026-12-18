// Package stats serves identity's steps of the twice-daily stats check
// (sequence doc, flow 21): user counts, and the full-state resend of users
// that repairs the copies (analytics, course's user_directory, notification's
// recipients) when they differ at both checks.
package stats

import (
	"context"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	userrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// EventUserState is the resync event of a user.
const EventUserState = "resync.user_state"

// Service serves the steps.
type Service struct{ users *userrepo.Repository }

// NewService returns the service on db.
func NewService(db *gorm.DB) *Service { return &Service{users: userrepo.New(db)} }

// UserCounts counts the users who are not pending, by role and status.
func (s *Service) UserCounts(ctx context.Context) (statsflow.UserCounts, error) {
	m, err := s.users.CountByRoleStatus(ctx)
	if err != nil {
		return statsflow.UserCounts{}, err
	}
	out := statsflow.UserCounts{Counts: m}
	for _, n := range m {
		out.Total += n
	}
	return out, nil
}

type resendResult struct {
	Result statsflow.Resent       `json:"result"`
	Events []eventflow.EventInput `json:"events"`
}

// Resend describes a full-state resync event for each user of a page, each
// with an event_seq taken while the page is share-locked, so it overwrites
// every copy unless the copy has seen something newer.
func (s *Service) Resend(ctx context.Context, f step.Flow, in statsflow.ResendInput) (statsflow.Resent, []eventflow.EventInput, error) {
	limit := in.Limit
	if limit <= 0 || limit > statsflow.Page {
		limit = statsflow.Page
	}
	res, err := step.Run(ctx, s.users.DB(), f, func(tx *gorm.DB) (resendResult, error) {
		page, err := s.users.WithTx(tx).LockPage(ctx, in.After, limit)
		if err != nil {
			return resendResult{}, err
		}
		var out resendResult
		for _, u := range page {
			// The same state the user's own events carry (a deleted user's
			// too): each copy applies its own rule to it, as for those events
			// (recipients blank a deleted user; user_directory keeps the name
			// for certificates).
			ev, err := f.EventAbout(ctx, tx, EventUserState, "user", u.ID, u.ID, domain.StateOf(u), nil)
			if err != nil {
				return resendResult{}, err
			}
			out.Events = append(out.Events, ev)
		}
		out.Result.Resent = len(page)
		if len(page) == limit {
			last := page[len(page)-1].ID
			out.Result.Next = &last
		}
		return out, nil
	})
	return res.Result, res.Events, err
}

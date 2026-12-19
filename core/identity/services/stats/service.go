// Package stats serves identity's steps of the twice-daily stats check
// (sequence doc, flow 21): user counts, the digests the 07:00 run compares
// course's user_directory and notification's recipients with row by row, and
// the full-state resend of users that repairs the copies (analytics,
// user_directory, recipients) when they differ at both checks.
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

// Digests reads a page of users who are not pending (no locks) and returns
// what each copy should hold of each, as digests salted with the run's salt.
func (s *Service) Digests(ctx context.Context, in statsflow.DigestInput) (statsflow.UserDigests, error) {
	limit := in.Limit
	if limit <= 0 || limit > statsflow.Page {
		limit = statsflow.Page
	}
	if len(in.IDs) > statsflow.Page {
		in.IDs = in.IDs[:statsflow.Page]
	}
	page, err := s.users.Page(ctx, in.After, limit, in.IDs...)
	if err != nil {
		return statsflow.UserDigests{}, err
	}
	out := statsflow.UserDigests{Users: make([]statsflow.UserDigest, 0, len(page))}
	for _, u := range page {
		st := resyncState(u)
		d := statsflow.UserDigest{UserID: u.ID, Recipient: statsflow.RecipientDigest(in.Salt, u.ID, st.Email, st.FullName, st.Status)}
		if u.Status != domain.StatusDeleted {
			d.Directory = statsflow.DirectoryDigest(in.Salt, u.ID, u.Name())
		}
		out.Users = append(out.Users, d)
	}
	if len(in.IDs) == 0 && len(page) == limit {
		last := page[len(page)-1].ID
		out.Next = &last
	}
	return out, nil
}

// resyncState is the state a resync event carries: a deleted user's without
// email or name (recipients keep neither, and user_directory keeps the name it
// had for certificates), so a resend never sends that personal data again.
func resyncState(u domain.User) domain.UserState {
	st := domain.StateOf(u)
	if u.Status == domain.StatusDeleted {
		st.Email, st.FullName = "", ""
	}
	return st
}

// Resend describes a full-state resync event for each user of a page (or of
// in.IDs), each with an event_seq taken while the page is share-locked, so it
// overwrites every copy unless the copy has seen something newer. A deleted
// user is sent without email or name.
func (s *Service) Resend(ctx context.Context, f step.Flow, in statsflow.ResendInput) (statsflow.Resent, []eventflow.EventInput, error) {
	limit := in.Limit
	if limit <= 0 || limit > statsflow.Page {
		limit = statsflow.Page
	}
	if len(in.IDs) > statsflow.Page {
		in.IDs = in.IDs[:statsflow.Page]
	}
	res, err := step.Run(ctx, s.users.DB(), f, func(tx *gorm.DB) (resendResult, error) {
		page, err := s.users.WithTx(tx).LockPage(ctx, in.After, limit, in.IDs...)
		if err != nil {
			return resendResult{}, err
		}
		var out resendResult
		for _, u := range page {
			ev, err := f.EventAbout(ctx, tx, EventUserState, "user", u.ID, u.ID, resyncState(u), nil)
			if err != nil {
				return resendResult{}, err
			}
			out.Events = append(out.Events, ev)
		}
		out.Result.Resent = len(page)
		if len(in.IDs) == 0 && len(page) == limit {
			last := page[len(page)-1].ID
			out.Result.Next = &last
		}
		return out, nil
	})
	return res.Result, res.Events, err
}

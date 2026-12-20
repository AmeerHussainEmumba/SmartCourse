// Package internalapi is notification's internal API: the step of the 07:00
// stats check that reads the recipients copy as digests for the row-by-row
// compare with identity (ADR-0039), behind the service token on an internal
// listener never published to the host.
package internalapi

import (
	"context"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	recipientrepo "github.com/AmeerHussainEmumba/SmartCourse/core/notification/repository/recipient"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/plain"
)

// Register mounts the step.
func Register(r gin.IRoutes, db *gorm.DB) {
	r.POST(statsflow.PathRecipients, plain.Handle(func(ctx context.Context, in statsflow.DigestInput) (statsflow.Digests, error) {
		return Digests(ctx, recipientrepo.New(db), in)
	}))
}

// Digests reads a page of recipients (no locks) as digests salted with the
// run's salt: the rows in in.IDs when set, otherwise those after in.After up
// to and including in.Upto, at most in.Limit.
func Digests(ctx context.Context, repo *recipientrepo.Repository, in statsflow.DigestInput) (statsflow.Digests, error) {
	limit := in.Limit
	if limit <= 0 || limit > statsflow.Page {
		limit = statsflow.Page
	}
	if len(in.IDs) > statsflow.Page {
		in.IDs = in.IDs[:statsflow.Page]
	}
	if len(in.IDs) > 0 {
		limit = len(in.IDs)
	}
	rows, err := repo.Page(ctx, in.After, in.Upto, in.IDs, limit)
	if err != nil {
		return statsflow.Digests{}, err
	}
	out := statsflow.Digests{Rows: make([]statsflow.Digest, 0, len(rows))}
	for _, u := range rows {
		out.Rows = append(out.Rows, statsflow.Digest{UserID: u.UserID, Hash: statsflow.RecipientDigest(in.Salt, u.UserID, u.Email, u.FullName, u.Status)})
	}
	if len(in.IDs) == 0 && len(rows) == limit {
		last := rows[len(rows)-1].UserID
		out.Next = &last
	}
	return out, nil
}

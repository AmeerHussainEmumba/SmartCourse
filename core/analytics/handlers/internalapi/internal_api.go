// Package internalapi is analytics' internal API: the steps of the twice-daily
// stats check the orchestrator calls (ADR-0039), on an internal listener that
// is never published, behind the service token.
package internalapi

import (
	"context"

	"github.com/gin-gonic/gin"

	checkrepo "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/repository/check"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/plain"
)

func limit(n int) int {
	if n <= 0 || n > statsflow.Page {
		return statsflow.Page
	}
	return n
}

// Register mounts the steps.
func Register(r gin.IRoutes, repo *checkrepo.Repository) {
	r.POST(statsflow.PathAnalyticsCoursePage, plain.Handle(func(ctx context.Context, in statsflow.PageInput) (any, error) {
		n := limit(in.Limit)
		list, err := repo.CoursePage(ctx, in.After, n)
		out := statsflow.Counts{Courses: list}
		if len(list) == n {
			out.Next = &list[len(list)-1].CourseID
		}
		return out, err
	}))
	r.POST(statsflow.PathAnalyticsCourseCounts, plain.Handle(func(ctx context.Context, in statsflow.IDsInput) (any, error) {
		list, err := repo.CourseCounts(ctx, in.IDs)
		return statsflow.Counts{Courses: list}, err
	}))
	r.POST(statsflow.PathAnalyticsRows, plain.Handle(func(ctx context.Context, in statsflow.RowsInput) (any, error) {
		n := limit(in.Limit)
		rows, err := repo.Rows(ctx, in.CourseID, in.After, n)
		out := statsflow.Rows{Rows: rows}
		if len(rows) == n {
			out.Next = &rows[len(rows)-1].EnrollmentID
		}
		return out, err
	}))
	r.POST(statsflow.PathAnalyticsDelete, plain.Handle(func(ctx context.Context, in statsflow.DeleteInput) (any, error) {
		n, err := repo.DeleteRows(ctx, in.CourseID, in.IDs)
		return statsflow.Total{Total: n}, err
	}))
	r.POST(statsflow.PathAnalyticsUsers, plain.Handle(func(ctx context.Context, _ struct{}) (any, error) {
		m, err := repo.UserCounts(ctx)
		out := statsflow.UserCounts{Counts: m}
		for _, v := range m {
			out.Total += v
		}
		return out, err
	}))
}

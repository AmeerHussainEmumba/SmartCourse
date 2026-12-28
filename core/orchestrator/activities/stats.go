package activities

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// Stats holds the steps of the twice-daily stats check, one HTTP call each to
// the owning service's internal API.
type Stats struct {
	analytics, course, identity, notification *internalapi.Client
}

// NewStats returns the activities over the four services' clients.
func NewStats(analytics, course, identity, notification *internalapi.Client) *Stats {
	return &Stats{analytics: analytics, course: course, identity: identity, notification: notification}
}

func call(ctx context.Context, c *internalapi.Client, path string, in any) (eventflow.Outcome, error) {
	var out eventflow.Outcome
	if err := c.Call(ctx, path, in, &out); err != nil {
		return eventflow.Outcome{}, err
	}
	return out, nil
}

// AnalyticsCoursePage pages analytics' courses with their figures.
func (a *Stats) AnalyticsCoursePage(ctx context.Context, in statsflow.PageInput) (eventflow.Outcome, error) {
	return call(ctx, a.analytics, statsflow.PathAnalyticsCoursePage, in)
}

// AnalyticsCourseCounts reads analytics' figures of courses.
func (a *Stats) AnalyticsCourseCounts(ctx context.Context, in statsflow.IDsInput) (eventflow.Outcome, error) {
	return call(ctx, a.analytics, statsflow.PathAnalyticsCourseCounts, in)
}

// AnalyticsRows pages analytics' rows of a course.
func (a *Stats) AnalyticsRows(ctx context.Context, in statsflow.RowsInput) (eventflow.Outcome, error) {
	return call(ctx, a.analytics, statsflow.PathAnalyticsRows, in)
}

// AnalyticsDelete deletes analytics' rows the owner does not have.
func (a *Stats) AnalyticsDelete(ctx context.Context, in statsflow.DeleteInput) (eventflow.Outcome, error) {
	return call(ctx, a.analytics, statsflow.PathAnalyticsDelete, in)
}

// AnalyticsUsers counts analytics' users by role and status.
func (a *Stats) AnalyticsUsers(ctx context.Context) (eventflow.Outcome, error) {
	return call(ctx, a.analytics, statsflow.PathAnalyticsUsers, struct{}{})
}

// CourseIDs pages the owner's published courses.
func (a *Stats) CourseIDs(ctx context.Context, in statsflow.PageInput) (eventflow.Outcome, error) {
	return call(ctx, a.course, statsflow.PathCourseIDs, in)
}

// CourseCounts reads the owner's figures of courses.
func (a *Stats) CourseCounts(ctx context.Context, in statsflow.IDsInput) (eventflow.Outcome, error) {
	return call(ctx, a.course, statsflow.PathCourseCounts, in)
}

// CourseRepair re-sends what analytics has wrong for a page of a course.
func (a *Stats) CourseRepair(ctx context.Context, in statsflow.RepairInput) (eventflow.Outcome, error) {
	return call(ctx, a.course, statsflow.PathCourseRepair, in)
}

// CourseDirectory reads a page of course's user_directory as digests.
func (a *Stats) CourseDirectory(ctx context.Context, in statsflow.DigestInput) (eventflow.Outcome, error) {
	return call(ctx, a.course, statsflow.PathCourseDirectory, in)
}

// IdentityUsers counts identity's users by role and status.
func (a *Stats) IdentityUsers(ctx context.Context) (eventflow.Outcome, error) {
	return call(ctx, a.identity, statsflow.PathIdentityUsers, struct{}{})
}

// IdentityDigests reads a page of identity's users as the copies' digests.
func (a *Stats) IdentityDigests(ctx context.Context, in statsflow.DigestInput) (eventflow.Outcome, error) {
	return call(ctx, a.identity, statsflow.PathIdentityDigests, in)
}

// IdentityResend re-sends a page of users as full-state events.
func (a *Stats) IdentityResend(ctx context.Context, in statsflow.ResendInput) (eventflow.Outcome, error) {
	return call(ctx, a.identity, statsflow.PathIdentityResend, in)
}

// Recipients reads a page of notification's recipients as digests.
func (a *Stats) Recipients(ctx context.Context, in statsflow.DigestInput) (eventflow.Outcome, error) {
	return call(ctx, a.notification, statsflow.PathRecipients, in)
}

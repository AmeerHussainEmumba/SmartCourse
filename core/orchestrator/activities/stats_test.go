package activities_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/activities"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// What this file checks: each stats activity is one call to the internal API
// of the service that owns the data (analytics, course, identity or
// notification), sends its input as the body, returns the answer as the
// outcome's result, and turns a refusal into a non-retryable failure.

func statsCtx() context.Context {
	return internalapi.WithIdentity(context.Background(), internalapi.Identity{
		WorkflowID: "stats-check", RunID: "run-1", ActivityID: "7", Step: "StatsStep",
	})
}

type statsFakes struct {
	analytics, course, identity, notification *fakeCourse
	acts                                      *activities.Stats
}

func newStatsFakes(t *testing.T, answers map[string]answer) statsFakes {
	t.Helper()
	fa, ca := newFakeClient(t, "analytics", answers)
	fc, cc := newFakeClient(t, "course", answers)
	fi, ci := newFakeClient(t, "identity", answers)
	fn, cn := newFakeClient(t, "notification", answers)
	return statsFakes{analytics: fa, course: fc, identity: fi, notification: fn, acts: activities.NewStats(ca, cc, ci, cn)}
}

func TestStats_EachActivityCallsItsOwnerWithItsInput(t *testing.T) {
	after := uuid.New()
	courseID := uuid.New()
	ids := []uuid.UUID{uuid.New(), uuid.New()}

	cases := []struct {
		name  string
		owner func(f statsFakes) *fakeCourse
		path  string
		body  string // expected JSON body
		run   func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error)
	}{
		{"analytics course page", func(f statsFakes) *fakeCourse { return f.analytics }, statsflow.PathAnalyticsCoursePage,
			`{"after":"` + after.String() + `","limit":50}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.AnalyticsCoursePage(ctx, statsflow.PageInput{After: &after, Limit: 50})
			}},
		{"analytics course counts", func(f statsFakes) *fakeCourse { return f.analytics }, statsflow.PathAnalyticsCourseCounts,
			`{"ids":["` + ids[0].String() + `","` + ids[1].String() + `"]}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.AnalyticsCourseCounts(ctx, statsflow.IDsInput{IDs: ids})
			}},
		{"analytics rows", func(f statsFakes) *fakeCourse { return f.analytics }, statsflow.PathAnalyticsRows,
			`{"course_id":"` + courseID.String() + `","limit":10}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.AnalyticsRows(ctx, statsflow.RowsInput{CourseID: courseID, Limit: 10})
			}},
		{"analytics delete", func(f statsFakes) *fakeCourse { return f.analytics }, statsflow.PathAnalyticsDelete,
			`{"course_id":"` + courseID.String() + `","ids":["` + ids[0].String() + `","` + ids[1].String() + `"]}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.AnalyticsDelete(ctx, statsflow.DeleteInput{CourseID: courseID, IDs: ids})
			}},
		{"analytics users", func(f statsFakes) *fakeCourse { return f.analytics }, statsflow.PathAnalyticsUsers, `{}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.AnalyticsUsers(ctx)
			}},
		{"course ids", func(f statsFakes) *fakeCourse { return f.course }, statsflow.PathCourseIDs, `{"limit":20}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.CourseIDs(ctx, statsflow.PageInput{Limit: 20})
			}},
		{"course counts", func(f statsFakes) *fakeCourse { return f.course }, statsflow.PathCourseCounts,
			`{"ids":["` + ids[0].String() + `","` + ids[1].String() + `"]}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.CourseCounts(ctx, statsflow.IDsInput{IDs: ids})
			}},
		{"course repair", func(f statsFakes) *fakeCourse { return f.course }, statsflow.PathCourseRepair, "",
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.CourseRepair(ctx, statsflow.RepairInput{CourseID: courseID, AnalyticsStatus: "live", Last: true})
			}},
		{"course directory", func(f statsFakes) *fakeCourse { return f.course }, statsflow.PathCourseDirectory, `{"salt":"s","limit":5}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.CourseDirectory(ctx, statsflow.DigestInput{Salt: "s", Limit: 5})
			}},
		{"identity digests", func(f statsFakes) *fakeCourse { return f.identity }, statsflow.PathIdentityDigests, `{"salt":"s","limit":5}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.IdentityDigests(ctx, statsflow.DigestInput{Salt: "s", Limit: 5})
			}},
		{"identity users", func(f statsFakes) *fakeCourse { return f.identity }, statsflow.PathIdentityUsers, `{}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) { return a.IdentityUsers(ctx) }},
		{"identity resend", func(f statsFakes) *fakeCourse { return f.identity }, statsflow.PathIdentityResend,
			`{"after":"` + after.String() + `","limit":100}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.IdentityResend(ctx, statsflow.ResendInput{After: &after, Limit: 100})
			}},
		{"notification recipients", func(f statsFakes) *fakeCourse { return f.notification }, statsflow.PathRecipients, `{"salt":"s","limit":5}`,
			func(ctx context.Context, a *activities.Stats) (eventflow.Outcome, error) {
				return a.Recipients(ctx, statsflow.DigestInput{Salt: "s", Limit: 5})
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			answers := map[string]answer{tc.path: {200, `{"Result":{"n":3}}`}}
			f := newStatsFakes(t, answers)
			out, err := tc.run(statsCtx(), f.acts)
			require.NoError(t, err)
			require.JSONEq(t, `{"n":3}`, string(out.Result))
			require.Nil(t, out.Event)

			owner := tc.owner(f)
			require.Equal(t, []string{tc.path}, owner.paths())
			if tc.body != "" {
				require.JSONEq(t, tc.body, string(owner.calls[0].Body))
			} else {
				var in statsflow.RepairInput
				require.NoError(t, json.Unmarshal(owner.calls[0].Body, &in))
				require.Equal(t, courseID, in.CourseID)
				require.True(t, in.Last)
			}
			require.Equal(t, "StatsStep", owner.calls[0].Identity.Step)
			// No other service was called.
			total := len(f.analytics.paths()) + len(f.course.paths()) + len(f.identity.paths()) + len(f.notification.paths())
			require.Equal(t, 1, total)
		})
	}
}

func TestStats_ARefusalIsANonRetryableFailureWithItsStatus(t *testing.T) {
	f := newStatsFakes(t, map[string]answer{
		statsflow.PathCourseIDs: {http.StatusConflict, `{"code":"conflict","message":"busy"}`},
	})
	out, err := f.acts.CourseIDs(statsCtx(), statsflow.PageInput{Limit: 1})
	require.Error(t, err)
	require.Empty(t, out.Result)
	ae, ok := apperrors.As(eventflow.Decode(err))
	require.True(t, ok, "the error decodes to an AppError: %v", err)
	require.Equal(t, http.StatusConflict, ae.HTTPStatus)
	require.Equal(t, "conflict", ae.Code)
}

func TestStats_ACallWithoutAFlowIdentityIsRefusedBeforeTheNetwork(t *testing.T) {
	f := newStatsFakes(t, nil)
	_, err := f.acts.Recipients(context.Background(), statsflow.DigestInput{Salt: "s"})
	require.ErrorContains(t, err, "flow identity")
	require.Empty(t, f.notification.paths())
}

// RecordRoleChange and UnarchiveDemoted are called from the identity
// workflows; here each is checked to be one call to its course step with the
// input as the body.
func TestCourse_RoleChangeStepsCallTheirCourseStep(t *testing.T) {
	user := uuid.New()
	t.Run("record role change", func(t *testing.T) {
		fake, c := newFakeCourseClient(t, map[string]answer{courseflow.PathRecordRoleChange: {200, `{"Result":{"stopped":true}}`}})
		out, err := activities.NewCourse(c).RecordRoleChange(statsCtx(), courseflow.RoleChangeSeqInput{UserID: user, Seq: 4})
		require.NoError(t, err)
		require.JSONEq(t, `{"stopped":true}`, string(out.Result))
		require.Equal(t, []string{courseflow.PathRecordRoleChange}, fake.paths())
		require.JSONEq(t, `{"user_id":"`+user.String()+`","seq":4}`, string(fake.calls[0].Body))
	})
	t.Run("unarchive demoted", func(t *testing.T) {
		fake, c := newFakeCourseClient(t, map[string]answer{courseflow.PathUnarchiveDemoted: {200, `{"Result":{"n":2}}`}})
		out, err := activities.NewCourse(c).UnarchiveDemoted(statsCtx(), courseflow.UnarchiveDemotedInput{InstructorID: user, RoleChangeWorkflow: "wf-1", Seq: 9})
		require.NoError(t, err)
		require.JSONEq(t, `{"n":2}`, string(out.Result))
		require.Equal(t, []string{courseflow.PathUnarchiveDemoted}, fake.paths())
		require.JSONEq(t, `{"instructor_id":"`+user.String()+`","role_change_workflow":"wf-1","seq":9}`, string(fake.calls[0].Body))
	})
	t.Run("a server error is returned for Temporal to retry", func(t *testing.T) {
		_, c := newFakeCourseClient(t, map[string]answer{courseflow.PathRecordRoleChange: {500, `{"code":"internal","message":"x"}`}})
		out, err := activities.NewCourse(c).RecordRoleChange(statsCtx(), courseflow.RoleChangeSeqInput{UserID: user})
		require.ErrorContains(t, err, "HTTP 500")
		require.Empty(t, out.Result)
	})
}

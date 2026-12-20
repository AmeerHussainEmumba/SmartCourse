//go:build integration

// What this file checks: Build refuses a bad interval of each job and builds
// the five jobs from a good configuration; the stale-publish release starts
// one ReleasePublishWorkflow per stale draft (named by its publish run) and
// keeps going past a failed start; the lifecycle restart starts a stale
// archive by its own id, skips a claim of an unknown kind, and reports a
// failed start; the unused-file clean-up does nothing without an object store.
package jobs_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/jobs"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

type started struct {
	name, id string
	in       any
	opts     int
}

type recStarter struct {
	mu    sync.Mutex
	calls []started
	fail  map[string]bool // workflow ids whose start fails
}

func (s *recStarter) Start(_ context.Context, name, id string, in any, opts ...eventflow.StartOption) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, started{name: name, id: id, in: in, opts: len(opts)})
	if s.fail[id] {
		return errors.New("temporal unavailable")
	}
	return nil
}

func goodConfig() *config.Config {
	return &config.Config{Jobs: config.JobsConfig{
		ReconcilePublishesInterval: time.Minute, PruneInterval: time.Hour,
		IdempotencyPruneInterval: time.Hour, FlowResultsRetention: 24 * time.Hour,
	}}
}

func TestBuild_RefusesABadIntervalOfEachJob(t *testing.T) {
	env := coursetest.Setup(t)
	svc := coursesvc.NewService(env.DB)
	list, err := jobs.Build(env.DB, goodConfig(), svc, &recStarter{}, &recStarter{})
	require.NoError(t, err)
	names := map[string]bool{}
	for _, j := range list {
		names[j.Name] = true
		require.NotEmpty(t, j.Spec)
	}
	require.Len(t, list, 5)
	require.True(t, names[jobs.TypeReleaseStalePublishes] && names[jobs.TypeRestartLifecycles] && names[jobs.TypeCleanUnusedFiles])

	for name, mutate := range map[string]func(*config.Config){
		"stale-publish interval":      func(c *config.Config) { c.Jobs.ReconcilePublishesInterval = 7 * time.Minute },
		"prune interval":              func(c *config.Config) { c.Jobs.PruneInterval = time.Second },
		"idempotency prune interval":  func(c *config.Config) { c.Jobs.IdempotencyPruneInterval = 5 * time.Hour },
		"flow_results retention must": func(c *config.Config) { c.Jobs.FlowResultsRetention = 0 },
	} {
		cfg := goodConfig()
		mutate(cfg)
		_, err := jobs.Build(env.DB, cfg, svc, &recStarter{}, &recStarter{})
		require.ErrorContains(t, err, name)
	}
}

func TestReleaseStalePublishes_StartsOneReleasePerStaleDraft(t *testing.T) {
	env := coursetest.Setup(t)
	svc := coursesvc.NewService(env.DB)
	a, _ := coursetest.Course(t, env.DB, uuid.New(), "A")
	b, _ := coursetest.Course(t, env.DB, uuid.New(), "B")
	fresh, _ := coursetest.Course(t, env.DB, uuid.New(), "Fresh")
	stale := publishflow.ReleaseAfter + time.Minute
	for c, wf := range map[uuid.UUID]string{a.ID: "publish-a", b.ID: "publish-b"} {
		require.NoError(t, env.DB.Exec(`UPDATE course_versions SET workflow_id = ?, publish_started_at = now() - make_interval(secs => ?)
			WHERE course_id = ? AND slot = 'draft'`, wf, stale.Seconds(), c).Error)
	}
	require.NoError(t, env.DB.Exec(`UPDATE course_versions SET workflow_id = 'publish-fresh', publish_started_at = now() WHERE course_id = ?`, fresh.ID).Error)

	st := &recStarter{fail: map[string]bool{publishflow.ReleaseWorkflowID("publish-a"): true}}
	err := jobs.ReleaseStalePublishes(svc, st, "* * * * *").Run(context.Background())
	require.ErrorContains(t, err, "temporal unavailable", "a failed start is reported")
	require.Len(t, st.calls, 2, "both stale drafts, despite the first failing; not the fresh one")
	for _, c := range st.calls {
		require.Equal(t, publishflow.ReleaseWorkflowName, c.name)
		in := c.in.(publishflow.ReleaseInput)
		require.Equal(t, publishflow.ReleaseWorkflowID(in.WorkflowID), c.id)
		require.Equal(t, "reconciler", in.Step)
		require.NotEmpty(t, in.Reason)
	}
}

func TestRestartLifecycles_StartsStaleRunsByTheirOwnID(t *testing.T) {
	env := coursetest.Setup(t)
	svc := coursesvc.NewService(env.DB)
	ok, _ := coursetest.Course(t, env.DB, uuid.New(), "Archiving")
	odd, _ := coursetest.Course(t, env.DB, uuid.New(), "Odd")
	failing, _ := coursetest.Course(t, env.DB, uuid.New(), "Failing")
	ids := map[uuid.UUID]string{
		ok.ID: courseflow.ArchiveWorkflowID(ok.ID, uuid.New()), odd.ID: "not-a-lifecycle-id",
		failing.ID: courseflow.ArchiveWorkflowID(failing.ID, uuid.New()),
	}
	for c, wf := range ids {
		require.NoError(t, env.DB.Exec(`UPDATE courses SET lifecycle_workflow_id = ?, updated_at = now() - interval '1 hour' WHERE id = ?`, wf, c).Error)
	}

	st := &recStarter{fail: map[string]bool{ids[failing.ID]: true}}
	err := jobs.RestartLifecycles(svc, st, "* * * * *").Run(context.Background())
	require.ErrorContains(t, err, "temporal unavailable")
	require.Len(t, st.calls, 2, "the claim of an unknown kind is skipped")
	for _, c := range st.calls {
		require.Equal(t, courseflow.ArchiveWorkflowName, c.name)
		require.Contains(t, []string{ids[ok.ID], ids[failing.ID]}, c.id)
		require.Equal(t, 1, c.opts, "a failed run is started again")
	}
}

func TestCleanUnusedFiles_WithoutAStoreDoesNothing(t *testing.T) {
	env := coursetest.Setup(t)
	require.NoError(t, jobs.CleanUnusedFiles(coursesvc.NewService(env.DB), "0 * * * *").Run(context.Background()))
}

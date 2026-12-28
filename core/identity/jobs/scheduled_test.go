package jobs_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// The four jobs are built from the configured intervals; an interval cron
// cannot express is a configuration error naming which interval.
func TestScheduled_IntervalsAndNames(t *testing.T) {
	cfg := &config.Config{}
	cfg.Jobs.PendingUsersInterval = time.Minute
	cfg.Jobs.PruneInterval = time.Hour
	js, err := jobs.Scheduled(nil, nil, cfg, nil)
	require.NoError(t, err)
	var names, specs []string
	for _, j := range js {
		names = append(names, j.Name)
		specs = append(specs, j.Spec)
		require.Positive(t, j.Timeout)
		require.NotNil(t, j.Run)
	}
	require.Equal(t, []string{"identity:cleanup-signups", "identity:restart-activations", "identity:prune-sessions", "identity:prune-reset-links"}, names)
	require.Equal(t, "* * * * *", specs[0])
	require.Equal(t, specs[0], specs[1])
	require.Equal(t, specs[2], specs[3])
	require.NotEqual(t, specs[0], specs[2])
}

func TestScheduled_ABadIntervalIsAConfigurationError(t *testing.T) {
	cfg := &config.Config{}
	cfg.Jobs.PendingUsersInterval = 7 * time.Minute
	cfg.Jobs.PruneInterval = time.Hour
	_, err := jobs.Scheduled(nil, nil, cfg, nil)
	require.ErrorContains(t, err, "identity jobs interval")

	cfg.Jobs.PendingUsersInterval = time.Minute
	cfg.Jobs.PruneInterval = 10 * time.Second
	_, err = jobs.Scheduled(nil, nil, cfg, nil)
	require.ErrorContains(t, err, "identity prune interval")
}

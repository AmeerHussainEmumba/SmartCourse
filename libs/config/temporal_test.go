package config

import "testing"

// Each service has one queue for its workflows and their activities, with a
// default and an override; the activity cap has a default and a floor.
func TestLoad_Temporal_QueuesAndActivityCap(t *testing.T) {
	setValidEnv(t)
	t.Setenv("TEMPORAL_COURSE_TASK_QUEUE", "")
	t.Setenv("TEMPORAL_IDENTITY_TASK_QUEUE", "")
	t.Setenv("TEMPORAL_MAX_CONCURRENT_ACTIVITIES", "")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Temporal.CourseTaskQueue != "course-flows" || cfg.Temporal.IdentityTaskQueue != "identity-flows" || cfg.Temporal.MaxConcurrentActivities != 32 {
		t.Fatalf("defaults = %+v", cfg.Temporal)
	}

	t.Setenv("TEMPORAL_COURSE_TASK_QUEUE", "c")
	t.Setenv("TEMPORAL_IDENTITY_TASK_QUEUE", "i")
	t.Setenv("TEMPORAL_MAX_CONCURRENT_ACTIVITIES", "8")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Temporal.CourseTaskQueue != "c" || cfg.Temporal.IdentityTaskQueue != "i" || cfg.Temporal.MaxConcurrentActivities != 8 {
		t.Fatalf("overrides = %+v", cfg.Temporal)
	}

	t.Setenv("TEMPORAL_MAX_CONCURRENT_ACTIVITIES", "0")
	if _, err = Load(); err == nil {
		t.Fatal("a zero activity cap was accepted")
	}
}

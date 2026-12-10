package config

import "testing"

// The workflow and its activities share one queue: TEMPORAL_TASK_QUEUE, with a
// default and an override.
func TestLoad_Temporal_QueueDefaultAndOverride(t *testing.T) {
	setValidEnv(t)
	t.Setenv("TEMPORAL_TASK_QUEUE", "")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Temporal.TaskQueue != "course-publish" {
		t.Fatalf("default = %q", cfg.Temporal.TaskQueue)
	}

	t.Setenv("TEMPORAL_TASK_QUEUE", "wf")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Temporal.TaskQueue != "wf" {
		t.Fatalf("override = %q", cfg.Temporal.TaskQueue)
	}
}

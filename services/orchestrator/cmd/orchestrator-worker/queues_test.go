package main

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
)

// A Temporal task queue must be served by ONE worker set that registers every
// workflow type started on it (a worker that polls a queue without registering a
// type fails that type's tasks). The register* functions are checked per worker in
// wiring_test.go; this file checks the queue NAMES that tie the starters
// (course-api, identity-api, the jobs and consumers) to those workers: the four
// queues are distinct, and the defaults in code, env.example and docker-compose.yml
// are the same names, so a starter and a worker cannot end up on different queues.

func queueDefaults(t *testing.T) map[string]string {
	t.Helper()
	cfg, err := config.LoadWith(config.Requirements{})
	if err != nil {
		t.Skipf("config defaults need an environment this test does not have: %v", err)
	}
	return map[string]string{
		"TEMPORAL_PUBLISH_FLOW_TASK_QUEUE": cfg.Temporal.PublishFlowTaskQueue,
		"TEMPORAL_COURSE_TASK_QUEUE":       cfg.Temporal.CourseTaskQueue,
		"TEMPORAL_IDENTITY_TASK_QUEUE":     cfg.Temporal.IdentityTaskQueue,
		"TEMPORAL_PUBLISH_TASK_QUEUE":      cfg.Temporal.PublishTaskQueue,
	}
}

func TestTemporalQueues_AreFourDistinctNames(t *testing.T) {
	seen := map[string]string{}
	for env, q := range queueDefaults(t) {
		if q == "" {
			t.Errorf("%s has an empty default", env)
		}
		if other, dup := seen[q]; dup {
			t.Errorf("%s and %s share the queue %q: two worker sets on one queue cannot both register its workflow types", env, other, q)
		}
		seen[q] = env
	}
	if got := queueDefaults(t)["TEMPORAL_PUBLISH_FLOW_TASK_QUEUE"]; got != publishflow.TaskQueue {
		t.Errorf("the publish flow queue default is %q, the contract (publishflow.TaskQueue) says %q", got, publishflow.TaskQueue)
	}
}

// repoFile reads a file at the repository root, or skips when the test runs from
// a checkout that does not have it (a module published on its own).
func repoFile(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "..", "..", name))
	if err != nil {
		t.Skipf("%s is not reachable from this checkout: %v", name, err)
	}
	return string(b)
}

func TestTemporalQueues_EnvExampleAndComposeAgreeWithTheCode(t *testing.T) {
	for _, file := range []string{"env.example", "docker-compose.yml"} {
		text := repoFile(t, file)
		for env, want := range queueDefaults(t) {
			re := regexp.MustCompile(`(?m)^\s*` + env + `\s*[=:]\s*"?([A-Za-z0-9_-]+)"?\s*$`)
			m := re.FindStringSubmatch(text)
			if m == nil {
				t.Errorf("%s does not set %s", file, env)
				continue
			}
			if m[1] != want {
				t.Errorf("%s sets %s=%s, the code default is %q: a starter and a worker would be on different queues", file, env, m[1], want)
			}
		}
	}
}

// The payload codec key is shared by every binary that connects to Temporal; the
// orchestrator reads and writes the same histories, so it must refuse to start
// without it (ADR-0038).
func TestOrchestratorRequiresThePayloadCodecKey(t *testing.T) {
	if !requirements.TemporalCodec {
		t.Fatal("orchestrator-worker does not require the Temporal payload codec key")
	}
}

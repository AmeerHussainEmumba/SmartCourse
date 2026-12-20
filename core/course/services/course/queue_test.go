package course

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/mocks"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// The publish workflow and the course flows (archive) are served by different
// workers of the orchestrator on different queues; a workflow started on a queue
// that does not register it never runs and its caller times out with a 503
// (found by E13 and F7: archive was started on the publish queue).
func TestService_CourseFlowsUseTheCourseQueueAndPublishKeepsItsOwn(t *testing.T) {
	s := NewService(nil, nil, nil, mocks.NewClient(t), "publish-flows").WithCourseQueue("course-flows")

	r, ok := s.flows().(eventflow.TemporalRunner)
	require.True(t, ok)
	require.Equal(t, "course-flows", r.Queue, "archive must start on the course queue")
	require.Equal(t, "publish-flows", s.taskQueue, "publish keeps the publish queue")
}

func TestService_WithoutACourseQueueFlowsFallBackToTheOnlyQueue(t *testing.T) {
	s := NewService(nil, nil, nil, mocks.NewClient(t), "only-queue")

	r, ok := s.flows().(eventflow.TemporalRunner)
	require.True(t, ok)
	require.Equal(t, "only-queue", r.Queue)
}

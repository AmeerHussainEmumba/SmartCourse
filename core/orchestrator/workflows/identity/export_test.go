package identity

import "go.temporal.io/sdk/workflow"

// SetSignalCourseStepsForTest replaces the signal a role change sends its
// running course side; the returned func restores it.
func SetSignalCourseStepsForTest(f func(workflow.Context, string, CourseStepsChange) error) func() {
	old := signalCourseSteps
	signalCourseSteps = f
	return func() { signalCourseSteps = old }
}

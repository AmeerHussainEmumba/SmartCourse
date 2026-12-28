package course

import (
	"encoding/json"

	"go.temporal.io/sdk/workflow"

	courseflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// DeleteCategoryWorkflow is an admin's category delete (sequence doc, flow 9;
// a workflow since the owner's decision on DR-031): the DeleteCategory step on
// course's internal API, the deciding step (it re-reads the admin's
// authorization entry, moves the category's courses to Misc and deletes it,
// stored in flow_results), then the hand-off of course.category_deleted to a
// detached publish, which the audit log consumes. course-api starts it without waiting (202).
func DeleteCategoryWorkflow(ctx workflow.Context, in courseflow.DeleteCategoryInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, courseflow.ActivityDeleteCategory, in)
}

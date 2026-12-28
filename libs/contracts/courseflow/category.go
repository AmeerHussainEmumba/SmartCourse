package courseflow

import "github.com/google/uuid"

// An admin's category delete (sequence doc, flow 9, made a workflow by the
// owner's decision on DR-031 so it reaches the audit log): one deciding step,
// started by course-api without waiting (202), whose event
// course.category_deleted is handed to a detached publish.
const (
	DeleteCategoryWorkflowName = "DeleteCategoryWorkflow"
	ActivityDeleteCategory     = "DeleteCategory"
	PathDeleteCategory         = "/internal/v1/categories/delete"
)

// DeleteCategoryInput is the category delete's workflow and step input.
// ActorID is the admin who asked, set by course-api from the caller; the step
// re-reads that admin's authorization entry before it changes anything.
type DeleteCategoryInput struct {
	ActorID    uuid.UUID `json:"actor_id" binding:"required"`
	CategoryID uuid.UUID `json:"category_id" binding:"required"`
}

// DeleteCategoryWorkflowID names the delete of a category: one id per category,
// so GET /admin/categories/{id} finds the run from the category id alone (the
// row is gone once it completes, and a refusal leaves no trace in the
// database). course-api starts it with eventflow.RetryFailedRuns: a request
// after a refusal runs again, a request while it runs joins it (the first
// admin stays the actor), and a completed delete is never repeated.
func DeleteCategoryWorkflowID(categoryID uuid.UUID) string {
	return "category-delete-" + categoryID.String()
}

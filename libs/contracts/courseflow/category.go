package courseflow

import "github.com/google/uuid"

// An admin's category delete (sequence doc, flow 9, made a workflow by the
// owner's decision on DR-031 so it reaches the audit log): one deciding step,
// waited on by course-api, whose event course.category_deleted is handed to a
// detached publish.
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

// DeleteCategoryWorkflowID names one delete request: the category and a fresh
// request id, so a second request after a refusal is its own run.
func DeleteCategoryWorkflowID(categoryID, requestID uuid.UUID) string {
	return "category-delete-" + categoryID.String() + "-" + requestID.String()
}

package domain

import (
	"net/http"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// The refusals course answers with. A wrong or foreign id is a 404, the same as
// one that does not exist, so ids cannot be probed.
var (
	ErrCourseNotFound     = apperrors.New(http.StatusNotFound, "not_found", "Course not found.")
	ErrCategoryNotFound   = apperrors.New(http.StatusNotFound, "category_not_found", "Category not found.")
	ErrCategoryExists     = apperrors.New(http.StatusConflict, "category_exists", "A category with this name already exists.")
	ErrFallbackCategory   = apperrors.New(http.StatusConflict, "fallback_category", "The fallback category cannot be deleted.")
	ErrModuleNotFound     = apperrors.New(http.StatusNotFound, "not_found", "Module not found.")
	ErrLessonNotFound     = apperrors.New(http.StatusNotFound, "not_found", "Lesson not found.")
	ErrTooManyModules     = apperrors.New(http.StatusConflict, "module_limit", "A course can have at most 50 modules.")
	ErrTooManyLessons     = apperrors.New(http.StatusConflict, "lesson_limit", "A module can have at most 100 lessons.")
	ErrNoDraft            = apperrors.New(http.StatusConflict, "no_draft", "This course has no draft. Create one from the live version first.")
	ErrDraftExists        = apperrors.New(http.StatusConflict, "draft_exists", "This course already has a draft.")
	ErrNotPublished       = apperrors.New(http.StatusConflict, "not_published", "This course has no live version to copy.")
	ErrPublishRunning     = apperrors.New(http.StatusConflict, "publish_running", "A publish is running; the draft cannot be edited until it ends.")
	ErrPositionTaken      = apperrors.New(http.StatusConflict, "position_taken", "Another item already has this position.")
	ErrPrerequisiteCycle  = apperrors.New(http.StatusConflict, "prerequisite_cycle", "This prerequisite would create a cycle.")
	ErrPrerequisiteArch   = apperrors.New(http.StatusConflict, "prerequisite_archived", "An archived course cannot become a prerequisite.")
	ErrPrerequisiteExists = apperrors.New(http.StatusConflict, "prerequisite_exists", "This course is already a prerequisite.")
	ErrCourseArchived     = apperrors.New(http.StatusConflict, "course_archived", "This course is archived.")
	ErrSlugTaken          = apperrors.New(http.StatusConflict, "slug_taken", "Could not make a unique address for this course; try another title.")
)

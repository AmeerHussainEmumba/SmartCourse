// Package v1 holds course's request and response bodies (public API doc,
// "course-api"). Explicit structs with validation tags; domain types are never
// bound or returned.
package v1

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// CategoryResponse is one category.
type CategoryResponse struct {
	ID   uuid.UUID `json:"id"`
	Name string    `json:"name"`
}

// CategoryStatusResponse is GET /admin/categories/{id}, the status read of a
// delete: active, deleting while the delete runs, or deleted (no name then).
// LastRequest is a delete that was refused or failed.
type CategoryStatusResponse struct {
	ID          uuid.UUID      `json:"id"`
	Name        string         `json:"name,omitempty"`
	Status      string         `json:"status"`
	LastRequest *RequestStatus `json:"last_request,omitempty"`
}

// CategoryDeleteAcceptedResponse is the 202 of DELETE /admin/categories/{id}
// (status deleting). Location: GET /admin/categories/{id}.
type CategoryDeleteAcceptedResponse struct {
	ID     uuid.UUID `json:"id"`
	Status string    `json:"status"`
}

// CategoryRequest is POST /admin/categories.
type CategoryRequest struct {
	Name string `json:"name" binding:"required,max=100"`
}

// CreateCourseRequest is POST /courses.
type CreateCourseRequest struct {
	Title           string    `json:"title" binding:"required,max=200"`
	Description     string    `json:"description" binding:"max=10000"`
	Level           string    `json:"level" binding:"required,oneof=beginner intermediate advanced"`
	CategoryID      uuid.UUID `json:"category_id" binding:"required"`
	EnrollmentLimit *int      `json:"enrollment_limit" binding:"omitempty,min=1,max=100000"`
}

// SettingsRequest is PATCH /courses/{id}.
type SettingsRequest struct {
	CategoryID      uuid.UUID `json:"category_id" binding:"required"`
	EnrollmentLimit *int      `json:"enrollment_limit" binding:"omitempty,min=1,max=100000"`
}

// DraftRequest is PATCH /courses/{id}/draft.
type DraftRequest struct {
	Title       string `json:"title" binding:"required,max=200"`
	Description string `json:"description" binding:"max=10000"`
	Level       string `json:"level" binding:"required,oneof=beginner intermediate advanced"`
}

// ModuleRequest is POST /courses/{id}/modules.
type ModuleRequest struct {
	Title    string `json:"title" binding:"required,max=200"`
	Position int    `json:"position" binding:"min=0"`
}

// ModulePatch is PATCH /modules/{id}.
type ModulePatch struct {
	Title    *string `json:"title" binding:"omitempty,max=200"`
	Position *int    `json:"position" binding:"omitempty,min=0"`
}

// LessonRequest is POST /modules/{id}/lessons.
type LessonRequest struct {
	Title       string          `json:"title" binding:"required,max=200"`
	ContentType string          `json:"content_type" binding:"required,oneof=video text pdf link"`
	Content     json.RawMessage `json:"content"`
	AssetKey    *string         `json:"asset_key" binding:"omitempty,max=200"`
	Position    int             `json:"position" binding:"min=0"`
}

// LessonPatch is PATCH /lessons/{id}: any of the fields, or module_id to move
// the lesson (its lesson_key stays). asset_key "" removes the asset.
type LessonPatch struct {
	Title       *string          `json:"title" binding:"omitempty,max=200"`
	ContentType *string          `json:"content_type" binding:"omitempty,oneof=video text pdf link"`
	Content     *json.RawMessage `json:"content"`
	AssetKey    *string          `json:"asset_key" binding:"omitempty,max=200"`
	ModuleID    *uuid.UUID       `json:"module_id"`
	Position    *int             `json:"position" binding:"omitempty,min=0"`
}

// PrerequisiteRequest is POST /courses/{id}/prerequisites.
type PrerequisiteRequest struct {
	PrerequisiteID uuid.UUID `json:"prerequisite_id" binding:"required"`
}

// UploadURLRequest is POST /assets/upload-url.
type UploadURLRequest struct {
	CourseID    uuid.UUID `json:"course_id" binding:"required"`
	FileName    string    `json:"file_name" binding:"required,max=255"`
	ContentType string    `json:"content_type" binding:"required,max=100"`
	Size        int64     `json:"size" binding:"required,min=1"`
}

// UploadURLResponse is the upload URL and the key to put on a lesson.
type UploadURLResponse struct {
	UploadURL    string            `json:"upload_url"`
	Method       string            `json:"method"`
	Headers      map[string]string `json:"headers,omitempty"`
	AssetKey     string            `json:"asset_key"`
	ExpiresAt    time.Time         `json:"expires_at"`
	MaxSizeBytes int64             `json:"max_size_bytes"`
}

// CourseResponse is a course (owner fields included).
type CourseResponse struct {
	ID               uuid.UUID  `json:"id"`
	Slug             string     `json:"slug"`
	InstructorID     uuid.UUID  `json:"instructor_id"`
	CategoryID       uuid.UUID  `json:"category_id"`
	EnrollmentLimit  *int       `json:"enrollment_limit"`
	EnrollmentOpen   bool       `json:"enrollment_open"`
	Archived         bool       `json:"archived"`
	FirstPublishedAt *time.Time `json:"first_published_at,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
}

// VersionResponse is a version with its outline.
type VersionResponse struct {
	ID               uuid.UUID        `json:"id"`
	Slot             string           `json:"slot"`
	Title            string           `json:"title"`
	Description      string           `json:"description"`
	Level            string           `json:"level"`
	Publishing       bool             `json:"publishing,omitempty"`
	PublishStartedAt *time.Time       `json:"publish_started_at,omitempty"`
	PublishError     *string          `json:"publish_error,omitempty"`
	Modules          []ModuleResponse `json:"modules"`
}

// ModuleResponse is a module and its lessons.
type ModuleResponse struct {
	ID       uuid.UUID        `json:"id"`
	Key      uuid.UUID        `json:"module_key"`
	Position int              `json:"position"`
	Title    string           `json:"title"`
	Lessons  []LessonResponse `json:"lessons"`
}

// LessonResponse is a lesson. Content and the asset key are left out of an
// outline the viewer may not read.
type LessonResponse struct {
	ID          *uuid.UUID      `json:"id,omitempty"`
	LessonKey   uuid.UUID       `json:"lesson_key"`
	Position    int             `json:"position"`
	Title       string          `json:"title"`
	ContentType string          `json:"content_type"`
	Content     json.RawMessage `json:"content,omitempty"`
	AssetKey    *string         `json:"asset_key,omitempty"`
}

// CreateCourseResponse is POST /courses: the course and its empty draft.
type CreateCourseResponse struct {
	Course CourseResponse  `json:"course"`
	Draft  VersionResponse `json:"draft"`
}

// OwnerViewResponse is GET /courses/{id}, also the status read of archive,
// delete and unarchive (course.archived; 404 once deleted). LastRequest is an
// unarchive of the archived course: pending while it runs, or its refusal.
type OwnerViewResponse struct {
	Course        CourseResponse   `json:"course"`
	Live          *VersionResponse `json:"live,omitempty"`
	Draft         *VersionResponse `json:"draft,omitempty"`
	Prerequisites []uuid.UUID      `json:"prerequisites"`
	LastRequest   *RequestStatus   `json:"last_request,omitempty"`
}

// CardResponse is one course on a catalogue or search page.
type CardResponse struct {
	ID             uuid.UUID `json:"id"`
	Slug           string    `json:"slug"`
	Title          string    `json:"title"`
	Description    string    `json:"description"`
	Level          string    `json:"level"`
	CategoryID     uuid.UUID `json:"category_id"`
	Category       string    `json:"category"`
	InstructorName string    `json:"instructor_name"`
	Full           bool      `json:"full"`
	PublishedAt    time.Time `json:"published_at"`
}

// PageResponse is a keyset page of cards.
type PageResponse struct {
	Items      []CardResponse `json:"items"`
	NextCursor string         `json:"next_cursor,omitempty"`
}

// DetailResponse is GET /courses/{slug}.
type DetailResponse struct {
	CardResponse
	Modules []ModuleResponse `json:"modules"`
}

// StudentResponse is one active student of a course.
type StudentResponse struct {
	StudentID    uuid.UUID `json:"student_id"`
	EnrollmentID uuid.UUID `json:"enrollment_id"`
	FullName     string    `json:"full_name"`
	EnrolledAt   time.Time `json:"enrolled_at"`
}

// StudentPageResponse is GET /courses/{id}/students.
type StudentPageResponse struct {
	Items      []StudentResponse `json:"items"`
	NextCursor string            `json:"next_cursor,omitempty"`
}

// LessonDiffResponse is a lesson a draft adds or removes.
type LessonDiffResponse struct {
	LessonKey uuid.UUID `json:"lesson_key"`
	Title     string    `json:"title"`
}

// ChangesResponse is GET /courses/{id}/draft/changes.
type ChangesResponse struct {
	Added                  []LessonDiffResponse `json:"lessons_added"`
	Removed                []LessonDiffResponse `json:"lessons_removed"`
	ActiveStudentsAffected int64                `json:"active_students_affected"`
}

// PublishResponse is POST /courses/{id}/publish's 202.
type PublishResponse struct {
	Status         string `json:"status"`
	WorkflowID     string `json:"workflow_id"`
	AlreadyRunning bool   `json:"already_running,omitempty"`
}

// PublishStatusResponse is GET /courses/{id}/publish-status: draft (never
// published), publishing, live, or failed with the step and reason.
type PublishStatusResponse struct {
	Status     string     `json:"status"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FailedStep string     `json:"failed_step,omitempty"`
	Reason     string     `json:"reason,omitempty"`
}

// LifecycleResponse is the 202 of archive (archiving), delete (deleting) and
// unarchive (unarchiving). Location: GET /courses/{id}.
type LifecycleResponse struct {
	Status         string `json:"status"`
	WorkflowID     string `json:"workflow_id,omitempty"`
	AlreadyRunning bool   `json:"already_running,omitempty"`
}

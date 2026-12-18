// Package domain holds course's business types: categories, courses, their live
// and draft versions, modules and lessons (schema doc, "Schema course").
package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Category is a course category. Exactly one is the fallback (Misc): it cannot
// be deleted, and the courses of a deleted category move to it.
type Category struct {
	ID         uuid.UUID
	Name       string
	IsFallback bool
}

// Course is what does not change between versions.
type Course struct {
	ID              uuid.UUID
	InstructorID    uuid.UUID
	Slug            string
	CategoryID      uuid.UUID
	EnrollmentLimit *int
	EnrollmentOpen  bool
	ArchivedAt      *time.Time
	// ArchiveCause is "demoted" for a course a demotion archived (a promotion
	// back to instructor unarchives it), nil otherwise.
	ArchiveCause        *string
	LifecycleWorkflowID *string
	FirstPublishedAt    *time.Time
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

// Archived reports whether the course is archived.
func (c Course) Archived() bool { return c.ArchivedAt != nil }

// Budgets of a version's content, checked under the draft lock before a change.
const (
	MaxModules          = 50
	MaxLessonsPerModule = 100
)

// Slot is a version's place: live (what students study) or draft (what the
// instructor edits).
type Slot string

const (
	SlotLive  Slot = "live"
	SlotDraft Slot = "draft"
)

// Level is a course level.
type Level string

const (
	LevelBeginner     Level = "beginner"
	LevelIntermediate Level = "intermediate"
	LevelAdvanced     Level = "advanced"
)

// Valid reports whether l is one of the three levels.
func (l Level) Valid() bool {
	return l == LevelBeginner || l == LevelIntermediate || l == LevelAdvanced
}

// Version is a course version (live or draft).
type Version struct {
	ID               uuid.UUID
	CourseID         uuid.UUID
	Slot             Slot
	Title            string
	Description      string
	Level            Level
	PublishStartedAt *time.Time
	PublishError     *string
	WorkflowID       *string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// Publishing reports whether a publish runs on this draft (its edits are
// refused while one does).
func (v Version) Publishing() bool { return v.WorkflowID != nil }

// Module is a version's module.
type Module struct {
	ID        uuid.UUID
	VersionID uuid.UUID
	ModuleKey uuid.UUID
	Position  int
	Title     string
}

// ContentType is a lesson's content type.
type ContentType string

const (
	ContentVideo ContentType = "video"
	ContentText  ContentType = "text"
	ContentPDF   ContentType = "pdf"
	ContentLink  ContentType = "link"
)

// Valid reports whether t is one of the four content types.
func (t ContentType) Valid() bool {
	return t == ContentVideo || t == ContentText || t == ContentPDF || t == ContentLink
}

// Lesson is a module's lesson. LessonKey stays the same across publishes and
// moves between modules; only a delete ends it.
type Lesson struct {
	ID          uuid.UUID
	ModuleID    uuid.UUID
	VersionID   uuid.UUID
	LessonKey   uuid.UUID
	Position    int
	Title       string
	ContentType ContentType
	Content     json.RawMessage
	AssetKey    *string
}

// Outline is a version with its modules and lessons, in order.
type Outline struct {
	Version Version
	Modules []OutlineModule
}

// OutlineModule is a module with its lessons.
type OutlineModule struct {
	Module
	Lessons []Lesson
}

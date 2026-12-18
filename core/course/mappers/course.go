// Package mappers turns course's domain and read types into response bodies.
package mappers

import (
	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	cataloguerepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/catalogue"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
)

// Category maps a category.
func Category(c domain.Category) apiv1.CategoryResponse {
	return apiv1.CategoryResponse{ID: c.ID, Name: c.Name}
}

// Course maps a course.
func Course(c domain.Course) apiv1.CourseResponse {
	return apiv1.CourseResponse{
		ID: c.ID, Slug: c.Slug, InstructorID: c.InstructorID, CategoryID: c.CategoryID, EnrollmentLimit: c.EnrollmentLimit,
		EnrollmentOpen: c.EnrollmentOpen, Archived: c.Archived(), FirstPublishedAt: c.FirstPublishedAt, CreatedAt: c.CreatedAt,
	}
}

// Version maps a version without an outline.
func Version(v domain.Version) apiv1.VersionResponse {
	return apiv1.VersionResponse{
		ID: v.ID, Slot: string(v.Slot), Title: v.Title, Description: v.Description, Level: string(v.Level),
		Publishing: v.Publishing(), PublishStartedAt: v.PublishStartedAt, PublishError: v.PublishError, Modules: []apiv1.ModuleResponse{},
	}
}

// Outline maps a version and its outline; withIDs adds module and lesson ids
// (the owner's draft view needs them to edit).
func Outline(o domain.Outline, withIDs bool) apiv1.VersionResponse {
	out := Version(o.Version)
	out.Modules = Modules(o.Modules, withIDs)
	return out
}

// Modules maps an outline's modules.
func Modules(ms []domain.OutlineModule, withIDs bool) []apiv1.ModuleResponse {
	out := make([]apiv1.ModuleResponse, 0, len(ms))
	for _, m := range ms {
		mr := apiv1.ModuleResponse{ID: m.ID, Key: m.ModuleKey, Position: m.Position, Title: m.Title, Lessons: []apiv1.LessonResponse{}}
		for _, l := range m.Lessons {
			lr := Lesson(l)
			if !withIDs {
				lr.ID = nil
			}
			mr.Lessons = append(mr.Lessons, lr)
		}
		out = append(out, mr)
	}
	return out
}

// Lesson maps a lesson.
func Lesson(l domain.Lesson) apiv1.LessonResponse {
	id := l.ID
	return apiv1.LessonResponse{
		ID: &id, LessonKey: l.LessonKey, Position: l.Position, Title: l.Title, ContentType: string(l.ContentType),
		Content: l.Content, AssetKey: l.AssetKey,
	}
}

// Module maps a module without lessons.
func Module(m domain.Module) apiv1.ModuleResponse {
	return apiv1.ModuleResponse{ID: m.ID, Key: m.ModuleKey, Position: m.Position, Title: m.Title, Lessons: []apiv1.LessonResponse{}}
}

// Card maps a catalogue card.
func Card(c cataloguerepo.Card) apiv1.CardResponse {
	return apiv1.CardResponse{
		ID: c.CourseID, Slug: c.Slug, Title: c.Title, Description: c.Description, Level: string(c.Level),
		CategoryID: c.CategoryID, Category: c.CategoryName, InstructorName: c.InstructorName, Full: c.Full(), PublishedAt: c.FirstPublishedAt,
	}
}

// Student maps one active student.
func Student(s coursesvc.Student) apiv1.StudentResponse {
	return apiv1.StudentResponse{StudentID: s.StudentID, EnrollmentID: s.EnrollmentID, FullName: s.FullName, EnrolledAt: s.EnrolledAt}
}

// Changes maps a draft's changes.
func Changes(c coursesvc.DraftChanges) apiv1.ChangesResponse {
	out := apiv1.ChangesResponse{Added: []apiv1.LessonDiffResponse{}, Removed: []apiv1.LessonDiffResponse{}, ActiveStudentsAffected: c.ActiveStudents}
	for _, d := range c.Added {
		out.Added = append(out.Added, apiv1.LessonDiffResponse{LessonKey: d.LessonKey, Title: d.Title})
	}
	for _, d := range c.Removed {
		out.Removed = append(out.Removed, apiv1.LessonDiffResponse{LessonKey: d.LessonKey, Title: d.Title})
	}
	return out
}

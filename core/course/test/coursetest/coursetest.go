// Package coursetest holds helpers for course's integration tests: a database
// as the course role, and courses made live without the publish workflow
// (which arrives with redesign PR 4).
package coursetest

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// The seeded categories.
var (
	Engineering = uuid.MustParse("01937000-0000-7000-8000-000000000001")
	Medical     = uuid.MustParse("01937000-0000-7000-8000-000000000002")
	Misc        = uuid.MustParse("01937000-0000-7000-8000-000000000004")
)

// Env is a fresh Postgres and Redis with db as the course role.
type Env struct {
	*testenv.Env
	DB *gorm.DB
}

// Setup starts the containers.
func Setup(t *testing.T) Env {
	t.Helper()
	env := testenv.Setup(t)
	return Env{Env: env, DB: env.ServiceDB(t, "course")}
}

// Course creates a course with a draft holding one module and one lesson, and
// returns the course and the lesson.
func Course(t *testing.T, db *gorm.DB, instructor uuid.UUID, title string) (domain.Course, domain.Lesson) {
	t.Helper()
	ctx := context.Background()
	svc := coursesvc.NewService(db)
	c, _, err := svc.Create(ctx, instructor, coursesvc.NewCourse{Title: title, Level: domain.LevelBeginner, CategoryID: Engineering, Description: "About " + title})
	if err != nil {
		t.Fatalf("create course: %v", err)
	}
	caller := coursesvc.Caller{UserID: instructor}
	m, err := svc.AddModule(ctx, caller, c.ID, "Module 1", 0)
	if err != nil {
		t.Fatalf("add module: %v", err)
	}
	l, err := svc.AddLesson(ctx, caller, m.ID, coursesvc.NewLesson{Title: "Lesson 1", ContentType: domain.ContentText, Content: []byte(`{"body":"hi"}`)})
	if err != nil {
		t.Fatalf("add lesson: %v", err)
	}
	return c, l
}

// GoLive turns the course's draft into its live version, as Promote will: the
// old live row goes, the draft becomes live, first_published_at is set once.
func GoLive(t *testing.T, db *gorm.DB, courseID uuid.UUID) {
	t.Helper()
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`DELETE FROM course_versions WHERE course_id = ? AND slot = 'live'`, courseID).Error; err != nil {
			return err
		}
		if err := tx.Exec(`UPDATE course_versions SET slot = 'live' WHERE course_id = ? AND slot = 'draft'`, courseID).Error; err != nil {
			return err
		}
		return tx.Exec(`UPDATE courses SET first_published_at = coalesce(first_published_at, clock_timestamp()) WHERE id = ?`, courseID).Error
	})
	if err != nil {
		t.Fatalf("go live: %v", err)
	}
}

// Enroll inserts an active enrollment (the enroll workflow arrives in PR 5).
func Enroll(t *testing.T, db *gorm.DB, courseID, student uuid.UUID) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	if err := db.Exec(`INSERT INTO enrollments (id, student_id, course_id) VALUES (?, ?, ?)`, id, student, courseID).Error; err != nil {
		t.Fatalf("enroll: %v", err)
	}
	return id
}

// Name puts a user in the directory.
func Name(t *testing.T, db *gorm.DB, user uuid.UUID, name string) {
	t.Helper()
	if err := db.Exec(`INSERT INTO user_directory (user_id, full_name, last_event_seq) VALUES (?, ?, 1)
		ON CONFLICT (user_id) DO UPDATE SET full_name = EXCLUDED.full_name`, user, name).Error; err != nil {
		t.Fatalf("name: %v", err)
	}
}

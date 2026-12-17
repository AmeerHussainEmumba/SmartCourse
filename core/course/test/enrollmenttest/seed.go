package enrollmenttest

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// SeedCourse creates a published course with the given enrollment limit
// (nil = unlimited) directly via SQL — deliberately not through the course
// module's Go API, so this test file has no import of core/course/course
// (RFC §4.4's boundary applies to test code too, not just production
// paths).
func SeedCourse(t *testing.T, env *testenv.Env, limit *int) uuid.UUID {
	t.Helper()
	return SeedCourseOf(t, env, limit, uuid.Must(uuid.NewV7()))
}

func SeedStudent(t *testing.T, env *testenv.Env) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	return id
}

// SeedCourseOf is SeedCourse for a course owned by instructorID.
func SeedCourseOf(t *testing.T, env *testenv.Env, limit *int, instructorID uuid.UUID) uuid.UUID {
	t.Helper()
	ctx := context.Background()

	courseID := uuid.Must(uuid.NewV7())
	versionID := uuid.Must(uuid.NewV7())
	moduleID := uuid.Must(uuid.NewV7())
	lessonID := uuid.Must(uuid.NewV7())

	if err := env.DB.WithContext(ctx).Exec(
		`INSERT INTO courses (id, instructor_id, slug, enrollment_limit) VALUES (?, ?, ?, ?)`,
		courseID, instructorID, courseID.String(), limit).Error; err != nil {
		t.Fatalf("seed course: %v", err)
	}
	if err := env.DB.Exec(
		`INSERT INTO course_versions (id, course_id, version_number, state, title, tags) VALUES (?, ?, 1, 'ready', 'Seeded Course', '{}')`,
		versionID, courseID).Error; err != nil {
		t.Fatalf("seed version: %v", err)
	}
	if err := env.DB.Exec(`INSERT INTO modules (id, course_version_id, module_key, position, title) VALUES (?, ?, ?, 1, 'Module 1')`,
		moduleID, versionID, uuid.New()).Error; err != nil {
		t.Fatalf("seed module: %v", err)
	}
	if err := env.DB.Exec(`INSERT INTO lessons (id, module_id, lesson_key, position, title, content_type) VALUES (?, ?, ?, 1, 'Lesson 1', 'text')`,
		lessonID, moduleID, uuid.New()).Error; err != nil {
		t.Fatalf("seed lesson: %v", err)
	}
	if err := env.DB.Exec(`UPDATE courses SET published_version_id = ? WHERE id = ?`, versionID, courseID).Error; err != nil {
		t.Fatalf("publish seeded course: %v", err)
	}
	return courseID
}

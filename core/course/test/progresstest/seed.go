package progresstest

import (
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// seedEnrollmentWithTwoLessons builds a published course with two lessons
// and an active enrollment with both lesson_progress rows pre-created —
// exactly what core/course/enrollment.Enroll does, replicated here via raw SQL
// so this test file has no dependency on core/course/enrollment or
// core/course/course (RFC §4.4 applies to test code too).
func SeedEnrollmentWithTwoLessons(t *testing.T, env *testenv.Env) (enrollmentID uuid.UUID, lessonKeys [2]uuid.UUID, studentID uuid.UUID) {
	t.Helper()

	instructorID := uuid.Must(uuid.NewV7())

	studentID = uuid.Must(uuid.NewV7())

	courseID := uuid.Must(uuid.NewV7())
	versionID := uuid.Must(uuid.NewV7())
	moduleID := uuid.Must(uuid.NewV7())
	lessonKeys = [2]uuid.UUID{uuid.New(), uuid.New()}

	env.DB.Exec(`INSERT INTO courses (id, instructor_id, slug, published_version_id) VALUES (?, ?, ?, NULL)`,
		courseID, instructorID, courseID.String())
	env.DB.Exec(`INSERT INTO course_versions (id, course_id, version_number, state, title, tags) VALUES (?, ?, 1, 'ready', 'Course', '{}')`,
		versionID, courseID)
	env.DB.Exec(`INSERT INTO modules (id, course_version_id, module_key, position, title) VALUES (?, ?, ?, 1, 'Module 1')`,
		moduleID, versionID, uuid.New())
	env.DB.Exec(`INSERT INTO lessons (id, module_id, lesson_key, position, title, content_type) VALUES (?, ?, ?, 1, 'Lesson A', 'text')`,
		uuid.Must(uuid.NewV7()), moduleID, lessonKeys[0])
	env.DB.Exec(`INSERT INTO lessons (id, module_id, lesson_key, position, title, content_type) VALUES (?, ?, ?, 2, 'Lesson B', 'text')`,
		uuid.Must(uuid.NewV7()), moduleID, lessonKeys[1])
	env.DB.Exec(`UPDATE courses SET published_version_id = ? WHERE id = ?`, versionID, courseID)

	enrollmentID = uuid.Must(uuid.NewV7())
	env.DB.Exec(`INSERT INTO enrollments (id, student_id, course_id, status) VALUES (?, ?, ?, 'active')`,
		enrollmentID, studentID, courseID)
	for _, key := range lessonKeys {
		env.DB.Exec(`INSERT INTO lesson_progress (id, enrollment_id, lesson_key) VALUES (?, ?, ?)`,
			uuid.Must(uuid.NewV7()), enrollmentID, key)
	}
	return enrollmentID, lessonKeys, studentID
}

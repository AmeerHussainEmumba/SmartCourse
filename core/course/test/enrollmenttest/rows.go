package enrollmenttest

import (
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func MustEnrollmentID(t *testing.T, env *testenv.Env, studentID, courseID uuid.UUID) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := env.DB.Raw(`SELECT id FROM enrollments WHERE student_id = ? AND course_id = ?`, studentID, courseID).Row().Scan(&id); err != nil {
		t.Fatalf("look up enrollment id: %v", err)
	}
	return id
}

func CourseEnrollmentRows(t *testing.T, env *testenv.Env, courseID uuid.UUID) int64 {
	t.Helper()
	var n int64
	if err := env.DB.Raw(`SELECT count(*) FROM enrollments WHERE course_id = ?`, courseID).Row().Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

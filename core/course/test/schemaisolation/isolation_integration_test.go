//go:build integration

package schemaisolation_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	"gorm.io/gorm"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	courseconsumer "github.com/AmeerHussainEmumba/SmartCourse/core/course/consumers/course"
	enrollmentconsumer "github.com/AmeerHussainEmumba/SmartCourse/core/course/consumers/enrollment"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	progressrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/progress"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// The whole course service (course + enrollment + progress + its relay
// handlers) runs as the svc_course role, exactly what the course binaries
// connect with (search_path course,public). Every other schema is unreachable. If any code path secretly reads
// identity.users, analytics.* ... it fails here with "relation does not exist".
func TestSchemaIsolation_CourseServiceMainFlows(t *testing.T) {
	env := testenv.Setup(t)
	conn := env.ServiceDB(t, "course")
	env.DB = conn
	ctx := context.Background()

	// Negative controls: the restriction is real.
	for _, q := range []string{`SELECT 1 FROM users`, `SELECT 1 FROM user_role_mirror`, `SELECT 1 FROM enrollment_mirror`} {
		if err := conn.Exec(q).Error; err == nil {
			t.Fatalf("%q succeeded on a course-only search_path; isolation harness is broken", q)
		}
	}

	// Every flow runs in process on the restricted svc_course connection: the
	// transactions, event_seq, flow_results and the advisory lock all work for that
	// role in its own schema.
	runner := flowtest.Runner(conn)
	csvc := coursesvc.NewService(courserepo.NewRepository(conn), env.RDB, env.RDB, nil, "").WithRunner(runner)
	esvc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(conn)).WithRunner(runner)
	psvc := progresssvc.NewService(progressrepo.NewRepository(conn)).WithRunner(runner)

	instructor, student := uuid.New(), uuid.New()

	// Mirror feed through the course relay handlers on the restricted connection.
	for _, h := range courseconsumer.Handlers() {
		if !h.EventTypes["identity.user_registered"] {
			continue
		}
		raw, _ := json.Marshal(map[string]any{"user_id": instructor, "full_name": "Iso Instructor", "role": "instructor"})
		if err := conn.Transaction(func(tx *gorm.DB) error {
			return h.Handle(ctx, tx, eventing.DecodedEvent{Seq: 1, EventID: uuid.New(), EventType: "identity.user_registered", Payload: raw})
		}); err != nil {
			t.Fatalf("course handler on restricted path: %v", err)
		}
	}

	// authoring
	c, v, err := csvc.CreateCourse(ctx, instructor, apiv1.CreateCourseRequest{Title: "Isolated Course", Slug: "isolated-course", Description: "d"})
	if err != nil {
		t.Fatalf("CreateCourse: %v", err)
	}
	courseID, draftID := uuid.MustParse(c.ID), uuid.MustParse(v.ID)
	mod, err := csvc.AddModule(ctx, courseID, instructor, apiv1.CreateModuleRequest{Title: "M", Position: 1})
	if err != nil {
		t.Fatalf("AddModule: %v", err)
	}
	lesson, err := csvc.AddLesson(ctx, courseID, instructor, uuid.MustParse(mod.ID), apiv1.CreateLessonRequest{
		Title: "L", Position: 1, ContentType: "text", Content: map[string]any{"b": "x"}, DurationS: 5,
	})
	if err != nil {
		t.Fatalf("AddLesson: %v", err)
	}
	if _, err := csvc.UpdateDraft(ctx, courseID, instructor, apiv1.UpdateDraftRequest{Title: "Isolated Course", Description: "d2"}); err != nil {
		t.Fatalf("UpdateDraft: %v", err)
	}

	// publish activities
	steps := []func() error{
		func() error { return csvc.ValidateMetadata(ctx, draftID) },
		func() error { return csvc.VerifyAssets(ctx, draftID) },
		func() error { return csvc.ComputeMetadata(ctx, draftID) },
	}
	for i, s := range steps {
		if err := s(); err != nil {
			t.Fatalf("publish step %d: %v", i, err)
		}
	}
	outline, err := csvc.BuildOutline(ctx, courseID, draftID)
	if err != nil {
		t.Fatalf("BuildOutline: %v", err)
	}
	if outline.InstructorName != "Iso Instructor" {
		t.Fatalf("instructor name must come from instructor_mirror, got %q", outline.InstructorName)
	}
	if err := csvc.IndexSearch(ctx, outline); err != nil {
		t.Fatalf("IndexSearch: %v", err)
	}
	if err := csvc.WarmCache(ctx, outline); err != nil {
		t.Fatalf("WarmCache: %v", err)
	}
	if err := flowtest.Promote(csvc, ctx, courseID, draftID, nil, "Isolated Course"); err != nil {
		t.Fatalf("PromoteAndPublish: %v", err)
	}
	if _, err := csvc.GetPublishStatus(ctx, courseID, instructor); err != nil {
		t.Fatalf("GetPublishStatus: %v", err)
	}

	// reads
	if _, err := csvc.GetPublishedDetail(ctx, "isolated-course"); err != nil {
		t.Fatalf("GetPublishedDetail: %v", err)
	}
	env.RDB.FlushAll(ctx) // force the Postgres path
	if _, err := csvc.GetPublishedDetail(ctx, "isolated-course"); err != nil {
		t.Fatalf("GetPublishedDetail (cold): %v", err)
	}
	cat, err := csvc.ListCatalogue(ctx, 10, "", "", "", "Isolated")
	if err != nil || len(cat.Items) != 1 || cat.Items[0].InstructorName != "Iso Instructor" {
		t.Fatalf("ListCatalogue: %v %+v", err, cat)
	}
	if res, err := csvc.SearchCourses(ctx, "Isolated", 5); err != nil || len(res) != 1 {
		t.Fatalf("SearchCourses: %v %+v", err, res)
	}
	if _, err := csvc.ResolveModuleCourseID(ctx, uuid.MustParse(mod.ID)); err != nil {
		t.Fatalf("ResolveModuleCourseID: %v", err)
	}
	if _, err := csvc.ResolveLessonCourseID(ctx, uuid.MustParse(lesson.ID)); err != nil {
		t.Fatalf("ResolveLessonCourseID: %v", err)
	}

	// enrollment + progress
	e, err := flowtest.Enroll(ctx, esvc, student, courseID)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}
	if _, err := esvc.GetByID(ctx, student, e.ID); err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if _, err := esvc.ListMine(ctx, student); err != nil {
		t.Fatalf("ListMine: %v", err)
	}
	if err := psvc.MarkComplete(ctx, student, e.ID, uuid.MustParse(lesson.LessonKey)); err != nil {
		t.Fatalf("MarkComplete: %v", err)
	}
	if items, err := psvc.GetProgress(ctx, student, e.ID); err != nil || len(items) != 1 || items[0].CompletedAt == nil {
		t.Fatalf("GetProgress: %v %+v", err, items)
	}
	s2 := uuid.New()
	e2, err := flowtest.Enroll(ctx, esvc, s2, courseID)
	if err != nil {
		t.Fatalf("Enroll #2: %v", err)
	}
	if err := esvc.Withdraw(ctx, s2, e2.ID); err != nil {
		t.Fatalf("Withdraw: %v", err)
	}

	// archive + the enrollment archive handler on the restricted connection
	if err := csvc.ArchiveCourse(ctx, courseID, instructor); err != nil {
		t.Fatalf("ArchiveCourse: %v", err)
	}
	var archivedEvt []byte
	for _, e := range runner.Events() {
		if e.EventType == "course.course_archived" {
			archivedEvt = e.Payload
		}
	}
	if archivedEvt == nil {
		t.Fatal("ArchiveCourse produced no course.course_archived event")
	}
	for _, h := range enrollmentconsumer.Handlers() {
		if err := conn.Transaction(func(tx *gorm.DB) error {
			return h.Handle(ctx, tx, eventing.DecodedEvent{Seq: 99, EventID: uuid.New(), EventType: "course.course_archived", Payload: archivedEvt})
		}); err != nil {
			t.Fatalf("enrollment archive handler: %v", err)
		}
	}
}

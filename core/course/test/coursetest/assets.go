package coursetest

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/miniotest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// What this file checks, against a real MinIO (RFC §7.4, §11.7, ADR-0019):
// upload-URL issuance rules, write-time validation of a lesson's asset_key,
// and VerifyAssets with present, missing, wrong-size, wrong-type and
// foreign-course assets.

type AssetWorld struct {
	Env      *testenv.Env
	Minio    *miniotest.Env
	Svc      *coursesvc.Service
	Instr    uuid.UUID
	CourseID uuid.UUID
	ModuleID uuid.UUID
	DraftID  uuid.UUID
}

func NewAssetWorld(t *testing.T) *AssetWorld {
	t.Helper()
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	m := miniotest.Setup(t)
	store, err := objectstore.New(m.Config)
	if err != nil {
		t.Fatal(err)
	}
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "").WithAssetStore(store).WithRunner(flowtest.Runner(env.DB))
	instr := SeedInstructor(t, env)
	courseID, draftID := NewCourse(t, svc, instr, "assets-"+uuid.NewString()[:8], "Assets")
	mod, err := svc.AddModule(context.Background(), courseID, instr, apiv1.CreateModuleRequest{Title: "M", Position: 1})
	if err != nil {
		t.Fatal(err)
	}
	return &AssetWorld{Env: env, Minio: m, Svc: svc, Instr: instr, CourseID: courseID, ModuleID: uuid.MustParse(mod.ID), DraftID: draftID}
}

// lesson adds a lesson referencing key (nil: no asset) and returns its ID.
func (w *AssetWorld) Lesson(t *testing.T, pos int, key *string) uuid.UUID {
	t.Helper()
	l, err := w.Svc.AddLesson(context.Background(), w.CourseID, w.Instr, w.ModuleID, apiv1.CreateLessonRequest{
		Title: "L" + strings.Repeat("x", pos), Position: pos, ContentType: "pdf", Content: map[string]any{}, AssetKey: key, DurationS: 1,
	})
	if err != nil {
		t.Fatalf("AddLesson: %v", err)
	}
	return uuid.MustParse(l.ID)
}

// uploaded issues an upload URL and performs the upload; returns the key.
func (w *AssetWorld) Uploaded(t *testing.T, contentType string, body []byte) string {
	t.Helper()
	resp, err := w.Svc.CreateUploadURL(context.Background(), w.Instr, apiv1.UploadURLRequest{
		CourseID: w.CourseID.String(), ContentType: contentType, SizeBytes: int64(len(body)),
	})
	if err != nil {
		t.Fatalf("CreateUploadURL: %v", err)
	}
	if got := miniotest.Upload(t, resp.UploadURL, resp.Headers, body); got != 200 {
		t.Fatalf("upload status %d", got)
	}
	return resp.AssetKey
}

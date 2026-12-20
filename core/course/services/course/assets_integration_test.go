//go:build integration

package course_test

import (
	"context"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/google/uuid"
)

func isAppErr(err error, status int, code string) bool {
	ae, ok := apperrors.As(err)
	return ok && ae.HTTPStatus == status && ae.Code == code
}

func TestVerifyAssets_LessonsWithoutAssetsPass_EvenWithNoStore(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	instr := coursetest.SeedInstructor(t, env)
	courseID, draftID := coursetest.NewCourse(t, svc, instr, "noassets", "No assets")
	authorDraft(t, svc, courseID, instr, 1, 2)
	if err := svc.VerifyAssets(context.Background(), draftID); err != nil {
		t.Fatalf("VerifyAssets: %v", err)
	}
}

func TestVerifyAssets_PresentAssetPasses(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	key := w.Uploaded(t, "application/pdf", []byte("%PDF-1.7 content"))
	w.Lesson(t, 1, &key)
	if err := w.Svc.VerifyAssets(context.Background(), w.DraftID); err != nil {
		t.Fatalf("VerifyAssets with a present asset: %v", err)
	}
}

func TestVerifyAssets_MissingAssetFails(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	// A well-formed key this service could have issued, but nothing uploaded.
	key := "courses/" + w.CourseID.String() + "/assets/" + uuid.NewString() + ".pdf"
	w.Lesson(t, 1, &key)
	err := w.Svc.VerifyAssets(context.Background(), w.DraftID)
	if !isAppErr(err, 400, "asset_invalid") || !strings.Contains(err.Error(), "asset not found") {
		t.Fatalf("err = %v, want asset_invalid (never uploaded)", err)
	}
}

func TestVerifyAssets_EmptyObjectFails(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	key := "courses/" + w.CourseID.String() + "/assets/" + uuid.NewString() + ".pdf"
	w.Minio.Put(t, key, "application/pdf", nil)
	w.Lesson(t, 1, &key)
	if err := w.Svc.VerifyAssets(context.Background(), w.DraftID); !isAppErr(err, 400, "asset_invalid") || !strings.Contains(err.Error(), "asset is empty") {
		t.Fatalf("err = %v, want asset_invalid (empty)", err)
	}
}

func TestVerifyAssets_OversizeObjectFails(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	// .png is capped at 10 MiB; write the object directly, past the pre-signed path.
	key := "courses/" + w.CourseID.String() + "/assets/" + uuid.NewString() + ".png"
	w.Minio.Put(t, key, "image/png", make([]byte, 10*1024*1024+1))
	w.Lesson(t, 1, &key)
	if err := w.Svc.VerifyAssets(context.Background(), w.DraftID); !isAppErr(err, 400, "asset_invalid") || !strings.Contains(err.Error(), "asset too large") {
		t.Fatalf("err = %v, want asset_invalid (too large)", err)
	}
}

func TestVerifyAssets_WrongContentTypeFails(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	key := "courses/" + w.CourseID.String() + "/assets/" + uuid.NewString() + ".pdf"
	w.Minio.Put(t, key, "text/html", []byte("<script>alert(1)</script>"))
	w.Lesson(t, 1, &key)
	if err := w.Svc.VerifyAssets(context.Background(), w.DraftID); !isAppErr(err, 400, "asset_invalid") || !strings.Contains(err.Error(), "asset has the wrong content type") {
		t.Fatalf("err = %v, want asset_invalid (content type)", err)
	}
}

// A lesson cannot reference an object that belongs to another course, even if
// it exists and is well-formed; the write-time check rejects it, and VerifyAssets
// still catches one that got into the database some other way.
func TestAssetKey_ForeignCourseRejectedAtWriteAndAtVerify(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	foreign := "courses/" + uuid.NewString() + "/assets/" + uuid.NewString() + ".pdf"
	w.Minio.Put(t, foreign, "application/pdf", []byte("%PDF"))

	_, err := w.Svc.AddLesson(context.Background(), w.CourseID, w.Instr, w.ModuleID, apiv1.CreateLessonRequest{
		Title: "F", Position: 1, ContentType: "pdf", Content: map[string]any{}, AssetKey: &foreign, DurationS: 1,
	})
	if !isAppErr(err, 400, "invalid_asset_key") {
		t.Fatalf("AddLesson with a foreign key: %v, want 400 invalid_asset_key", err)
	}

	id := w.Lesson(t, 1, nil)
	if err := w.Env.DB.Exec(`UPDATE lessons SET asset_key = ? WHERE id = ?`, foreign, id).Error; err != nil {
		t.Fatal(err)
	}
	if err := w.Svc.VerifyAssets(context.Background(), w.DraftID); !isAppErr(err, 400, "asset_invalid") {
		t.Fatalf("VerifyAssets with a foreign key: %v, want asset_invalid", err)
	}
}

func TestAssetKey_TraversalAndMalformedKeysRejectedAtWrite(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	good := "courses/" + w.CourseID.String() + "/assets/" + uuid.NewString() + ".pdf"
	bad := []string{
		"../../etc/passwd",
		"courses/" + w.CourseID.String() + "/../" + uuid.NewString() + "/assets/" + uuid.NewString() + ".pdf",
		"courses/" + w.CourseID.String() + "/assets/../../x.pdf",
		"/courses/" + w.CourseID.String() + "/assets/" + uuid.NewString() + ".pdf",
		good + "/",
		good + "\n",
		good + "?x=1",
		strings.ToUpper(good),
		"courses/" + w.CourseID.String() + "/assets/" + uuid.NewString() + ".exe",
		"courses/" + w.CourseID.String() + "/assets/not-a-uuid.pdf",
		"s3://other-bucket/x.pdf",
	}
	for i, k := range bad {
		k := k
		_, err := w.Svc.AddLesson(context.Background(), w.CourseID, w.Instr, w.ModuleID, apiv1.CreateLessonRequest{
			Title: "B", Position: i + 1, ContentType: "pdf", Content: map[string]any{}, AssetKey: &k, DurationS: 1,
		})
		if !isAppErr(err, 400, "invalid_asset_key") {
			t.Errorf("asset_key %q accepted or wrong error: %v", k, err)
		}
	}
	// The issued shapes (course-level and lesson-level) are accepted.
	lessonLevel := "courses/" + w.CourseID.String() + "/lessons/" + uuid.NewString() + "/" + uuid.NewString() + ".mp4"
	for i, k := range []string{good, lessonLevel} {
		k := k
		if _, err := w.Svc.AddLesson(context.Background(), w.CourseID, w.Instr, w.ModuleID, apiv1.CreateLessonRequest{
			Title: "G", Position: 100 + i, ContentType: "pdf", Content: map[string]any{}, AssetKey: &k, DurationS: 1,
		}); err != nil {
			t.Errorf("valid key %q rejected: %v", k, err)
		}
	}
}

// With a lesson that references an asset but no storage configured, VerifyAssets
// fails closed instead of waving the asset through.
func TestVerifyAssets_AssetReferencedButNoStore_FailsClosed(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	instr := coursetest.SeedInstructor(t, env)
	courseID, draftID := coursetest.NewCourse(t, svc, instr, "nostore", "No store")
	mod, err := svc.AddModule(context.Background(), courseID, instr, apiv1.CreateModuleRequest{Title: "M", Position: 1})
	if err != nil {
		t.Fatal(err)
	}
	key := "courses/" + courseID.String() + "/assets/" + uuid.NewString() + ".pdf"
	if _, err := svc.AddLesson(context.Background(), courseID, instr, uuid.MustParse(mod.ID), apiv1.CreateLessonRequest{
		Title: "L", Position: 1, ContentType: "pdf", Content: map[string]any{}, AssetKey: &key, DurationS: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := svc.VerifyAssets(context.Background(), draftID); !isAppErr(err, 503, "assets_unavailable") {
		t.Fatalf("err = %v, want 503 assets_unavailable", err)
	}
}

// Storage being unreachable is a transient error (Temporal retries it), not
// the instructor's asset being "invalid".
func TestVerifyAssets_StorageUnreachable_IsTransient(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	key := "courses/" + w.CourseID.String() + "/assets/" + uuid.NewString() + ".pdf"
	w.Lesson(t, 1, &key)
	cfg := w.Minio.Config
	cfg.Endpoint = "http://127.0.0.1:1"
	dead, err := objectstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	svc := coursesvc.NewService(courserepo.NewRepository(w.Env.DB), w.Env.RDB, w.Env.RDB, nil, "").WithAssetStore(dead).WithRunner(flowtest.Runner(w.Env.DB))
	if err := svc.VerifyAssets(context.Background(), w.DraftID); !isAppErr(err, 503, "temporarily_unavailable") {
		t.Fatalf("err = %v, want 503 temporarily_unavailable", err)
	}
}

func TestCreateUploadURL_RulesAndKeyScheme(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	ctx := context.Background()
	lessonID := w.Lesson(t, 1, nil)
	req := func(ct string, size int64) apiv1.UploadURLRequest {
		return apiv1.UploadURLRequest{CourseID: w.CourseID.String(), ContentType: ct, SizeBytes: size}
	}

	// Allowed type, course scope: the key is server-generated and scoped.
	resp, err := w.Svc.CreateUploadURL(ctx, w.Instr, req("application/pdf", 1234))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(resp.AssetKey, "courses/"+w.CourseID.String()+"/assets/") || !strings.HasSuffix(resp.AssetKey, ".pdf") {
		t.Fatalf("key = %q", resp.AssetKey)
	}
	if resp.Method != "PUT" || resp.Headers["Content-Type"] != "application/pdf" || resp.MaxSizeBytes != 100*1024*1024 {
		t.Fatalf("resp = %+v", resp)
	}
	// RFC §11.7: expires in 15 minutes, both as reported and as signed.
	if d := time.Until(resp.ExpiresAt); d < 14*time.Minute || d > 15*time.Minute {
		t.Fatalf("expires in %v, want about 15 minutes", d)
	}
	if !strings.Contains(resp.UploadURL, "X-Amz-Expires=900") {
		t.Fatalf("signed expiry is not 900s: %s", resp.UploadURL)
	}

	// Lesson scope.
	lr := req("video/mp4", 10)
	l := lessonID.String()
	lr.LessonID = &l
	resp, err = w.Svc.CreateUploadURL(ctx, w.Instr, lr)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(resp.AssetKey, "courses/"+w.CourseID.String()+"/lessons/"+l+"/") || !strings.HasSuffix(resp.AssetKey, ".mp4") {
		t.Fatalf("lesson key = %q", resp.AssetKey)
	}

	// Two calls never share a key.
	a, _ := w.Svc.CreateUploadURL(ctx, w.Instr, req("image/png", 5))
	b, _ := w.Svc.CreateUploadURL(ctx, w.Instr, req("image/png", 5))
	if a.AssetKey == b.AssetKey {
		t.Fatal("two upload URLs share a key")
	}

	// Disallowed types, case/whitespace tricks that are not on the list.
	for _, ct := range []string{"text/html", "application/x-msdownload", "application/pdf; charset=binary", "application/pdf/../x", "video/mp4 x", "", "image/svg+xml", "application/octet-stream"} {
		if _, err := w.Svc.CreateUploadURL(ctx, w.Instr, req(ct, 10)); err == nil || !(isAppErr(err, 400, "unsupported_content_type") || isAppErr(err, 400, "validation_failed")) {
			t.Errorf("content type %q: err = %v, want a 400 rejection", ct, err)
		}
	}
	// An allowed type spelled in upper case is normalised, not mis-keyed.
	if r, err := w.Svc.CreateUploadURL(ctx, w.Instr, req(" APPLICATION/PDF ", 10)); err != nil || r.Headers["Content-Type"] != "application/pdf" {
		t.Errorf("normalised type: %+v %v", r, err)
	}

	// Size limits: per type maximum, zero and negative rejected.
	if _, err := w.Svc.CreateUploadURL(ctx, w.Instr, req("image/png", 10*1024*1024+1)); !isAppErr(err, 413, "asset_too_large") {
		t.Errorf("oversize png: %v", err)
	}
	if _, err := w.Svc.CreateUploadURL(ctx, w.Instr, req("image/png", 10*1024*1024)); err != nil {
		t.Errorf("png at the limit rejected: %v", err)
	}
	for _, sz := range []int64{0, -1} {
		if _, err := w.Svc.CreateUploadURL(ctx, w.Instr, req("image/png", sz)); !isAppErr(err, 400, "validation_failed") {
			t.Errorf("size %d: %v", sz, err)
		}
	}
}

func TestCreateUploadURL_OwnershipLessonScopeAndLifecycle(t *testing.T) {
	w := coursetest.NewAssetWorld(t)
	ctx := context.Background()
	other := coursetest.SeedInstructor(t, w.Env)
	req := apiv1.UploadURLRequest{CourseID: w.CourseID.String(), ContentType: "application/pdf", SizeBytes: 10}

	// Another instructor: 404, like every other course route.
	if _, err := w.Svc.CreateUploadURL(ctx, other, req); !isAppErr(err, 404, "not_found") {
		t.Errorf("non-owner: %v", err)
	}
	// Unknown course.
	unknown := req
	unknown.CourseID = uuid.NewString()
	if _, err := w.Svc.CreateUploadURL(ctx, w.Instr, unknown); !isAppErr(err, 404, "not_found") {
		t.Errorf("unknown course: %v", err)
	}
	// A lesson of another course cannot be used to scope a key under this one.
	oc, _ := coursetest.NewCourse(t, w.Svc, other, "other-"+uuid.NewString()[:8], "Other")
	om, err := w.Svc.AddModule(ctx, oc, other, apiv1.CreateModuleRequest{Title: "M", Position: 1})
	if err != nil {
		t.Fatal(err)
	}
	ol, err := w.Svc.AddLesson(ctx, oc, other, uuid.MustParse(om.ID), apiv1.CreateLessonRequest{Title: "L", Position: 1, ContentType: "text", Content: map[string]any{}, DurationS: 1})
	if err != nil {
		t.Fatal(err)
	}
	foreignLesson := req
	foreignLesson.LessonID = &ol.ID
	if _, err := w.Svc.CreateUploadURL(ctx, w.Instr, foreignLesson); !isAppErr(err, 404, "not_found") {
		t.Errorf("lesson of another course: %v", err)
	}
	notUUID := req
	bad := "../../x"
	notUUID.LessonID = &bad
	if _, err := w.Svc.CreateUploadURL(ctx, w.Instr, notUUID); !isAppErr(err, 400, "validation_failed") {
		t.Errorf("lesson id not a uuid: %v", err)
	}
	badCourse := req
	badCourse.CourseID = "../" + w.CourseID.String()
	if _, err := w.Svc.CreateUploadURL(ctx, w.Instr, badCourse); !isAppErr(err, 400, "validation_failed") {
		t.Errorf("course id not a uuid: %v", err)
	}

	// No storage configured: 503.
	bare := coursesvc.NewService(courserepo.NewRepository(w.Env.DB), w.Env.RDB, w.Env.RDB, nil, "")
	if _, err := bare.CreateUploadURL(ctx, w.Instr, req); !isAppErr(err, 503, "assets_unavailable") {
		t.Errorf("no store: %v", err)
	}

	// Archived course: refused.
	if err := w.Svc.ArchiveCourse(ctx, w.CourseID, w.Instr); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Svc.CreateUploadURL(ctx, w.Instr, req); !isAppErr(err, 409, "course_archived") {
		t.Errorf("archived: %v", err)
	}
}

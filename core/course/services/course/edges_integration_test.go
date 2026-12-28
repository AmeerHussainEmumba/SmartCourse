//go:build integration

// What this file checks: the refusals and edge cases of authoring, publishing
// and the lifecycle that the flow tests do not reach: input validation, ids
// that do not exist or belong elsewhere, budgets, a run that no longer owns the
// course or draft, missing dependencies (no store, no entries, a cache or
// Redis that is down), and that each refusal changes nothing.
package course_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

func requireCode(t *testing.T, err error, status int, code string) {
	t.Helper()
	ae, ok := apperrors.As(err)
	require.True(t, ok, "not an AppError: %v", err)
	require.Equal(t, status, ae.HTTPStatus, "%v", err)
	if code != "" {
		require.Equal(t, code, ae.Code)
	}
}

// failingStore is an object store whose every call fails.
type failingStore struct{ err error }

func (s failingStore) PresignUpload(context.Context, string, string, int64, time.Duration) (objectstore.PresignedUpload, error) {
	return objectstore.PresignedUpload{}, s.err
}
func (s failingStore) Stat(context.Context, string) (objectstore.AssetInfo, error) {
	return objectstore.AssetInfo{}, s.err
}
func (s failingStore) List(context.Context, string, func([]objectstore.Object) (bool, error)) error {
	return s.err
}
func (s failingStore) Delete(context.Context, []string) error { return s.err }

// deleteFails lists like store but refuses every delete.
type deleteFails struct{ store }

func (deleteFails) Delete(context.Context, []string) error {
	return errors.New("storage refused the delete")
}

// deadRedis is a client of a Redis that is not there.
func deadRedis(t *testing.T) *redis.Client {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func TestEdges_Authoring(t *testing.T) {
	e := setupFaults(t)
	ctx := context.Background()
	svc := e.healthy
	owner := e.owner(t)
	c, l := coursetest.Course(t, e.DB, owner.UserID, "Edges")
	nobody := uuid.New()

	t.Run("course metadata validation", func(t *testing.T) {
		long := strings.Repeat("x", 201)
		_, _, err := svc.Create(ctx, owner.UserID, coursesvc.NewCourse{Title: long, Level: domain.LevelBeginner, CategoryID: coursetest.Engineering})
		requireCode(t, err, 400, "")
		_, _, err = svc.Create(ctx, owner.UserID, coursesvc.NewCourse{Title: "T", Description: strings.Repeat("d", 10001), Level: domain.LevelBeginner, CategoryID: coursetest.Engineering})
		requireCode(t, err, 400, "")
		_, err = svc.UpdateDraft(ctx, owner, c.ID, coursesvc.DraftMeta{Title: " ", Level: domain.LevelBeginner})
		requireCode(t, err, 400, "")
		zero := 0
		_, err = svc.UpdateSettings(ctx, owner, c.ID, coursesvc.Settings{CategoryID: coursetest.Engineering, EnrollmentLimit: &zero})
		requireCode(t, err, 400, "")
		_, err = svc.UpdateSettings(ctx, owner, c.ID, coursesvc.Settings{CategoryID: uuid.New()})
		require.ErrorIs(t, err, domain.ErrCategoryNotFound)
	})

	t.Run("a long title makes a slug of at most 60 characters", func(t *testing.T) {
		s := coursesvc.Slugify(strings.Repeat("abcdefghi ", 10))
		require.LessOrEqual(t, len(s), 60)
		require.False(t, strings.HasSuffix(s, "-"))
		require.True(t, strings.HasPrefix(s, "abcdefghi-abcdefghi"))
	})

	t.Run("module and lesson validation and missing ids", func(t *testing.T) {
		_, err := svc.AddModule(ctx, owner, c.ID, "  ", 0)
		requireCode(t, err, 400, "")
		_, err = svc.AddModule(ctx, owner, uuid.New(), "M", 0)
		require.ErrorIs(t, err, domain.ErrCourseNotFound)
		_, err = svc.UpdateModule(ctx, owner, uuid.New(), coursesvc.ModuleChange{Title: strp("x")})
		require.ErrorIs(t, err, domain.ErrModuleNotFound)
		_, err = svc.UpdateModule(ctx, owner, l.ModuleID, coursesvc.ModuleChange{Title: strp("   ")})
		requireCode(t, err, 400, "")
		m, err := svc.UpdateModule(ctx, owner, l.ModuleID, coursesvc.ModuleChange{Position: intp(0)})
		require.NoError(t, err, "moving a module to where it is changes nothing")
		require.Equal(t, 0, m.Position)

		_, err = svc.AddLesson(ctx, owner, uuid.New(), coursesvc.NewLesson{Title: "L", ContentType: domain.ContentText})
		require.ErrorIs(t, err, domain.ErrModuleNotFound)
		bad := "courses/" + uuid.NewString() + "/assets/" + uuid.NewString() + ".pdf"
		_, err = svc.AddLesson(ctx, owner, l.ModuleID, coursesvc.NewLesson{Title: "L", ContentType: domain.ContentPDF, AssetKey: &bad})
		requireCode(t, err, 400, "invalid_asset_key")
		exe := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".exe"
		_, err = svc.AddLesson(ctx, owner, l.ModuleID, coursesvc.NewLesson{Title: "L", ContentType: domain.ContentPDF, AssetKey: &exe})
		requireCode(t, err, 400, "invalid_asset_key")
		big := rawp(`{"body":"` + strings.Repeat("a", 64*1024) + `"}`)
		_, err = svc.AddLesson(ctx, owner, l.ModuleID, coursesvc.NewLesson{Title: "L", ContentType: domain.ContentText, Content: *big})
		requireCode(t, err, 400, "")

		_, err = svc.UpdateLesson(ctx, owner, l.ID, coursesvc.LessonChange{Title: strp(" ")})
		requireCode(t, err, 400, "")
		_, err = svc.UpdateLesson(ctx, owner, l.ID, coursesvc.LessonChange{AssetKey: &bad})
		requireCode(t, err, 400, "invalid_asset_key")
		require.ErrorIs(t, svc.DeleteLesson(ctx, owner, uuid.New()), domain.ErrLessonNotFound)

		// A module of another course's draft is not a place to move a lesson to.
		_, ol := coursetest.Course(t, e.DB, nobody, "Elsewhere")
		_, err = svc.UpdateLesson(ctx, owner, l.ID, coursesvc.LessonChange{ModuleID: &ol.ModuleID})
		require.ErrorIs(t, err, domain.ErrModuleNotFound)
		got, err := svc.View(ctx, owner, c.ID)
		require.NoError(t, err)
		require.Equal(t, l.ID, got.Draft.Modules[0].Lessons[0].ID, "the refused move changed nothing")
	})

	t.Run("a full module takes no moved lesson", func(t *testing.T) {
		full, err := svc.AddModule(ctx, owner, c.ID, "Full", 5)
		require.NoError(t, err)
		require.NoError(t, e.DB.Exec(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
			SELECT gen_random_uuid(), ?, ?, gen_random_uuid(), g, 'L' || g, 'text' FROM generate_series(0, ?) g`,
			full.ID, full.VersionID, domain.MaxLessonsPerModule-1).Error)
		_, err = svc.UpdateLesson(ctx, owner, l.ID, coursesvc.LessonChange{ModuleID: &full.ID})
		require.ErrorIs(t, err, domain.ErrTooManyLessons)
		_, err = svc.AddLesson(ctx, owner, full.ID, coursesvc.NewLesson{Title: "One more", ContentType: domain.ContentText})
		require.ErrorIs(t, err, domain.ErrTooManyLessons)
		require.NoError(t, svc.DeleteModule(ctx, owner, full.ID))
	})

	t.Run("prerequisites refused", func(t *testing.T) {
		require.ErrorIs(t, svc.AddPrerequisite(ctx, owner, c.ID, c.ID), domain.ErrPrerequisiteCycle)
		require.ErrorIs(t, svc.AddPrerequisite(ctx, coursesvc.Caller{UserID: nobody}, c.ID, uuid.New()), domain.ErrCourseNotFound)
		require.ErrorIs(t, svc.RemovePrerequisite(ctx, coursesvc.Caller{UserID: nobody}, c.ID, uuid.New()), domain.ErrCourseNotFound)
		require.ErrorIs(t, svc.RemovePrerequisite(ctx, owner, c.ID, uuid.New()), domain.ErrCourseNotFound, "a pair that does not exist")
	})

	t.Run("owner-only reads and changes", func(t *testing.T) {
		_, err := svc.CreateDraft(ctx, coursesvc.Caller{UserID: nobody}, c.ID)
		require.ErrorIs(t, err, domain.ErrCourseNotFound)
		_, err = svc.Changes(ctx, coursesvc.Caller{UserID: nobody}, c.ID)
		require.ErrorIs(t, err, domain.ErrCourseNotFound)
		_, err = svc.View(ctx, owner, uuid.New())
		require.ErrorIs(t, err, domain.ErrCourseNotFound)
	})

	t.Run("upload url", func(t *testing.T) {
		req := coursesvc.UploadRequest{CourseID: c.ID, FileName: "a.png", ContentType: " IMAGE/PNG ", SizeBytes: 100}
		up, err := svc.CreateUploadURL(ctx, presignOK{}, owner, req)
		require.NoError(t, err)
		require.Equal(t, "PUT", up.Method)
		require.True(t, strings.HasSuffix(up.AssetKey, ".png"), "the type is matched case-insensitively")
		require.NoError(t, coursesvc.ValidateAssetKey(up.AssetKey, c.ID), "the issued key passes the write-time check")
		require.EqualValues(t, 10<<20, up.MaxSizeBytes)

		bad := req
		bad.FileName = "a\x00.png"
		_, err = svc.CreateUploadURL(ctx, presignOK{}, owner, bad)
		requireCode(t, err, 400, "")
		bad = req
		bad.SizeBytes = 0
		_, err = svc.CreateUploadURL(ctx, presignOK{}, owner, bad)
		requireCode(t, err, 400, "")
		bad.SizeBytes = 11 << 20
		_, err = svc.CreateUploadURL(ctx, presignOK{}, owner, bad)
		requireCode(t, err, 413, "asset_too_large")
		_, err = svc.CreateUploadURL(ctx, failingStore{err: errors.New("minio down")}, owner, req)
		requireCode(t, err, 503, "")

		noDraft, _ := coursetest.Course(t, e.DB, owner.UserID, "Live Edge")
		coursetest.GoLive(t, e.DB, noDraft.ID)
		_, err = svc.CreateUploadURL(ctx, presignOK{}, owner, coursesvc.UploadRequest{CourseID: noDraft.ID, FileName: "a", ContentType: "image/png", SizeBytes: 1})
		require.ErrorIs(t, err, domain.ErrNoDraft)
		require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, noDraft.ID).Error)
		_, err = svc.CreateUploadURL(ctx, presignOK{}, owner, coursesvc.UploadRequest{CourseID: noDraft.ID, FileName: "a", ContentType: "image/png", SizeBytes: 1})
		require.ErrorIs(t, err, domain.ErrCourseArchived)
	})

	t.Run("asset types", func(t *testing.T) {
		ct, max, ok := coursesvc.AssetTypeByExt("pdf")
		require.True(t, ok)
		require.Equal(t, "application/pdf", ct)
		require.EqualValues(t, 100<<20, max)
		_, _, ok = coursesvc.AssetTypeByExt("exe")
		require.False(t, ok)
		_, _, ok = coursesvc.ParseAssetKey("courses/../assets/x.pdf")
		require.False(t, ok)
	})

	t.Run("publish refusals and status", func(t *testing.T) {
		_, err := svc.Changes(ctx, owner, uuid.New())
		require.ErrorIs(t, err, domain.ErrCourseNotFound)
		live, _ := coursetest.Course(t, e.DB, owner.UserID, "No Draft")
		coursetest.GoLive(t, e.DB, live.ID)
		_, err = svc.Changes(ctx, owner, live.ID)
		require.ErrorIs(t, err, domain.ErrNoDraft)
		_, err = svc.Publish(ctx, owner, live.ID, false)
		require.ErrorIs(t, err, domain.ErrNoDraft)
		st, err := svc.Status(ctx, owner, live.ID)
		require.NoError(t, err)
		require.Equal(t, coursesvc.StatusLive, st.Status, "no draft and published: live")
		_, err = svc.Status(ctx, coursesvc.Caller{UserID: nobody}, live.ID)
		require.ErrorIs(t, err, domain.ErrCourseNotFound)

		noStarter := coursesvc.NewService(e.DB)
		_, err = noStarter.Publish(ctx, owner, c.ID, false)
		requireCode(t, err, 503, "")
	})
}

type presignOK struct{}

func (presignOK) PresignUpload(_ context.Context, key, ct string, _ int64, exp time.Duration) (objectstore.PresignedUpload, error) {
	return objectstore.PresignedUpload{URL: "https://s3/" + key, Headers: map[string]string{"Content-Type": ct}, ExpiresAt: time.Now().Add(exp)}, nil
}
func (presignOK) Stat(context.Context, string) (objectstore.AssetInfo, error) {
	return objectstore.AssetInfo{}, nil
}
func (presignOK) List(context.Context, string, func([]objectstore.Object) (bool, error)) error {
	return nil
}
func (presignOK) Delete(context.Context, []string) error { return nil }

func TestEdges_PublishSteps(t *testing.T) {
	e := setupFaults(t)
	ctx := context.Background()
	owner := e.owner(t)

	claim := func(t *testing.T, svc *coursesvc.Service, c domain.Course) (string, publishflow.Input) {
		t.Helper()
		_, err := svc.Publish(ctx, owner, c.ID, true)
		require.NoError(t, err)
		call := e.starter.started[len(e.starter.started)-1]
		return call.ID, call.In.(publishflow.Input)
	}

	t.Run("validate: no title, too many modules, too many lessons", func(t *testing.T) {
		c, l := coursetest.Course(t, e.DB, owner.UserID, "Invalid")
		wf, in := claim(t, e.healthy, c)
		require.NoError(t, e.DB.Exec(`UPDATE course_versions SET title = '   ' WHERE id = ?`, in.VersionID).Error)
		requireCode(t, e.healthy.StepValidate(ctx, flowOf(wf, "v1"), in), 422, "publish_invalid")
		require.NoError(t, e.DB.Exec(`UPDATE course_versions SET title = 'Back' WHERE id = ?`, in.VersionID).Error)

		require.NoError(t, e.DB.Exec(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
			SELECT gen_random_uuid(), ?, ?, gen_random_uuid(), g, 'L' || g, 'text' FROM generate_series(1, ?) g`,
			l.ModuleID, in.VersionID, domain.MaxLessonsPerModule).Error)
		err := e.healthy.StepValidate(ctx, flowOf(wf, "v2"), in)
		requireCode(t, err, 422, "publish_invalid")
		require.Contains(t, err.Error()+errMessage(err), "lessons")

		require.NoError(t, e.DB.Exec(`INSERT INTO modules (id, version_id, module_key, position, title)
			SELECT gen_random_uuid(), ?, gen_random_uuid(), g, 'M' || g FROM generate_series(1, ?) g`,
			in.VersionID, domain.MaxModules).Error)
		err = e.healthy.StepValidate(ctx, flowOf(wf, "v3"), in)
		requireCode(t, err, 422, "publish_invalid")
		require.Contains(t, errMessage(err), "modules")
	})

	t.Run("a step of a run that does not own the draft is superseded", func(t *testing.T) {
		c, _ := coursetest.Course(t, e.DB, owner.UserID, "Superseded")
		_, in := claim(t, e.healthy, c)
		requireCode(t, e.healthy.StepStart(ctx, flowOf("other-run", "s"), in), 409, "publish_superseded")
		gone := publishflow.Input{CourseID: uuid.New(), VersionID: uuid.New()}
		requireCode(t, e.healthy.StepStart(ctx, flowOf("x", "s"), gone), 409, "publish_superseded")
		_, _, err := e.healthy.StepPromote(ctx, flowOf("x", "p"), gone)
		requireCode(t, err, 409, "publish_superseded")
	})

	t.Run("verify assets: no store, another course's key, a store error", func(t *testing.T) {
		c, l := coursetest.Course(t, e.DB, owner.UserID, "Assets Edge")
		key := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".mp4"
		_, err := e.healthy.UpdateLesson(ctx, owner, l.ID, coursesvc.LessonChange{AssetKey: &key})
		require.NoError(t, err)
		wf, in := claim(t, e.healthy, c)

		noStore := coursesvc.NewService(e.DB)
		requireCode(t, noStore.StepVerifyAssets(ctx, flowOf(wf, "a1"), in), 503, "asset_storage_unavailable")
		boom := errors.New("minio down")
		withBroken := coursesvc.NewService(e.DB).WithPublishing(coursesvc.Publishing{Store: failingStore{err: boom}})
		require.ErrorIs(t, withBroken.StepVerifyAssets(ctx, flowOf(wf, "a2"), in), boom, "a store error is retried, not a missing asset")

		foreign := "courses/" + uuid.NewString() + "/assets/" + uuid.NewString() + ".mp4"
		require.NoError(t, e.DB.Exec(`UPDATE lessons SET asset_key = ? WHERE id = ?`, foreign, l.ID).Error)
		requireCode(t, e.healthy.StepVerifyAssets(ctx, flowOf(wf, "a3"), in), 422, "publish_invalid")
	})

	t.Run("cache down: build outline and promote succeed, refresh cache answers 503 until Redis is back", func(t *testing.T) {
		c, _ := coursetest.Course(t, e.DB, owner.UserID, "Cold Cache")
		coursetest.GoLive(t, e.DB, c.ID)
		_, err := e.healthy.CreateDraft(ctx, owner, c.ID)
		require.NoError(t, err)
		wf, in := claim(t, e.healthy, c)
		cold := coursesvc.NewService(e.DB).WithPublishing(coursesvc.Publishing{Entries: authtest.Entries(e.RDB), Cache: deadRedis(t)})
		require.NoError(t, cold.StepBuildOutline(ctx, flowOf(wf, publishflow.ActivityBuildOutline), in))
		res, ev, err := cold.StepPromote(ctx, flowOf(wf, publishflow.ActivityPromote), in)
		require.NoError(t, err, "a cache outage never blocks a publish")
		require.Equal(t, coursesvc.EventCoursePublished, ev.EventType)
		ci := publishflow.CacheInput{CourseID: c.ID, VersionID: in.VersionID, PreviousVersionID: res.PreviousVersionID}
		requireCode(t, cold.StepRefreshCache(ctx, flowOf(wf, publishflow.ActivityRefreshCache), ci), 503, "")
		require.NoError(t, e.healthy.StepRefreshCache(ctx, flowOf(wf, publishflow.ActivityRefreshCache), ci), "the retry after Redis is back")
	})

	t.Run("promote and refresh cache without a cache configured", func(t *testing.T) {
		c, _ := coursetest.Course(t, e.DB, owner.UserID, "No Cache")
		wf, in := claim(t, e.healthy, c)
		noCache := coursesvc.NewService(e.DB).WithPublishing(coursesvc.Publishing{Entries: authtest.Entries(e.RDB)})
		_, _, err := noCache.StepPromote(ctx, flowOf(wf, publishflow.ActivityPromote), in)
		require.NoError(t, err)
		require.NoError(t, noCache.StepRefreshCache(ctx, flowOf(wf, publishflow.ActivityRefreshCache), publishflow.CacheInput{CourseID: c.ID, VersionID: in.VersionID}))
	})

	t.Run("promote refuses: no entries configured, Redis down, archived course", func(t *testing.T) {
		c, _ := coursetest.Course(t, e.DB, owner.UserID, "Refused Promote")
		wf, in := claim(t, e.healthy, c)
		_, _, err := coursesvc.NewService(e.DB).StepPromote(ctx, flowOf(wf, "p1"), in)
		requireCode(t, err, 503, "")
		down := coursesvc.NewService(e.DB).WithPublishing(coursesvc.Publishing{Entries: authtest.Entries(deadRedis(t))})
		_, _, err = down.StepPromote(ctx, flowOf(wf, "p2"), in)
		requireCode(t, err, 503, "")
		require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, c.ID).Error)
		_, _, err = e.healthy.StepPromote(ctx, flowOf(wf, "p3"), in)
		require.ErrorIs(t, err, domain.ErrCourseArchived)
	})

	t.Run("release: a deleted course, no draft, a long reason, the cache down", func(t *testing.T) {
		res, ev, err := e.healthy.StepRelease(ctx, flowOf("r", "r1"), publishflow.ReleaseInput{CourseID: uuid.New(), VersionID: uuid.New(), WorkflowID: "r", Step: "s", Reason: "x"})
		require.NoError(t, err)
		require.False(t, res.Released)
		require.Nil(t, ev)

		live, _ := coursetest.Course(t, e.DB, owner.UserID, "Released Live")
		coursetest.GoLive(t, e.DB, live.ID)
		res, _, err = e.healthy.StepRelease(ctx, flowOf("r", "r2"), publishflow.ReleaseInput{CourseID: live.ID, VersionID: uuid.New(), WorkflowID: "r", Step: "s", Reason: "x"})
		require.NoError(t, err)
		require.False(t, res.Released, "no draft: nothing to release")

		c, _ := coursetest.Course(t, e.DB, owner.UserID, "Long Reason")
		wf, in := claim(t, e.healthy, c)
		rel := publishflow.ReleaseInput{CourseID: c.ID, VersionID: in.VersionID, WorkflowID: wf, Step: publishflow.ActivityVerifyAssets, Reason: strings.Repeat("r", 400)}
		// Release does not touch Redis (no step writes a draft's key), so a
		// cache outage never keeps a draft locked.
		cold := coursesvc.NewService(e.DB).WithPublishing(coursesvc.Publishing{Cache: deadRedis(t)})
		res, _, err = cold.StepRelease(ctx, flowOf(wf, "r3"), rel)
		require.NoError(t, err)
		require.True(t, res.Released)
		st, err := e.healthy.Status(ctx, owner, c.ID)
		require.NoError(t, err)
		require.Equal(t, coursesvc.StatusFailed, st.Status)
		require.LessOrEqual(t, len(st.Step)+2+len(st.Reason), 300, "the stored failure is capped at 300 bytes")
	})

	t.Run("start failures", func(t *testing.T) {
		c, _ := coursetest.Course(t, e.DB, owner.UserID, "Start Fails")
		_, err := e.healthy.Publish(ctx, owner, c.ID, false)
		require.NoError(t, err)
		e.starter.err = errors.New("temporal down")
		defer func() { e.starter.err = nil }()
		_, err = e.healthy.Publish(ctx, owner, c.ID, false)
		requireCode(t, err, 503, "")

		// The claim cannot be dropped either: still 503, the release job will.
		other, _ := coursetest.Course(t, e.DB, owner.UserID, "Start And Release Fail")
		fdb, f := coursetest.Faulty(t, e.DB)
		fsvc := coursesvc.NewService(fdb).WithPublishing(coursesvc.Publishing{Starter: e.starter})
		f.FailAt(0)
		_, err = fsvc.Publish(ctx, owner, other.ID, false)
		calls := f.Calls()
		requireCode(t, err, 503, "")
		require.NoError(t, e.DB.Exec(`UPDATE course_versions SET workflow_id = NULL, publish_started_at = NULL WHERE course_id = ?`, other.ID).Error)
		f.FailAt(calls) // the release is the last call
		_, err = fsvc.Publish(ctx, owner, other.ID, false)
		requireCode(t, err, 503, "")
		require.True(t, f.Hit())
		st, err := e.healthy.Status(ctx, owner, other.ID)
		require.NoError(t, err)
		require.Equal(t, coursesvc.StatusPublishing, st.Status, "the claim stays for the release job")
	})

	t.Run("step failure text", func(t *testing.T) {
		require.Equal(t, "publish step failed: gone", (&coursesvc.StepFailure{Reason: "gone"}).Error())
	})
}

func TestEdges_Lifecycle(t *testing.T) {
	e := setupFaults(t)
	ctx := context.Background()
	owner := e.owner(t)
	svc := e.healthy
	flow := func(wf, name string) step.Flow { return step.Flow{Key: wf + "/" + name, WorkflowID: wf, Step: name} }

	t.Run("no runner configured", func(t *testing.T) {
		bare := coursesvc.NewService(e.DB)
		_, err := bare.Archive(ctx, owner, uuid.New())
		requireCode(t, err, 503, "")
		requireCode(t, errOf(bare.Unarchive(ctx, owner, uuid.New())), 503, "")
	})

	t.Run("requests refused", func(t *testing.T) {
		c, _ := coursetest.Course(t, e.DB, owner.UserID, "Requests")
		coursetest.GoLive(t, e.DB, c.ID)
		require.ErrorIs(t, errOf(svc.Unarchive(ctx, owner, uuid.New())), domain.ErrCourseNotFound)
		requireCode(t, errOf(svc.Unarchive(ctx, owner, c.ID)), 409, "not_archived")

		a, err := svc.Archive(ctx, owner, c.ID)
		require.NoError(t, err)
		again, err := svc.Archive(ctx, owner, c.ID)
		require.NoError(t, err)
		require.True(t, again.AlreadyRunning)
		require.Equal(t, a.WorkflowID, again.WorkflowID)
		_, err = svc.Delete(ctx, owner, c.ID)
		requireCode(t, err, 409, "lifecycle_running")
		requireCode(t, errOf(svc.Unarchive(ctx, owner, c.ID)), 409, "lifecycle_running")

		// The owner's unarchive passes the runner's error on.
		require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now(), lifecycle_workflow_id = NULL WHERE id = ?`, c.ID).Error)
		_, err = svc.Archive(ctx, owner, c.ID)
		require.ErrorIs(t, err, domain.ErrCourseArchived)
		e.runner.err = errors.New("temporal down")
		require.ErrorIs(t, errOf(svc.Unarchive(ctx, owner, c.ID)), e.runner.err)
		e.runner.err = nil

		// A delete of a course another course requires is refused.
		req, _ := coursetest.Course(t, e.DB, owner.UserID, "Requires It")
		require.NoError(t, e.DB.Exec(`INSERT INTO course_prerequisites (course_id, prerequisite_id) VALUES (?, ?)`, req.ID, c.ID).Error)
		_, err = svc.Delete(ctx, owner, c.ID)
		requireCode(t, err, 409, "is_prerequisite")
	})

	t.Run("archive step: missing course, lost claim, instructor check, prerequisite refusal", func(t *testing.T) {
		_, _, err := svc.StepArchive(ctx, flow("x", "a0"), courseflow.LifecycleInput{CourseID: uuid.New()})
		require.ErrorIs(t, err, domain.ErrCourseNotFound)

		c, _ := coursetest.Course(t, e.DB, owner.UserID, "Step Archive")
		coursetest.GoLive(t, e.DB, c.ID)
		_, _, err = svc.StepArchive(ctx, flow("not-the-run", "a1"), courseflow.LifecycleInput{CourseID: c.ID})
		requireCode(t, err, 409, "lifecycle_superseded")

		d, err := svc.Delete(ctx, owner, c.ID)
		require.NoError(t, err)
		noEntries := coursesvc.NewService(e.DB)
		_, _, err = noEntries.StepArchive(ctx, flow(d.WorkflowID, "a2"), courseflow.LifecycleInput{CourseID: c.ID, Delete: true})
		requireCode(t, err, 503, "")

		// A prerequisite added after the request (by a course of the owner's)
		// makes the deciding step refuse and clear the claim.
		req, _ := coursetest.Course(t, e.DB, owner.UserID, "Late Requirer")
		require.NoError(t, e.DB.Exec(`INSERT INTO course_prerequisites (course_id, prerequisite_id) VALUES (?, ?)`, req.ID, c.ID).Error)
		res, ev, err := svc.StepArchive(ctx, flow(d.WorkflowID, "a3"), courseflow.LifecycleInput{CourseID: c.ID, Delete: true})
		require.NoError(t, err)
		require.True(t, res.Refused)
		require.Contains(t, res.Reason, "prerequisite")
		require.Nil(t, ev)
		var claim *string
		require.NoError(t, e.DB.Raw(`SELECT lifecycle_workflow_id FROM courses WHERE id = ?`, c.ID).Row().Scan(&claim))
		require.Nil(t, claim, "the refusal cleared the claim")
	})

	t.Run("unarchive step refusals", func(t *testing.T) {
		_, err := svc.StepUnarchive(ctx, flow("u", "u0"), courseflow.CourseInput{CourseID: uuid.New()})
		require.ErrorIs(t, err, domain.ErrCourseNotFound)
		c, _ := coursetest.Course(t, e.DB, owner.UserID, "Step Unarchive")
		coursetest.GoLive(t, e.DB, c.ID)
		_, err = svc.StepUnarchive(ctx, flow("u", "u1"), courseflow.CourseInput{CourseID: c.ID})
		requireCode(t, err, 409, "not_archived")
		_, err = svc.Archive(ctx, owner, c.ID)
		require.NoError(t, err)
		_, err = svc.StepUnarchive(ctx, flow("u", "u2"), courseflow.CourseInput{CourseID: c.ID})
		requireCode(t, err, 409, "lifecycle_running")

		suspended := uuid.New()
		authtest.TokenWithStatus(t, e.RDB, suspended, "instructor", "suspended")
		s, _ := coursetest.Course(t, e.DB, suspended, "Suspended Owner")
		_, err = svc.StepUnarchive(ctx, flow("u", "u3"), courseflow.CourseInput{CourseID: s.ID})
		requireCode(t, err, 409, "instructor_not_authorized")
	})

	t.Run("delete steps: a run that lost the course, no store", func(t *testing.T) {
		_, err := svc.StepDeleteCourse(ctx, flow("d", "d0"), courseflow.CourseInput{CourseID: uuid.New()})
		requireCode(t, err, 409, "lifecycle_superseded")
		c, _ := coursetest.Course(t, e.DB, owner.UserID, "Not Claimed")
		_, err = svc.StepDeleteCourse(ctx, flow("d", "d1"), courseflow.CourseInput{CourseID: c.ID})
		requireCode(t, err, 409, "lifecycle_superseded")

		bare := coursesvc.NewService(e.DB)
		requireCode(t, bare.StepDeleteFiles(ctx, courseflow.CourseInput{CourseID: c.ID}), 503, "asset_storage_unavailable")
		n, err := bare.CleanUnusedFiles(ctx, time.Hour)
		require.NoError(t, err)
		require.Zero(t, n, "no store: nothing to clean")
	})

	t.Run("cleanup keeps referenced and recent files and reports a refused delete", func(t *testing.T) {
		c, l := coursetest.Course(t, e.DB, owner.UserID, "Cleanup")
		used := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".pdf"
		require.NoError(t, e.DB.Exec(`UPDATE lessons SET asset_key = ? WHERE id = ?`, used, l.ID).Error)
		objects := store{used: true, "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".png": true}
		refusing := coursesvc.NewService(e.DB).WithPublishing(coursesvc.Publishing{Store: deleteFails{objects}})
		_, err := refusing.CleanUnusedFiles(ctx, time.Hour)
		require.ErrorContains(t, err, "refused")
		cleaner := coursesvc.NewService(e.DB).WithPublishing(coursesvc.Publishing{Store: objects})
		n, err := cleaner.CleanUnusedFiles(ctx, time.Hour)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.True(t, objects[used], "a file a lesson names stays")
		n, err = cleaner.CleanUnusedFiles(ctx, 100*time.Hour)
		require.NoError(t, err)
		require.Zero(t, n, "files newer than the cutoff stay")
	})

	t.Run("role change steps: entries down, an earlier claim, a demotion's pending claim", func(t *testing.T) {
		inst := uuid.New()
		authtest.TokenWithStatus(t, e.RDB, inst, "instructor", "suspended")
		c, _ := coursetest.Course(t, e.DB, inst, "Claimed Twice")
		coursetest.GoLive(t, e.DB, c.ID)
		rc := "rc-" + uuid.NewString()
		in := courseflow.ClaimArchivesInput{InstructorID: inst, RoleChangeWorkflow: rc, Seq: 1}

		down := coursesvc.NewService(e.DB).WithPublishing(coursesvc.Publishing{Entries: authtest.Entries(deadRedis(t))})
		_, err := down.StepClaimInstructorArchives(ctx, flow(rc, "c0"), in)
		require.Error(t, err, "Redis down: retried")

		out, err := svc.StepClaimInstructorArchives(ctx, flow(rc, "c1"), in)
		require.NoError(t, err)
		require.Len(t, out.Courses, 1)
		// A retry under another activity id finds its own claim: nothing new.
		out, err = svc.StepClaimInstructorArchives(ctx, flow(rc, "c2"), in)
		require.NoError(t, err)
		require.Empty(t, out.Courses)
		require.Zero(t, out.Waiting)

		// Without entries configured nobody is "active again": the claim goes on.
		bare := coursesvc.NewService(e.DB)
		other := uuid.New()
		oc, _ := coursetest.Course(t, e.DB, other, "No Entries")
		coursetest.GoLive(t, e.DB, oc.ID)
		out, err = bare.StepClaimInstructorArchives(ctx, flow("rc2", "c3"), courseflow.ClaimArchivesInput{InstructorID: other, RoleChangeWorkflow: "rc2", Seq: 1})
		require.NoError(t, err)
		require.Len(t, out.Courses, 1)

		// A promotion before the demotion's archive ran: the claim is let go.
		promoted := uuid.New()
		authtest.TokenWithStatus(t, e.RDB, promoted, "instructor", "active")
		pc, _ := coursetest.Course(t, e.DB, promoted, "Pending Demotion")
		coursetest.GoLive(t, e.DB, pc.ID)
		wf := courseflow.DemotionArchiveWorkflowID(pc.ID, uuid.New())
		require.NoError(t, e.DB.Exec(`UPDATE courses SET lifecycle_workflow_id = ? WHERE id = ?`, wf, pc.ID).Error)
		res, evs, err := svc.StepUnarchiveDemoted(ctx, flow("rc3", "u1"), courseflow.UnarchiveDemotedInput{InstructorID: promoted, RoleChangeWorkflow: "rc3", Seq: 1})
		require.NoError(t, err)
		require.Equal(t, 1, res.Released)
		require.Empty(t, evs)
		_, _, err = down.StepUnarchiveDemoted(ctx, flow("rc4", "u2"), courseflow.UnarchiveDemotedInput{InstructorID: promoted, RoleChangeWorkflow: "rc4", Seq: 2})
		require.Error(t, err, "Redis down: retried")
	})
}

// errMessage is the client-facing message of an AppError.
func errMessage(err error) string {
	if ae, ok := apperrors.As(err); ok {
		return ae.Message
	}
	return err.Error()
}
